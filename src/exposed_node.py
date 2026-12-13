"""
Exposed group node (F): the group clients talk to. It always runs Paxos.
Paxos and Learner are defined here and reused by internal_node.py.

Clients send Request messages here. The group orders them with Multi-Paxos,
skips repeated requests by (client, rid) and runs the scenario's job (f in
scenarios/*/config.py) for each, in slot order. JobRunner, shared with
internal_node.py, turns each `yield (callee, args)` of the job into Call(k) with
k = next_seq[callee] (1, 2, 3, ...), keeps outbox[(callee, k)] = args, and
resumes the job with the first Result(k). It answers Fetch(k) from the outbox
and drops outbox entries once a Stable message covers them.

The Paxos core below does no I/O. Each entry point returns a list of
(destination_uid, message) pairs to send (Process.send_all in network.py):

    px = Paxos("F1", ["F1", "F2", "F3"], clock=self.now)
    out = px.tick()            # from on_tick: heartbeats, elections, resends
    out = px.receive(msg)      # for every Paxos message that arrives
    out = px.propose(value)    # order a value; forwarded to the leader if needed
    for slot, value in px.committed():   # decided values, in slot order, each once
        ...                              # value None is a no-op filler: skip it

Values must be JSON-serializable. The same request can be decided in two
slots when a client retries, which is why execution must skip repeats.
"""

from __future__ import annotations

import inspect
import time
from collections import deque
from typing import Any

from network import Network, Process
from protocol import (
    PAXOS_MESSAGES,
    ZERO,
    Accept,
    Accepted,
    Ballot,
    Call,
    CatchUp,
    Decided,
    Executed,
    Fetch,
    Heartbeat,
    Msg,
    Nack,
    Prepare,
    Promise,
    Propose,
    Reply,
    Request,
    Result,
    Stable,
)

NOOP = None  # value a new leader proposes to fill an empty slot


class Learner:
    """Counts 2b votes per slot. Can also be used on its own by a node that only
    listens to another group's Accepted messages (G2 as a learner of G1)."""

    def __init__(self, quorum: int):
        self.quorum = quorum
        self.votes: dict[int, dict[Ballot, set[str]]] = {}
        self.decided: dict[int, Any] = {}
        self.commit = 0  # every slot < commit is decided
        self.next = 0  # next slot to hand to the application

    def vote(self, src: str, ballot: Ballot, slot: int, value: Any) -> bool:
        if slot in self.decided:
            return False
        voters = self.votes.setdefault(slot, {}).setdefault(ballot, set())
        voters.add(src)
        if len(voters) >= self.quorum:
            self.decide(slot, value)
            return True
        return False

    def decide(self, slot: int, value: Any) -> None:
        if slot in self.decided:
            return
        self.decided[slot] = value
        self.votes.pop(slot, None)
        while self.commit in self.decided:
            self.commit += 1

    def take(self) -> list[tuple[int, Any]]:
        out = []
        while self.next < self.commit:
            out.append((self.next, self.decided[self.next]))
            self.next += 1
        return out


class Paxos:
    """One replica of a Multi-Paxos group: proposer, acceptor and learner together.

    `learners` are extra uids (for example the replicas of a downstream group)
    that also receive every Accepted message.
    """

    def __init__(
        self,
        me: str,
        peers: list[str],
        learners: list[str] = (),
        heartbeat: float = 0.05,
        timeout: float = 0.3,
        clock=time.monotonic,
    ):
        self.me = me
        self.peers = sorted(peers)
        assert me in self.peers, "peers must include me"
        self.learners = list(learners)
        self.quorum = len(self.peers) // 2 + 1
        self.clock = clock
        self.heartbeat = heartbeat
        # Stagger the timeouts so replicas do not all start elections at once.
        self.timeout = timeout * (1 + 0.5 * self.peers.index(me))

        # Acceptor (to survive a restart, write these to disk before replying)
        self.promised: Ballot = ZERO
        self.accepted: dict[int, tuple[Ballot, Any]] = {}

        # Learner
        self.log = Learner(self.quorum)

        # Proposer / leader
        self.ballot: Ballot = ZERO
        self.leader: str | None = None
        self.is_leader = False
        self.promises: dict[str, list] = {}
        self.next_slot = 0
        self.inflight: dict[int, tuple[Any, float]] = {}  # slot -> (value, last sent)
        self.pending: list[Any] = []  # values waiting for a known leader
        self.last_seen = clock()  # last sign of life from a leader or candidate
        self.last_hb = 0.0

        self._out: list[tuple[str, Msg]] = []

    # ---- public API -------------------------------------------------------- #

    @property
    def commit(self) -> int:
        return self.log.commit

    def committed(self) -> list[tuple[int, Any]]:
        """Newly decided (slot, value) pairs, in order, each returned once."""
        return self.log.take()

    def propose(self, value: Any) -> list[tuple[str, Msg]]:
        self._propose(value)
        return self._flush()

    def receive(self, msg: Msg) -> list[tuple[str, Msg]]:
        if not isinstance(msg, PAXOS_MESSAGES):
            raise TypeError(f"not a Paxos message: {type(msg).__name__}")
        self._dispatch(msg)
        return self._flush()

    def tick(self) -> list[tuple[str, Msg]]:
        now = self.clock()
        if self.is_leader:
            if now - self.last_hb >= self.heartbeat:
                self._send_heartbeat(now)
        elif now - self.last_seen >= self.timeout:
            self._campaign()
        return self._flush()

    # ---- plumbing ---------------------------------------------------------- #

    def _flush(self):
        out, self._out = self._out, []
        return out

    def _send(self, to: str, msg: Msg) -> None:
        if to == self.me:
            self._dispatch(msg)  # deliver to myself at once
        else:
            self._out.append((to, msg))

    def _broadcast(self, msg: Msg, extra: list[str] = ()) -> None:
        for to in (*self.peers, *extra):
            self._send(to, msg)

    def _dispatch(self, msg: Msg) -> None:
        getattr(self, "_on_" + type(msg).__name__)(msg)

    def _observe(self, ballot: Ballot) -> None:
        """Raise my promise; give up leadership if someone has a higher ballot."""
        if ballot > self.promised:
            self.promised = ballot
        if self.is_leader and ballot > self.ballot:
            self.is_leader = False
            self.leader = None
            self.inflight.clear()
            self.last_seen = self.clock()

    # ---- proposer ---------------------------------------------------------- #

    def _propose(self, value: Any) -> None:
        if self.is_leader:
            slot = self.next_slot
            self.next_slot += 1
            self.inflight[slot] = (value, self.clock())
            self._broadcast(Accept(self.me, self.ballot, slot, value))
        elif self.leader and self.leader != self.me:
            self._send(self.leader, Propose(self.me, value))
        else:
            self.pending.append(value)

    def _campaign(self) -> None:
        self.ballot = (max(self.promised[0], self.ballot[0]) + 1, self.me)
        self.promises = {}
        self.last_seen = self.clock()  # wait a full timeout before trying again
        self._broadcast(Prepare(self.me, self.ballot, self.log.commit))

    def _on_Promise(self, m: Promise) -> None:
        if m.ballot != self.ballot or self.is_leader:
            return
        self.promises[m.src] = m.accepted
        if len(self.promises) >= self.quorum:
            self._become_leader()

    def _become_leader(self) -> None:
        self.is_leader = True
        self.leader = self.me
        best: dict[int, tuple[Ballot, Any]] = {}
        for entries in self.promises.values():
            for slot, b, v in entries:
                if slot not in best or b > best[slot][0]:
                    best[slot] = (b, v)
        start = self.log.commit
        self.next_slot = max(start, max(best, default=-1) + 1, max(self.log.decided, default=-1) + 1)
        self.inflight = {}
        # Re-propose whatever may have been chosen; fill the holes with no-ops.
        for slot in range(start, self.next_slot):
            if slot not in self.log.decided:
                value = best[slot][1] if slot in best else NOOP
                self.inflight[slot] = (value, self.clock())
                self._broadcast(Accept(self.me, self.ballot, slot, value))
        self._send_heartbeat(self.clock())
        pending, self.pending = self.pending, []
        for value in pending:
            self._propose(value)

    def _send_heartbeat(self, now: float) -> None:
        self.last_hb = now
        for to in self.peers:
            if to != self.me:
                self._send(to, Heartbeat(self.me, self.ballot, self.log.commit))
        # Resend Accepts that have not been decided for a while (lost messages).
        for slot, (value, sent) in list(self.inflight.items()):
            if now - sent >= self.heartbeat:
                self.inflight[slot] = (value, now)
                self._broadcast(Accept(self.me, self.ballot, slot, value))

    def _on_Propose(self, m: Propose) -> None:
        if self.is_leader:
            self._propose(m.value)
        else:
            self.pending.append(m.value)  # forwarded on the next heartbeat we see

    def _on_Nack(self, m: Nack) -> None:
        self._observe(m.ballot)

    # ---- acceptor ---------------------------------------------------------- #

    def _on_Prepare(self, m: Prepare) -> None:
        if m.ballot >= self.promised:
            self._observe(m.ballot)
            self.last_seen = self.clock()  # someone is campaigning: let them finish
            entries = [[s, b, v] for s, (b, v) in self.accepted.items() if s >= m.first]
            self._send(m.src, Promise(self.me, m.ballot, entries))
        else:
            self._send(m.src, Nack(self.me, self.promised))

    def _on_Accept(self, m: Accept) -> None:
        if m.ballot >= self.promised:
            self._observe(m.ballot)
            self._follow(m.src)
            self.accepted[m.slot] = (m.ballot, m.value)
            self._broadcast(Accepted(self.me, m.ballot, m.slot, m.value), self.learners)
        else:
            self._send(m.src, Nack(self.me, self.promised))

    def _on_Heartbeat(self, m: Heartbeat) -> None:
        if m.ballot < self.promised:
            self._send(m.src, Nack(self.me, self.promised))  # tell a stale leader
            return
        self._observe(m.ballot)
        self._follow(m.src)
        if m.commit > self.log.commit:
            self._send(m.src, CatchUp(self.me, self.log.commit))

    def _follow(self, leader: str) -> None:
        self.leader = leader
        self.last_seen = self.clock()
        if leader != self.me and self.pending:
            pending, self.pending = self.pending, []
            for value in pending:
                self._send(leader, Propose(self.me, value))

    # ---- learner ----------------------------------------------------------- #

    def _on_Accepted(self, m: Accepted) -> None:
        if self.log.vote(m.src, m.ballot, m.slot, m.value):
            self.inflight.pop(m.slot, None)

    def _on_CatchUp(self, m: CatchUp) -> None:
        last = min(self.log.commit, m.first + 500)  # bounded batches
        entries = [[s, self.log.decided[s]] for s in range(m.first, last)]
        if entries:
            self._send(m.src, Decided(self.me, entries))

    def _on_Decided(self, m: Decided) -> None:
        for slot, value in m.entries:
            self.log.decide(slot, value)
            self.inflight.pop(slot, None)


class JobRunner(Process):
    """What every group replica does with its job, whatever orders its inputs.

    A job is a generator (see scenarios/*/config.py): each `yield (callee, args)`
    becomes Call(k) with k = next_seq[callee] (1, 2, 3, ...), stored in the outbox,
    and the job resumes with the first Result(k) that comes back. One job runs
    at a time, so replicas that start the same jobs in the same order give the
    same k to the same call. A job without yield is a plain function.

    Vector clock: `vclock` counts the calls run by groups with several callers
    ("G>J": 3 -> J has run G's calls up to k = 3). Only such a group adds
    entries, for its own callers, when it runs a call (internal_node.py). Every
    Call carries the caller's vclock and every Result the callee's, and both
    are merged (max) in execution order: a Call's clock when its job starts, a
    Result's clock when the job resumes. So vclock is part of the replicated
    state, the same on every replica, and a Call's clock lists every call into
    a group with several callers that happened before it.

    Subclasses decide where work comes from and what happens when it is done:
        _decided(value)        a value Paxos decided (if this node runs Paxos)
        _next_job()            -> (ctx, input) to run next, or None
        _job_done(ctx, value)  the job returned `value`
    """

    def __init__(self, uid: str, net: Network, cfg: dict):
        super().__init__(uid, net)
        self.group: str = cfg["group"]
        self.mode: str = cfg["mode"]
        self.members: list[str] = cfg["members"]
        self.callees: dict[str, list[str]] = cfg["callees"]
        self.job = cfg["job"]
        self.timing: dict = cfg["timing"]
        self.heartbeat: float = self.timing["heartbeat"]
        self.call_retry: float = self.timing.get("call_retry", self.timing["fetch_timeout"])
        self.px: Paxos | None = None

        # Replicated state: the same on every replica that ran the same jobs
        self.state: dict[str, Any] = {}  # the job's state (bench compares it)
        self.next_seq: dict[str, int] = {g: 0 for g in self.callees}  # last k used per callee
        self.outbox: dict[tuple[str, int], tuple[Any, dict]] = {}  # (callee, k) -> (args, clock), until Stable
        self.vclock: dict[str, int] = {}  # "caller>callee" -> calls run, as far as this replica knows
        self.history: list = []  # every job's (ctx, input), in the order this replica ran them

        # Local progress
        self.current: dict | None = None  # the job waiting for a Result
        self.done_k: dict[str, int] = {g: 0 for g in self.callees}  # results received up to k
        self.told_k: dict[str, int] = {g: 0 for g in self.callees}  # last Executed sent
        self.last_executed = 0.0

    # ---- hooks -------------------------------------------------------------- #

    def _decided(self, value: Any) -> None:
        raise NotImplementedError

    def _next_job(self) -> tuple[Any, Any] | None:
        raise NotImplementedError

    def _job_done(self, ctx: Any, value: Any) -> None:
        raise NotImplementedError

    # ---- Paxos -------------------------------------------------------------- #

    @property
    def is_leader(self) -> bool:
        return bool(self.px and self.px.is_leader)

    def _start_paxos(self) -> None:
        self.px = Paxos(
            self.uid,
            self.members,
            heartbeat=self.heartbeat,
            timeout=self.timing["election_timeout"],
            clock=self.now,
        )
        # Acceptor state lives on the simulated disk so a restart keeps its promises.
        # `accepted` is the disk's own dict, so every write to it is already durable.
        self.px.promised = tuple(self.disk.get("promised", ZERO))
        self.px.accepted = self.disk.setdefault("accepted", {})

    def _paxos(self, out: list[tuple[str, Msg]]) -> None:
        """Send what Paxos produced, save the promise, run newly decided values."""
        self.disk["promised"] = self.px.promised  # before the messages leave
        self.send_all(out)
        for _slot, value in self.px.committed():
            if value is not NOOP:
                self._decided(value)
        self._run()

    # ---- network.Process callbacks ------------------------------------------ #

    def on_tick(self) -> None:
        if self.px is not None:
            self._paxos(self.px.tick())
        if self.current and self.now() - self.current["sent"] >= self.call_retry:
            self._send_call()  # the Call or its Result was lost
        if self.now() - self.last_executed >= self.heartbeat:
            self._send_executed()

    def on_message(self, msg: Msg) -> None:
        if isinstance(msg, PAXOS_MESSAGES):
            if self.px is not None:
                self._paxos(self.px.receive(msg))
        elif isinstance(msg, Result):
            self._on_result(msg)
        elif isinstance(msg, Fetch):
            sent = self.outbox.get((msg.group, msg.k))
            if sent is not None:
                args, clock = sent
                self.send(msg.src, Call(self.uid, self.group, msg.k, args, clock))
        elif isinstance(msg, Stable):
            for key in [key for key in self.outbox if key[0] == msg.group and key[1] < msg.k]:
                del self.outbox[key]

    # ---- running jobs -------------------------------------------------------- #

    def _run(self) -> None:
        """Start jobs until one waits for a Result or there is no work."""
        while self.current is None:
            work = self._next_job()
            if work is None:
                return
            ctx, arg = work
            self.history.append((ctx, arg))
            out = self.job(self.state, arg)
            if inspect.isgenerator(out):
                self._resume(ctx, out, None, first=True)
            else:
                self._job_done(ctx, out)

    def _resume(self, ctx: Any, gen, value: Any, first: bool = False) -> None:
        """Run the job until its next call (send it) or its end."""
        try:
            callee, args = next(gen) if first else gen.send(value)
        except StopIteration as stop:
            self.current = None
            self._job_done(ctx, stop.value)
            return
        if callee not in self.callees:
            raise ValueError(f"{self.group} calls {callee!r}, which is not in TOPOLOGY[{self.group!r}]")
        self.next_seq[callee] += 1
        k = self.next_seq[callee]
        clock = dict(self.vclock)
        self.outbox[(callee, k)] = (args, clock)
        self.current = {"ctx": ctx, "gen": gen, "callee": callee, "k": k, "args": args, "clock": clock}
        self._send_call()

    def _send_call(self) -> None:
        cur = self.current
        cur["sent"] = self.now()
        for dst in self.callees[cur["callee"]]:
            self.send(dst, Call(self.uid, self.group, cur["k"], cur["args"], cur["clock"]))

    def _merge(self, clock: dict[str, int]) -> None:
        for edge, n in clock.items():
            if n > self.vclock.get(edge, 0):
                self.vclock[edge] = n

    def _on_result(self, msg: Result) -> None:
        cur = self.current
        if cur is None or msg.group != cur["callee"] or msg.k != cur["k"]:
            return  # a duplicate, or the answer to a call already finished
        self.done_k[msg.group] = msg.k
        self._merge(msg.clock)
        self._resume(cur["ctx"], cur["gen"], msg.value)
        self._run()

    def _send_executed(self) -> None:
        """Tell each callee how far this replica got, so it can drop cached results.
        At most once per heartbeat and only when it changed, not once per call."""
        self.last_executed = self.now()
        for callee, k in self.done_k.items():
            if k > self.told_k[callee]:
                self.told_k[callee] = k
                for dst in self.callees[callee]:
                    self.send(dst, Executed(self.uid, self.group, k + 1))


class ExposedNode(JobRunner):
    """Exposed group replica (F): orders client requests with Multi-Paxos, skips
    repeats by (client, rid) and runs the job for each one in log order."""

    def __init__(self, uid: str, net: Network, cfg: dict):
        super().__init__(uid, net, cfg)
        self._start_paxos()
        self.replied: dict[tuple[str, int], Any] = {}  # (client, rid) -> result
        self.queue: deque[dict] = deque()  # decided requests not run yet

    def on_message(self, msg: Msg) -> None:
        if isinstance(msg, Request):
            key = (msg.src, msg.rid)
            if key in self.replied:  # retry of a request that already ran
                self.send(msg.src, Reply(self.uid, msg.rid, self.replied[key]))
            else:
                self._paxos(self.px.propose({"client": msg.src, "rid": msg.rid, "op": msg.op}))
        else:
            super().on_message(msg)

    def _decided(self, value: dict) -> None:
        self.queue.append(value)

    def _next_job(self) -> tuple[dict, Any] | None:
        while self.queue:
            req = self.queue.popleft()
            key = (req["client"], req["rid"])
            if key in self.replied:  # decided twice because the client retried
                if self.is_leader:
                    self.send(req["client"], Reply(self.uid, req["rid"], self.replied[key]))
                continue
            return req, req["op"]
        return None

    def _job_done(self, req: dict, result: Any) -> None:
        self.replied[(req["client"], req["rid"])] = result
        if self.is_leader:
            self.send(req["client"], Reply(self.uid, req["rid"], result))
