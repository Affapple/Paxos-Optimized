"""
Exposed group node (F): the group clients talk to. It always runs Paxos.
Paxos and Learner are defined here and reused by internal_node.py.

Clients send Request messages here. The group orders them with Multi-Paxos,
skips repeated requests by (client, rid) and executes the decided log in slot
order (f1). When f1 calls a downstream group, the node takes
k = next_seq[callee] (1, 2, 3, ...), stores outbox[k] = args, sends Call(k)
and runs f2 when the first Result(k) arrives. It answers Fetch(k) from
outbox[k] and drops outbox entries once a Stable message covers them.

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

import time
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


class ExposedNode(Process):
    """Exposed group replica (F): runs Multi-Paxos, deduplicates client requests,
    calls downstream groups via gap-free Call(k), and answers Fetch(k) from outbox."""

    def __init__(self, uid: str, net: Network, cfg: dict):
        super().__init__(uid, net)
        self.cfg = cfg
        self.group: str = cfg["group"]
        self.callees: dict[str, list[str]] = cfg["callees"]
        self.job = cfg["job"]
        timing = cfg.get("timing", {})

        self.px = Paxos(
            me=uid,
            peers=cfg["members"],
            heartbeat=timing.get("heartbeat", 0.05),
            timeout=timing.get("election_timeout", 0.3),
            clock=self.now,
        )

        # Restore Paxos acceptor state from simulated stable storage on restart
        if "promised" in self.disk:
            self.px.promised = self.disk["promised"]
        if "accepted" in self.disk:
            self.px.accepted = dict(self.disk["accepted"])

        # Application state (compared across live replicas by bench.py)
        self.state: dict[str, Any] = {}

        # Deduplication & outbox state
        self.replied: dict[tuple[str, int], Any] = {}  # (client, rid) -> final result
        self.next_seq: dict[str, int] = {g: 0 for g in self.callees}
        self.outbox: dict[tuple[str, int], Any] = {}  # (callee_group, k) -> args

        # In-flight execution waiting for downstream Result(k) messages
        self.queue: list[dict[str, Any]] = []  # decided client ops waiting to run
        self.current: dict[str, Any] | None = None
        self.pending_calls: dict[str, int] = {}  # callee_group -> expected k
        self.got_results: dict[str, Any] = {}  # callee_group -> returned value

    @property
    def is_leader(self) -> bool:
        return self.px.is_leader

    def _persist(self) -> None:
        self.disk["promised"] = self.px.promised
        self.disk["accepted"] = dict(self.px.accepted)

    # ---- network.Process callbacks ----------------------------------------- #

    def on_tick(self) -> None:
        self.send_all(self.px.tick())
        self._persist()
        self._drain_committed()

    def on_message(self, msg: Msg) -> None:
        if isinstance(msg, PAXOS_MESSAGES):
            self.send_all(self.px.receive(msg))
            self._persist()
            self._drain_committed()

        elif isinstance(msg, Request):
            key = (msg.src, msg.rid)
            if key in self.replied:
                self.send(msg.src, Reply(self.uid, msg.rid, self.replied[key]))
                return
            self.send_all(self.px.propose({"client": msg.src, "rid": msg.rid, "op": msg.op}))
            self._persist()
            self._drain_committed()

        elif isinstance(msg, Result):
            self._on_result(msg)

        elif isinstance(msg, Fetch):
            entry = self.outbox.get((msg.group, msg.k))
            if entry is not None:
                self.send(msg.src, Call(self.uid, self.group, msg.k, entry))

        elif isinstance(msg, Stable):
            for (g, k) in list(self.outbox):
                if g == msg.group and k < msg.k:
                    del self.outbox[(g, k)]

    # ---- deterministic execution ------------------------------------------- #

    def _drain_committed(self) -> None:
        for _slot, value in self.px.committed():
            if value is NOOP:
                continue
            self.queue.append(value)
        self._step()

    def _step(self) -> None:
        """Execute one decided request at a time in strict log order."""
        while self.current is None and self.queue:
            req = self.queue.pop(0)
            key = (req["client"], req["rid"])

            # Skip duplicates decided in multiple slots after client retries
            if key in self.replied:
                if self.is_leader:
                    self.send(req["client"], Reply(self.uid, req["rid"], self.replied[key]))
                continue

            # No downstream callees: run locally and finish immediately
            if not self.callees:
                result = self._run_f1(req["op"])
                self._finish_request(req, result)
                continue

            # Run f1 to prepare downstream arguments, store in outbox, and send Call(k)
            args = self._run_f1(req["op"])
            self.current = req
            self.pending_calls = {}
            self.got_results = {}

            for callee, nodes in self.callees.items():
                self.next_seq[callee] += 1
                k = self.next_seq[callee]
                self.outbox[(callee, k)] = args
                self.pending_calls[callee] = k
                for dst in nodes:
                    self.send(dst, Call(self.uid, self.group, k, args))

    def _on_result(self, msg: Result) -> None:
        if self.current is None:
            return
        expected_k = self.pending_calls.get(msg.group)
        if expected_k != msg.k or msg.group in self.got_results:
            return

        self.got_results[msg.group] = msg.value

        # Let downstream know we have executed past k (for result-cache GC)
        for dst in self.callees.get(msg.group, []):
            self.send(dst, Executed(self.uid, self.group, msg.k + 1))

        # Once all callees have answered, run f2 and move to the next slot
        if len(self.got_results) == len(self.pending_calls):
            req = self.current
            self.current = None
            final = self._run_f2(self.got_results)
            self._finish_request(req, final)
            self._step()

    def _finish_request(self, req: dict[str, Any], result: Any) -> None:
        key = (req["client"], req["rid"])
        self.replied[key] = result
        if self.is_leader:
            self.send(req["client"], Reply(self.uid, req["rid"], result))

    # ---- job adapters (adjust to match scenarios/*/config.py) -------------- #

    def _run_f1(self, op: Any) -> Any:
        if isinstance(self.job, dict) and "f1" in self.job:
            return self.job["f1"](self.state, op)
        return self.job(self.state, op)

    def _run_f2(self, results: dict[str, Any]) -> Any:
        if isinstance(self.job, dict) and "f2" in self.job:
            return self.job["f2"](self.state, results)
        # Fallback if job is a single function: record results deterministically
        self.state["last"] = results
        return results
