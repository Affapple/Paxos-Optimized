"""
Shared protocol: message types, wire format, config helpers and a Multi-Paxos core.

The Paxos core does no I/O. It has three entry points, and each one returns a
list of ``(destination_uid, message)`` pairs that the caller must send:

    px = Paxos("G1-0", ["G1-0", "G1-1", "G1-2"])
    out = px.tick()            # call often (every few ms): heartbeats, elections, resends
    out = px.receive(msg)      # call for every Paxos message that arrives
    out = px.propose(value)    # order a value; forwarded to the leader if needed
    for slot, value in px.committed():   # decided values, in slot order, each once
        ...                              # value None is a no-op filler: skip it

Values must be JSON-serializable. Values are not deduplicated: if a client
retries, the same request can be decided in two slots, so the application
must deduplicate (for example by (client, rid)).
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

Ballot = tuple[int, str]  # (round, node uid), compared lexicographically
ZERO: Ballot = (0, "")
NOOP = None  # value a new leader proposes to fill an empty slot


# --------------------------------------------------------------------------- #
# Messages
# --------------------------------------------------------------------------- #


@dataclass
class Msg:
    src: str  # uid of the sender (node uid or client id)


class _HasBallot:
    def __post_init__(self):  # JSON turns tuples into lists: put the tuples back
        self.ballot = (int(self.ballot[0]), str(self.ballot[1]))


# Client <-> exposed group
@dataclass
class Request(Msg):
    rid: int  # request id, unique per client
    op: Any


@dataclass
class Reply(Msg):
    rid: int
    result: Any


# Paxos, inside one group
@dataclass
class Propose(Msg):  # a follower forwards a value to the leader
    value: Any


@dataclass
class Prepare(_HasBallot, Msg):  # 1a
    ballot: Ballot
    first: int  # only report accepted slots >= first


@dataclass
class Promise(_HasBallot, Msg):  # 1b
    ballot: Ballot
    accepted: list = field(default_factory=list)  # [[slot, ballot, value], ...]

    def __post_init__(self):
        super().__post_init__()
        self.accepted = [[s, (int(b[0]), str(b[1])), v] for s, b, v in self.accepted]


@dataclass
class Accept(_HasBallot, Msg):  # 2a
    ballot: Ballot
    slot: int
    value: Any


@dataclass
class Accepted(_HasBallot, Msg):  # 2b, sent to all peers and extra learners
    ballot: Ballot
    slot: int
    value: Any


@dataclass
class Nack(_HasBallot, Msg):  # "I already promised this higher ballot"
    ballot: Ballot


@dataclass
class Heartbeat(_HasBallot, Msg):
    ballot: Ballot
    commit: int  # every slot below this is decided at the leader


@dataclass
class CatchUp(Msg):  # "send me the decided slots from `first` on"
    first: int


@dataclass
class Decided(Msg):
    entries: list  # [[slot, value], ...]


# Chained calls between groups (G_up -> G_down)
@dataclass
class Call(Msg):
    group: str  # calling (upstream) group
    k: int  # gap-free sequence number for this (upstream, downstream) pair
    args: Any


@dataclass
class Result(Msg):
    group: str  # group that executed the call (downstream)
    k: int
    value: Any


@dataclass
class Fetch(Msg):  # downstream asks an upstream replica for outbox[k]; answered with a Call
    group: str  # group that asks (downstream)
    k: int


@dataclass
class Executed(Msg):  # upstream replica executed past k: downstream may drop result[<k]
    group: str
    k: int


@dataclass
class Stable(Msg):  # downstream snapshot covers every call < k: upstream may drop outbox[<k]
    group: str
    k: int


MESSAGES = {cls.__name__: cls for cls in Msg.__subclasses__()}
PAXOS_MESSAGES = (Propose, Prepare, Promise, Accept, Accepted, Nack, Heartbeat, CatchUp, Decided)


def encode(msg: Msg) -> bytes:
    return json.dumps({"type": type(msg).__name__, **msg.__dict__}, separators=(",", ":")).encode()


def decode(data: bytes | str) -> Msg:
    d = json.loads(data)
    return MESSAGES[d.pop("type")](**d)


# --------------------------------------------------------------------------- #
# Config
# --------------------------------------------------------------------------- #


def load_config(path: str | Path | None = None) -> dict:
    path = Path(path) if path else Path(__file__).with_name("config.json")
    return json.loads(path.read_text())


def members(cfg: dict, group: str) -> list[str]:
    return sorted(cfg["groups"][group]["nodes"])


def group_of(cfg: dict, uid: str) -> str:
    return next(g for g, spec in cfg["groups"].items() if uid in spec["nodes"])


def address(cfg: dict, uid: str) -> tuple[str, int]:
    return cfg["host"], cfg["groups"][group_of(cfg, uid)]["nodes"][uid]


def callees(cfg: dict, group: str, topology: str | None = None) -> list[str]:
    """Groups that `group` calls in the given (default: active) topology."""
    return cfg["topologies"][topology or cfg["topology"]].get(group, [])


def callers(cfg: dict, group: str, topology: str | None = None) -> list[str]:
    """Groups that call `group` in the given (default: active) topology."""
    topo = cfg["topologies"][topology or cfg["topology"]]
    return sorted(g for g, down in topo.items() if group in down)


# --------------------------------------------------------------------------- #
# Multi-Paxos
# --------------------------------------------------------------------------- #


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
