"""
The protocol: every message exchanged by clients, Paxos replicas and groups.

Messages are dataclasses. encode(msg) -> bytes and decode(bytes) -> msg turn
them into JSON and back, so the network only has to move bytes.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any

Ballot = tuple[int, str]  # (round, node uid), compared lexicographically
ZERO: Ballot = (0, "")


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
#
# `clock` is a vector clock over the calls into groups that have several
# callers: {"G>J": 2, "H>J": 1} means 2 calls G -> J and 1 call H -> J happened
# before. A group with several callers runs a call only after every call its
# clock lists. Keys are "caller>callee" strings because JSON keys are strings.
@dataclass
class Call(Msg):
    group: str  # calling (upstream) group
    k: int  # gap-free sequence number for this (upstream, downstream) pair
    args: Any
    clock: dict = field(default_factory=dict)  # calls that happened before this one


@dataclass
class Result(Msg):
    group: str  # group that executed the call (downstream)
    k: int
    value: Any
    clock: dict = field(default_factory=dict)  # the callee's clock when the call finished


@dataclass
class Fetch(Msg):  # downstream asks an upstream replica for outbox[k]; answered with a Call (and its clock)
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
    fields = {k: v for k, v in msg.__dict__.items() if not (k == "clock" and not v)}  # empty clock: the default
    return json.dumps({"type": type(msg).__name__, **fields}, separators=(",", ":")).encode()


def decode(data: bytes | str) -> Msg:
    d = json.loads(data)
    return MESSAGES[d.pop("type")](**d)
