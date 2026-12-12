"""
Simulated network: the middleware every message goes through.

There are no real sockets. Each node is a Process object living in one Python
process. When a node sends a message, the network encodes it to JSON, decides
its fate (delivered, delayed, duplicated, dropped) and puts it in a time-ordered
queue; later it decodes it and hands it to the destination's on_message().
Time is simulated, so runs are fast and the same seed always gives the same run.

bench.py builds it from the NETWORK section of a scenario file:

    NETWORK = {
        "seed": 0, "latency": 0.001, "jitter": 0.0005, "tick": 0.005,
        "faults": [
            {"drop": 0.2},                                  # 20% loss on every link
            {"drop": 1.0, "types": ["Call"], "dst": "G"},   # lose every Call to G
            {"dup": 0.1, "jitter": 0.01},                   # duplicate and reorder
        ],
    }
    net = Network(NETWORK, groups={"F": ["F1", "F2", "F3"], ...})

The same controls can be used while it runs:

    net.spawn("F1", factory)                    # factory(uid, net) -> Process
    net.faults(drop=0.2); net.remove(rule_id); net.clear()
    p = net.partition(["F1"], ["F2", "F3"])     # cut links between sides
    net.kill("F1"); net.restart("F1")           # crash; restart with empty memory
    net.at(0.5, lambda: net.kill("F1"))         # schedule an action
    net.run(1.0)                                # advance 1 simulated second
    net.run(until=lambda: client.done)          # or until a condition holds
    net.stats                                   # message counts, by type, bytes

A node only sees the network through its Process base class: self.send(),
self.now(), self.disk (a dict that survives restarts) and the on_start(),
on_message() and on_tick() callbacks.
"""

from __future__ import annotations

import heapq
import itertools
import random
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from typing import Callable, Iterable

from protocol import Msg, decode, encode


class Process:
    """Base class for anything attached to the network (nodes and clients)."""

    def __init__(self, uid: str, net: Network):
        self.uid = uid
        self.net = net

    @property
    def disk(self) -> dict:
        """Simulated stable storage: kept across kill/restart, unlike attributes."""
        return self.net.disks[self.uid]

    def now(self) -> float:
        return self.net.now

    def send(self, to: str, msg: Msg) -> None:
        self.net.send(self.uid, to, msg)

    def send_all(self, out: Iterable[tuple[str, Msg]]) -> None:
        """Send a list of (destination, message) pairs, as Paxos returns them."""
        for to, msg in out:
            self.send(to, msg)

    def on_start(self) -> None:
        """Called once after the process is created (also after a restart)."""

    def on_message(self, msg: Msg) -> None:
        """Called for every message delivered to this process."""

    def on_tick(self) -> None:
        """Called every `tick` simulated seconds: timers, Paxos tick, retries."""


@dataclass
class Rule:
    """A fault applied to every message that matches src, dst and types."""

    src: set[str] | None = None  # None matches everything
    dst: set[str] | None = None
    types: set[str] | None = None
    match: Callable[[str, str, Msg], bool] | None = None
    drop: float = 0.0  # probability the message is lost
    dup: float = 0.0  # probability one extra copy is sent
    delay: float = 0.0  # extra fixed delay (seconds)
    jitter: float = 0.0  # extra random delay in [0, jitter): reorders messages

    def applies(self, src: str, dst: str, msg: Msg) -> bool:
        return (
            (self.src is None or src in self.src)
            and (self.dst is None or dst in self.dst)
            and (self.types is None or type(msg).__name__ in self.types)
            and (self.match is None or self.match(src, dst, msg))
        )


@dataclass
class Stats:
    sent: int = 0  # messages handed to the network
    delivered: int = 0  # copies that reached a live process
    dropped: int = 0  # lost by a fault rule
    lost: int = 0  # arrived at a dead or unknown process
    duplicated: int = 0  # extra copies created
    bytes: int = 0
    by_type: Counter = field(default_factory=Counter)


DEFAULTS = {"seed": 0, "latency": 0.001, "jitter": 0.0005, "tick": 0.005, "faults": []}


class Network:
    def __init__(self, config: dict | None = None, groups: dict[str, list[str]] | None = None):
        """config: a scenario's NETWORK section (missing keys use DEFAULTS).
        groups: group name -> uids, so fault rules can name whole groups."""
        cfg = {**DEFAULTS, **(config or {})}
        self.rng = random.Random(cfg["seed"])
        self.latency = cfg["latency"]  # base one-way delay
        self.jitter = cfg["jitter"]  # random extra delay in [0, jitter)
        self.tick = cfg["tick"]
        self.now = 0.0

        self.groups = {g: sorted(uids) for g, uids in (groups or {}).items()}
        self.nodes: dict[str, Process] = {}
        self.factories: dict[str, Callable[[str, Network], Process]] = {}
        self.alive: set[str] = set()
        self.disks: dict[str, dict] = defaultdict(dict)

        self.rules: dict[int, Rule] = {}
        self.stats = Stats()
        self.trace: list | None = None  # set to [] to record (time, src, dst, type, fate)

        self._queue: list = []
        self._seq = itertools.count()  # tie-breaker: equal times keep send order
        self._rule_ids = itertools.count(1)
        self.at(0.0, self._tick)
        for rule in cfg["faults"]:
            self.faults(**rule)

    # ---- processes --------------------------------------------------------- #

    def spawn(self, uid: str, factory: Callable[[str, Network], Process]) -> Process:
        self.factories[uid] = factory
        return self._start(uid)

    def kill(self, uid: str) -> None:
        """Crash: the process stops; messages to it are lost until restart."""
        self.alive.discard(uid)

    def restart(self, uid: str) -> Process:
        """Start a fresh process with the same uid. Only self.disk survives."""
        return self._start(uid)

    def _start(self, uid: str) -> Process:
        node = self.factories[uid](uid, self)
        self.nodes[uid] = node
        self.alive.add(uid)
        node.on_start()
        return node

    def members(self, *names: str) -> set[str]:
        """Expand group names and/or uids to a set of uids."""
        out = set()
        for name in names:
            out.update(self.groups.get(name, [name]))
        return out

    # ---- faults ------------------------------------------------------------ #

    def faults(
        self,
        drop: float = 0.0,
        dup: float = 0.0,
        delay: float = 0.0,
        jitter: float = 0.0,
        src: str | Iterable[str] | None = None,
        dst: str | Iterable[str] | None = None,
        types: Iterable[str | type] | None = None,
        match: Callable[[str, str, Msg], bool] | None = None,
    ) -> int:
        """Add a fault rule; src/dst take uids or group names. Returns its id."""

        def expand(x):
            if x is None:
                return None
            return self.members(*([x] if isinstance(x, str) else x))

        names = None if types is None else {t if isinstance(t, str) else t.__name__ for t in types}
        rule = Rule(expand(src), expand(dst), names, match, drop, dup, delay, jitter)
        rule_id = next(self._rule_ids)
        self.rules[rule_id] = rule
        return rule_id

    def partition(self, *sides: Iterable[str]) -> int:
        """Drop every message between different sides. Nodes not listed are unaffected."""
        side = {uid: i for i, names in enumerate(sides) for uid in self.members(*names)}
        return self.faults(drop=1.0, match=lambda s, d, m: s in side and d in side and side[s] != side[d])

    def remove(self, rule_id: int) -> None:
        self.rules.pop(rule_id, None)

    def clear(self) -> None:
        self.rules.clear()

    # ---- messages ---------------------------------------------------------- #

    def send(self, src: str, dst: str, msg: Msg) -> None:
        if src not in self.alive:
            return  # a crashed process sends nothing
        data = encode(msg)
        self.stats.sent += 1
        self.stats.bytes += len(data)
        self.stats.by_type[type(msg).__name__] += 1

        copies, extra = 1, 0.0
        for rule in self.rules.values():
            if not rule.applies(src, dst, msg):
                continue
            if self.rng.random() < rule.drop:
                self.stats.dropped += 1
                self._record(src, dst, msg, "dropped")
                return
            if self.rng.random() < rule.dup:
                copies += 1
                self.stats.duplicated += 1
            extra += rule.delay + self.rng.uniform(0, rule.jitter)

        for _ in range(copies):
            delay = self.latency + self.rng.uniform(0, self.jitter) + extra
            self.at(delay, self._deliver, src, dst, data)

    def _deliver(self, src: str, dst: str, data: bytes) -> None:
        msg = decode(data)  # a fresh object: nodes never share state through messages
        if dst not in self.alive:
            self.stats.lost += 1
            self._record(src, dst, msg, "lost")
            return
        self.stats.delivered += 1
        self._record(src, dst, msg, "delivered")
        self.nodes[dst].on_message(msg)

    def _record(self, src: str, dst: str, msg: Msg, fate: str) -> None:
        if self.trace is not None:
            self.trace.append((self.now, src, dst, type(msg).__name__, fate))

    def reset_stats(self) -> None:
        self.stats = Stats()

    # ---- time -------------------------------------------------------------- #

    def at(self, delay: float, fn: Callable, *args) -> None:
        """Run fn(*args) `delay` simulated seconds from now."""
        heapq.heappush(self._queue, (self.now + delay, next(self._seq), fn, args))

    def _tick(self) -> None:
        for uid in sorted(self.alive):
            if uid in self.alive:  # a tick can kill another process
                self.nodes[uid].on_tick()
        self.at(self.tick, self._tick)

    def run(self, duration: float | None = None, until: Callable[[], bool] | None = None, limit: float = 60.0) -> bool:
        """Advance simulated time by `duration`, or until until() is true (at most
        `limit` seconds). Returns True if until() became true."""
        end = self.now + (duration if duration is not None else limit)
        while self._queue and self._queue[0][0] <= end:
            if until and until():
                return True
            t, _, fn, args = heapq.heappop(self._queue)
            self.now = t
            fn(*args)
        self.now = end
        return bool(until and until())
