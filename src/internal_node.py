"""
Internal group node (G, H, J): a group that only other groups call, never a
client. This is the group the project optimizes. cfg["mode"] selects:

baseline
    The group runs its own Paxos, like F: every Call it receives is proposed
    and ordered again before it executes. This is the redundant second
    consensus round the project removes.

optimized
    No Paxos. The callers' logs already fixed the order, so the node executes
    each caller's Call(k) messages strictly in order of k. With several callers
    (J in the diamond) the node records each call it runs in the vector clock
    ("G>J": k), the clock travels back with Results and forward with Calls, so
    every Call carries the calls into this group that happened before it, and
    the node runs a call only once it has run all of them. Every replica
    therefore runs the calls in the order they were made, whatever order they
    arrive in. Calls that arrive early are buffered; if a call that is needed
    (the next k of a caller, or one a clock lists) is still missing after
    fetch_timeout, the node sends Fetch(k) to a replica of that caller.

    This needs one entry group above the node: then every call is made after
    the previous one returned, so the clocks order all calls. Callers below
    different entry groups (A and B in id_gen_balanced) make calls at the same
    time, which no clock can order: each replica runs them in the order they
    arrive, and the replicas disagree. That is the limit of the optimization.

In both modes a call runs once per replica: next_k[caller] is the next k to
run, and anything below it is a repeat. Results are cached in results[k] to
answer repeated Calls, and dropped once every caller replica has sent Executed
past k. Running the job, and calling further groups, is JobRunner's work
(exposed_node.py).
"""

from __future__ import annotations

from collections import deque
from typing import Any

from exposed_node import JobRunner
from network import Network
from protocol import Call, Executed, Fetch, Msg, Result


class InternalNode(JobRunner):
    def __init__(self, uid: str, net: Network, cfg: dict):
        super().__init__(uid, net, cfg)
        self.callers: dict[str, list[str]] = cfg["callers"]
        self.fetch_timeout: float = self.timing["fetch_timeout"]
        if self.mode == "baseline":
            self._start_paxos()

        # Replicated: which call of each caller runs next, and cached results
        self.caller_order: list[str] = sorted(self.callers)
        self.next_k: dict[str, int] = {g: 1 for g in self.caller_order}
        self.results: dict[tuple[str, int], tuple[Any, dict]] = {}  # (caller, k) -> (result, clock)
        self.buffer: dict[tuple[str, int], tuple[Any, dict]] = {}  # (caller, k) -> (args, clock), not run yet

        # baseline: calls in the order Paxos decided them
        self.log: deque[tuple[str, int]] = deque()
        self.proposed: dict[tuple[str, int], float] = {}  # (caller, k) -> when I proposed it

        # optimized: gap filling
        self.gap_since: dict[str, float] = {}  # caller -> when a needed call was first missing
        self.fetch_rr: dict[str, int] = {g: 0 for g in self.caller_order}

        # cache cleanup: how far each caller replica says it got
        self.executed_by: dict[str, dict[str, int]] = {
            g: {u: 0 for u in uids} for g, uids in self.callers.items()
        }

    # ---- network.Process callbacks ----------------------------------------- #

    def on_tick(self) -> None:
        super().on_tick()
        if self.mode == "optimized":
            self._check_gaps()

    def on_message(self, msg: Msg) -> None:
        if isinstance(msg, Call):
            self._on_call(msg)
        elif isinstance(msg, Executed):
            self._on_executed(msg)
        else:
            super().on_message(msg)

    # ---- receiving calls ---------------------------------------------------- #

    def _on_call(self, msg: Call) -> None:
        key = (msg.group, msg.k)
        if key in self.results:  # already ran: answer from the cache
            value, clock = self.results[key]
            self.send(msg.src, Result(self.uid, self.group, msg.k, value, clock))
            return
        if msg.k < self.next_k[msg.group]:
            return  # ran, and every caller replica already has the result

        if self.mode == "baseline":
            # Every caller replica sends the same Call: propose it once, again
            # only if it is still not decided after call_retry (lost proposal).
            if self.now() - self.proposed.get(key, float("-inf")) >= self.call_retry:
                self.proposed[key] = self.now()
                value = {"caller": msg.group, "k": msg.k, "args": msg.args}
                if msg.clock:
                    value["clock"] = msg.clock
                self._paxos(self.px.propose(value))
            return

        self.buffer.setdefault(key, (msg.args, msg.clock))
        self._run()

    def _decided(self, value: dict) -> None:  # baseline only
        key = (value["caller"], value["k"])
        if value["k"] >= self.next_k[value["caller"]]:
            self.buffer.setdefault(key, (value["args"], value.get("clock", {})))
            self.log.append(key)

    def _missing(self, caller: str, clock: dict[str, int]) -> list[str]:
        """Callers with a call that must run before `caller`'s call with this
        clock, and that has not run yet. The caller's own earlier calls are
        covered by k, so only the other callers are checked."""
        return [
            other
            for other in self.caller_order
            if other != caller and clock.get(f"{other}>{self.group}", 0) >= self.next_k[other]
        ]

    def _check_gaps(self) -> None:
        """Pull a needed Call(k) from an upstream replica's outbox on timeout.
        A caller's next call is needed if a later call of the same caller is
        buffered, or if a buffered call's clock says it happened before."""
        needed = set()
        for (caller, k), (_args, clock) in self.buffer.items():
            if k > self.next_k[caller]:
                needed.add(caller)
            needed.update(self._missing(caller, clock))
        now = self.now()
        for caller in self.caller_order:
            expected = self.next_k[caller]
            if caller not in needed or (caller, expected) in self.buffer:
                self.gap_since.pop(caller, None)
                continue
            since = self.gap_since.setdefault(caller, now)
            if now - since >= self.fetch_timeout:
                peers = self.callers[caller]
                dst = peers[self.fetch_rr[caller] % len(peers)]
                self.fetch_rr[caller] += 1
                self.send(dst, Fetch(self.uid, self.group, expected))
                self.gap_since[caller] = now

    # ---- choosing the next call (JobRunner hooks) --------------------------- #

    def _next_job(self) -> tuple[tuple[str, int], Any] | None:
        key = self._next_baseline() if self.mode == "baseline" else self._next_optimized()
        if key is None:
            return None
        caller, k = key
        self.next_k[caller] = k + 1
        self.proposed.pop(key, None)
        self.gap_since.pop(caller, None)
        args, clock = self.buffer.pop(key)
        self._merge(clock)  # in execution order, so every replica's clock is the same
        if self.mode == "optimized" and len(self.callers) > 1:
            self.vclock[f"{caller}>{self.group}"] = k  # tell later calls this one came first
        return key, args

    def _next_baseline(self) -> tuple[str, int] | None:
        """The first call in log order that is next for its caller. Repeats (a
        call decided in several slots, since every caller replica proposes it)
        are below next_k and are dropped, so they never run twice."""
        for key in list(self.log):
            caller, k = key
            if k < self.next_k[caller]:
                self.log.remove(key)
            elif k == self.next_k[caller]:
                self.log.remove(key)
                return key
        return None

    def _next_optimized(self) -> tuple[str, int] | None:
        """The next call of a caller whose clock lists no call still to run.
        With one entry group above, calls are made one after another, so at
        most one buffered call is ready at a time: the earliest one made. With
        several, calls made at the same time are all ready, and the first
        caller in name order wins on this replica: arrival decides."""
        for caller in self.caller_order:
            key = (caller, self.next_k[caller])
            if key in self.buffer and not self._missing(caller, self.buffer[key][1]):
                return key
        return None

    def _job_done(self, key: tuple[str, int], value: Any) -> None:
        caller, k = key
        clock = dict(self.vclock)
        self.results[key] = (value, clock)
        # To every replica of the caller, so each of them can go on
        for dst in self.callers[caller]:
            self.send(dst, Result(self.uid, self.group, k, value, clock))

    # ---- cache cleanup ------------------------------------------------------- #

    def _on_executed(self, msg: Executed) -> None:
        # A restarted caller replays from the beginning. Its old Executed
        # messages do not prove that it can recover without these results.
        if self.timing.get("retain_results", False):
            return
        seen = self.executed_by.get(msg.group)
        if seen is None or msg.src not in seen:
            return
        seen[msg.src] = max(seen[msg.src], msg.k)
        watermark = min(seen.values())
        for key in [key for key in self.results if key[0] == msg.group and key[1] < watermark]:
            del self.results[key]
