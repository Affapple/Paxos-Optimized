"""
Internal group node (G, H, J): a group that only other groups call, never a
client. This is the group the project optimizes. cfg["mode"] selects:

baseline
    The group runs its own Paxos, like F: every Call it receives is proposed
    and ordered again before it executes. This is the redundant second
    consensus round the project removes.

optimized
    No Paxos. The caller's log already fixed the order, so the node executes
    Call(k) messages strictly in order of k. Calls that arrive early are
    buffered; if call k is still missing after fetch_timeout, the node sends
    Fetch(k) to a replica of the calling group. With several callers (J in the
    diamond) it takes one call from each caller in turn, so every replica
    merges them in the same order.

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
        self.results: dict[tuple[str, int], Any] = {}  # (caller, k) -> result
        self.buffer: dict[tuple[str, int], Any] = {}  # (caller, k) -> args, not run yet

        # baseline: calls in the order Paxos decided them
        self.log: deque[tuple[str, int]] = deque()
        self.proposed: dict[tuple[str, int], float] = {}  # (caller, k) -> when I proposed it

        # optimized: round-robin merge of several callers, and gap filling
        self.turn_idx: int = 0
        self.gap_since: dict[str, float] = {}  # caller -> when the gap was noticed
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
            self.send(msg.src, Result(self.uid, self.group, msg.k, self.results[key]))
            return
        if msg.k < self.next_k[msg.group]:
            return  # ran, and every caller replica already has the result

        if self.mode == "baseline":
            # Every caller replica sends the same Call: propose it once, again
            # only if it is still not decided after call_retry (lost proposal).
            if self.now() - self.proposed.get(key, float("-inf")) >= self.call_retry:
                self.proposed[key] = self.now()
                self._paxos(self.px.propose({"caller": msg.group, "k": msg.k, "args": msg.args}))
            return

        if key not in self.buffer:
            self.buffer[key] = msg.args
            if msg.k > self.next_k[msg.group] and msg.group not in self.gap_since:
                self.gap_since[msg.group] = self.now()
        self._run()

    def _decided(self, value: dict) -> None:  # baseline only
        key = (value["caller"], value["k"])
        if value["k"] >= self.next_k[value["caller"]]:
            self.buffer.setdefault(key, value["args"])
            self.log.append(key)

    def _check_gaps(self) -> None:
        """Pull a missing Call(k) from an upstream replica's outbox on timeout."""
        now = self.now()
        for caller in self.caller_order:
            expected = self.next_k[caller]
            has_higher = any(g == caller and k > expected for (g, k) in self.buffer)
            # With several callers, also fetch when it is this caller's turn
            # and another caller already has work buffered.
            waiting_on_turn = (
                len(self.caller_order) > 1
                and self.caller_order[self.turn_idx] == caller
                and bool(self.buffer)
            )
            if not (has_higher or waiting_on_turn):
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
        return key, self.buffer.pop(key)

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
        """Calls in order of k; with several callers, one from each in turn."""
        caller = self.caller_order[self.turn_idx]
        if (caller, self.next_k[caller]) not in self.buffer:
            return None
        self.turn_idx = (self.turn_idx + 1) % len(self.caller_order)
        return caller, self.next_k[caller]

    def _job_done(self, key: tuple[str, int], value: Any) -> None:
        caller, k = key
        self.results[key] = value
        # To every replica of the caller, so each of them can go on
        for dst in self.callers[caller]:
            self.send(dst, Result(self.uid, self.group, k, value))

    # ---- cache cleanup ------------------------------------------------------- #

    def _on_executed(self, msg: Executed) -> None:
        seen = self.executed_by.get(msg.group)
        if seen is None or msg.src not in seen:
            return
        seen[msg.src] = max(seen[msg.src], msg.k)
        watermark = min(seen.values())
        for key in [key for key in self.results if key[0] == msg.group and key[1] < watermark]:
            del self.results[key]
