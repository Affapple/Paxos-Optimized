"""
Internal group node (G, H, J): a group that only other groups call, never a
client. This is the group the project optimizes.
"""

from __future__ import annotations

from typing import Any

from exposed_node import NOOP, Paxos
from network import Network, Process
from protocol import (
    PAXOS_MESSAGES,
    Call,
    Executed,
    Fetch,
    Msg,
    Result,
    Stable,
)


class InternalNode(Process):
    """Internal group replica (G, H, J).

    - baseline mode: orders incoming Call(k) messages through its own Multi-Paxos.
    - optimized mode: skips Paxos; executes Call(k) strictly in sequence order,
      buffers early arrivals, fetches gaps from upstream outboxes, caches results
      for exactly-once replies, and merges multiple callers deterministically.
    """

    def __init__(self, uid: str, net: Network, cfg: dict):
        super().__init__(uid, net)
        self.cfg = cfg
        self.group: str = cfg["group"]
        self.mode: str = cfg["mode"]
        self.callers: dict[str, list[str]] = cfg["callers"]
        self.callees: dict[str, list[str]] = cfg["callees"]
        self.job = cfg["job"]
        timing = cfg.get("timing", {})
        self.fetch_timeout: float = timing.get("fetch_timeout", 0.05)

        # Application state (compared across live replicas by bench.py)
        self.state: dict[str, Any] = {}

        # Baseline Paxos (only used when mode == "baseline")
        self.px: Paxos | None = None
        if self.mode == "baseline":
            self.px = Paxos(
                me=uid,
                peers=cfg["members"],
                heartbeat=timing.get("heartbeat", 0.05),
                timeout=timing.get("election_timeout", 0.3),
                clock=self.now,
            )
            if "promised" in self.disk:
                self.px.promised = self.disk["promised"]
            if "accepted" in self.disk:
                self.px.accepted = dict(self.disk["accepted"])

        # Upstream tracking (receiving Call(k) from callers)
        self.caller_order: list[str] = sorted(self.callers)
        self.turn_idx: int = 0  # round-robin pointer for Diamond merge
        self.next_k: dict[str, int] = {g: 1 for g in self.caller_order}
        self.buffer: dict[tuple[str, int], Any] = {}  # (caller, k) -> args
        self.results: dict[tuple[str, int], Any] = {}  # (caller, k) -> result cache
        self.done_keys: set[tuple[str, int]] = set()  # never GC'd: prevents duplicate execution
        self.proposed_keys: set[tuple[str, int]] = set()  # prevents duplicate proposals in baseline
        self.executed_by: dict[str, dict[str, int]] = {
            g: {u: 0 for u in uids} for g, uids in self.callers.items()
        }
        self.gap_since: dict[str, float] = {}  # caller -> timestamp gap was noticed
        self.fetch_rr: dict[str, int] = {g: 0 for g in self.caller_order}

        # Downstream tracking (calling callees, e.g., G/H -> J in Diamond)
        self.next_seq: dict[str, int] = {g: 0 for g in self.callees}
        self.outbox: dict[tuple[str, int], Any] = {}  # (callee, k) -> args
        self.queue: list[tuple[str, int, Any]] = []  # baseline committed calls
        self.current: tuple[str, int, Any] | None = None
        self.pending_calls: dict[str, int] = {}
        self.got_results: dict[str, Any] = {}

    @property
    def is_leader(self) -> bool:
        return bool(self.px and self.px.is_leader)

    def _persist(self) -> None:
        if self.px is not None:
            self.disk["promised"] = self.px.promised
            self.disk["accepted"] = dict(self.px.accepted)

    # ---- network.Process callbacks ----------------------------------------- #

    def on_tick(self) -> None:
        if self.px is not None:
            self.send_all(self.px.tick())
            self._persist()
            self._drain_committed()
        else:
            self._check_gaps()

    def on_message(self, msg: Msg) -> None:
        if isinstance(msg, PAXOS_MESSAGES) and self.px is not None:
            self.send_all(self.px.receive(msg))
            self._persist()
            self._drain_committed()

        elif isinstance(msg, Call):
            self._on_call(msg)

        elif isinstance(msg, Result):
            self._on_result(msg)

        elif isinstance(msg, Fetch):
            entry = self.outbox.get((msg.group, msg.k))
            if entry is not None:
                self.send(msg.src, Call(self.uid, self.group, msg.k, entry))

        elif isinstance(msg, Executed):
            self._on_executed(msg)

        elif isinstance(msg, Stable):
            for (g, k) in list(self.outbox):
                if g == msg.group and k < msg.k:
                    del self.outbox[(g, k)]

    # ---- receiving upstream calls ------------------------------------------ #

    def _on_call(self, msg: Call) -> None:
        key = (msg.group, msg.k)

        # Already executed: reply immediately from result cache (exactly-once)
        if key in self.results:
            self.send(msg.src, Result(self.uid, self.group, msg.k, self.results[key]))
            return

        if self.mode == "baseline":
            if key in self.done_keys or key in self.proposed_keys:
                return
            self.proposed_keys.add(key)
            assert self.px is not None
            self.send_all(self.px.propose({"caller": msg.group, "k": msg.k, "args": msg.args}))
            self._persist()
            self._drain_committed()
            return

        # Optimized mode: ignore already-GC'd old calls, buffer new ones
        if msg.k < self.next_k[msg.group]:
            return
        if key not in self.buffer:
            self.buffer[key] = msg.args
            if msg.k > self.next_k[msg.group] and msg.group not in self.gap_since:
                self.gap_since[msg.group] = self.now()
        self._step_optimized()

    def _check_gaps(self) -> None:
        """Pull missing Call(k) from an upstream replica's outbox on timeout."""
        now = self.now()
        for caller in self.caller_order:
            expected = self.next_k[caller]
            has_higher = any(g == caller and k > expected for (g, k) in self.buffer)
            # In Diamond (multiple callers), also fetch if it's this caller's turn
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

    # ---- execution (baseline & optimized) ---------------------------------- #

    def _drain_committed(self) -> None:
        assert self.px is not None
        for _slot, value in self.px.committed():
            if value is NOOP:
                continue
            self.queue.append((value["caller"], value["k"], value["args"]))
        self._step_baseline()

    def _step_baseline(self) -> None:
        while self.current is None and self.queue:
            caller, k, args = self.queue.pop(0)
            if (caller, k) in self.done_keys:
                continue
            self.done_keys.add((caller, k))
            self._start_execution(caller, k, args)

    def _step_optimized(self) -> None:
        """Execute buffered calls strictly in order; round-robin across callers in Diamond."""
        while self.current is None and self.caller_order:
            caller = self.caller_order[self.turn_idx]
            k = self.next_k[caller]
            if (caller, k) not in self.buffer:
                break
            args = self.buffer.pop((caller, k))
            self.next_k[caller] += 1
            self.gap_since.pop(caller, None)
            self.turn_idx = (self.turn_idx + 1) % len(self.caller_order)
            self._start_execution(caller, k, args)

    def _start_execution(self, caller: str, k: int, args: Any) -> None:
        out = self._run_part1(args)

        # Leaf group (e.g., G in chain, J in diamond): finish immediately
        if not self.callees:
            self._finish_call(caller, k, out)
            return

        # Middle group (e.g., G or H in diamond): call downstream group(s)
        self.current = (caller, k, args)
        self.pending_calls = {}
        self.got_results = {}
        for callee, nodes in self.callees.items():
            self.next_seq[callee] += 1
            seq = self.next_seq[callee]
            self.outbox[(callee, seq)] = out
            self.pending_calls[callee] = seq
            for dst in nodes:
                self.send(dst, Call(self.uid, self.group, seq, out))

    def _on_result(self, msg: Result) -> None:
        if self.current is None:
            return
        expected_k = self.pending_calls.get(msg.group)
        if expected_k != msg.k or msg.group in self.got_results:
            return

        self.got_results[msg.group] = msg.value
        for dst in self.callees.get(msg.group, []):
            self.send(dst, Executed(self.uid, self.group, msg.k + 1))

        if len(self.got_results) == len(self.pending_calls):
            caller, k, _args = self.current
            self.current = None
            final = self._run_part2(self.got_results)
            self._finish_call(caller, k, final)
            if self.mode == "baseline":
                self._step_baseline()
            else:
                self._step_optimized()

    def _finish_call(self, caller: str, k: int, value: Any) -> None:
        self.results[(caller, k)] = value
        # Broadcast Result to all replicas of the calling group so every replica advances
        for dst in self.callers.get(caller, []):
            self.send(dst, Result(self.uid, self.group, k, value))

    def _on_executed(self, msg: Executed) -> None:
        if msg.group not in self.executed_by or msg.src not in self.executed_by[msg.group]:
            return
        if msg.k > self.executed_by[msg.group][msg.src]:
            self.executed_by[msg.group][msg.src] = msg.k
        watermark = min(self.executed_by[msg.group].values())
        for (g, k) in list(self.results):
            if g == msg.group and k < watermark:
                del self.results[(g, k)]

    # ---- job adapters (adjust to match scenarios/*/config.py) -------------- #

    def _run_part1(self, args: Any) -> Any:
        if isinstance(self.job, dict) and "f1" in self.job:
            return self.job["f1"](self.state, args)
        return self.job(self.state, args)

    def _run_part2(self, results: dict[str, Any]) -> Any:
        if isinstance(self.job, dict) and "f2" in self.job:
            return self.job["f2"](self.state, results)
        self.state["last"] = results
        return results
