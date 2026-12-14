#!/bin/python3
"""
Tests and benchmarks: runs every scenario in baseline and in optimized mode and
prints the two side by side, with the change optimized brings.

    python bench.py                          # every scenario under scenarios/
    python bench.py chain                    # only scenarios/chain/config.py
    python bench.py chain diamond --seed 3
    python bench.py path/to/config.py
    python bench.py chain --mode optimized   # one mode only (debugging)

Each part gets only its section of the scenario file:
    NETWORK          -> network.Network
    GROUPS, TOPOLOGY,
    TIMING           -> one config dict per node (see node_config), plus the mode
                        bench is running
    WORKLOAD         -> the clients
    EVENTS           -> scheduled kill / restart / fault changes

Node classes must follow this contract:
    ExposedNode(uid, net, cfg) / InternalNode(uid, net, cfg)   network.Process subclasses
    .state         the group's application state (compared across replicas)
    .history       optional; the inputs in the order the replica ran them
                   (replicas of a group must agree, one may only be behind)
    .is_leader     optional; used by events that target "<group>.leader"
    answer Request(src, rid, op) with Reply(src=self.uid, rid, result) to the client

After the run, bench checks that all live replicas of every group have the same
state, and reports latency, throughput and message counts.
"""

from __future__ import annotations

import argparse
import importlib.util
import statistics
from pathlib import Path
from types import ModuleType
from util import describe_architecture

from network import Network, Process
from protocol import PAXOS_MESSAGES, Reply, Request

SCENARIOS = Path(__file__).with_name("scenarios")
MODES = ["baseline", "optimized"]
PAXOS_TYPES = {cls.__name__ for cls in PAXOS_MESSAGES}


# --------------------------------------------------------------------------- #
# Scenario loading
# --------------------------------------------------------------------------- #


def load_scenario(name: str) -> ModuleType:
    """Load scenarios/<name>/config.py, or a config.py given by path."""
    path = Path(name) if name.endswith(".py") else SCENARIOS / name / "config.py"
    spec = importlib.util.spec_from_file_location(f"scenario_{path.parent.name}", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def all_scenarios() -> list[str]:
    return sorted(p.parent.name for p in SCENARIOS.glob("*/config.py"))


def node_config(sc: ModuleType, group: str, uid: str, mode: str) -> dict:
    """Everything one node needs to know, taken from the scenario."""
    members = {g: sorted(spec["nodes"]) for g, spec in sc.GROUPS.items()}
    callers = sorted(g for g, down in sc.TOPOLOGY.items() if group in down)
    return {
        "uid": uid,
        "group": group,
        "mode": mode,
        "members": members[group],  # my group, me included
        "job": sc.GROUPS[group]["job"],
        "callees": {g: members[g] for g in sc.TOPOLOGY.get(group, [])},
        "callers": {g: members[g] for g in callers},
        "timing": sc.TIMING,
    }


def node_classes() -> dict:
    from exposed_node import ExposedNode
    from internal_node import InternalNode

    return {"exposed": ExposedNode, "internal": InternalNode}


# --------------------------------------------------------------------------- #
# Clients
# --------------------------------------------------------------------------- #


class Client(Process):
    """Closed loop: one request in flight. On timeout, retries at the next entry node."""

    def __init__(
        self, uid: str, net: Network, targets: list[str], requests: int, timeout: float
    ):
        super().__init__(uid, net)
        self.targets, self.requests, self.timeout = targets, requests, timeout
        self.target = 0
        self.rid = 0
        self.first_sent = self.last_sent = 0.0
        self.latencies: list[float] = []
        self.results: dict[int, object] = {}
        self.done = False

    def on_start(self):
        self._next()

    def _next(self):
        if self.rid >= self.requests:
            self.done = True
            return
        self.rid += 1
        self.first_sent = self.now()
        self._send()

    def _send(self):
        self.last_sent = self.now()
        self.send(self.targets[self.target], Request(self.uid, self.rid, self.rid))

    def on_message(self, msg):
        if isinstance(msg, Reply) and msg.rid == self.rid and not self.done:
            self.latencies.append(self.now() - self.first_sent)
            self.results[msg.rid] = msg.result
            self._next()

    def on_tick(self):
        if not self.done and self.now() - self.last_sent >= self.timeout:
            self.target = (self.target + 1) % len(self.targets)
            self._send()


# --------------------------------------------------------------------------- #
# Run
# --------------------------------------------------------------------------- #


def run(
    sc: ModuleType, mode: str, seed: int | None = None, classes: dict | None = None
) -> dict:
    classes = classes or node_classes()
    groups = {g: sorted(spec["nodes"]) for g, spec in sc.GROUPS.items()}
    network_cfg = dict(sc.NETWORK, **({} if seed is None else {"seed": seed}))
    net = Network(network_cfg, groups)

    for group, spec in sc.GROUPS.items():
        cls = classes[spec["role"]]
        for uid in groups[group]:
            cfg = node_config(sc, group, uid, mode)
            net.spawn(uid, lambda uid, net, cls=cls, cfg=cfg: cls(uid, net, cfg))

    entry = next(g for g, spec in sc.GROUPS.items() if spec["role"] == "exposed")
    work = sc.WORKLOAD
    clients: list[Client] = []

    def start_clients():
        # "clients": n sends n clients to the first exposed group;
        # "clients": {"A": 1, "B": 1} gives each exposed group its own clients.
        spec = work["clients"]
        per_group = spec if isinstance(spec, dict) else {entry: spec}
        n = 0
        for group, count in per_group.items():
            for _ in range(count):
                n += 1
                make = lambda uid, net, g=group: Client(
                    uid, net, groups[g], work["requests"], sc.TIMING["client_timeout"]
                )
                clients.append(net.spawn(f"C{n}", make))

    net.at(work["start"], start_clients)
    for event in sc.EVENTS:
        net.at(event["at"], apply_event, net, event)

    finished = net.run(
        until=lambda: bool(clients) and all(c.done for c in clients),
        limit=work["limit"],
    )
    elapsed = net.now - work["start"]
    net.run(work["settle"])
    return report(net, groups, clients, mode, finished, elapsed)


def apply_event(net: Network, event: dict) -> None:
    def resolve(target: str) -> str:
        if target.endswith(".leader"):
            group = target.split(".")[0]
            leaders = [
                u
                for u in net.groups[group]
                if u in net.alive and getattr(net.nodes[u], "is_leader", False)
            ]
            return leaders[0] if leaders else net.groups[group][0]
        return target

    if "kill" in event:
        net.kill(resolve(event["kill"]))
    if "restart" in event:
        net.restart(resolve(event["restart"]))
    if "faults" in event:
        net.faults(**event["faults"])
    if event.get("clear"):
        net.clear()


def report(
    net: Network,
    groups: dict,
    clients: list[Client],
    mode: str,
    finished: bool,
    elapsed: float,
) -> dict:
    latencies = sorted(x for c in clients for x in c.latencies)
    done = max(1, len(latencies))
    paxos = sum(n for t, n in net.stats.by_type.items() if t in PAXOS_TYPES)
    consistent = {}
    for group, uids in groups.items():
        states = [net.nodes[u].state for u in uids if u in net.alive]
        consistent[group] = all(s == states[0] for s in states)
    logs = {}
    for group, uids in groups.items():
        hists = sorted(
            (getattr(net.nodes[u], "history", []) for u in uids if u in net.alive),
            key=len,
        )
        logs[group] = all(
            h == hists[-1][: len(h)] for h in hists
        )  # each a prefix of the longest
    return {
        "mode": mode,
        "finished": finished,
        "requests": len(latencies),
        "mean_ms": 1000 * statistics.fmean(latencies) if latencies else None,
        "p99_ms": 1000 * latencies[int(0.99 * (len(latencies) - 1))]
        if latencies
        else None,
        "throughput": len(latencies) / elapsed
        if elapsed > 0
        else 0.0,  # requests per simulated second
        "messages": net.stats.sent,
        "per_request": net.stats.sent / done,
        "paxos_per_request": paxos / done,  # Prepare, Accept, Accepted, Heartbeat, ...
        "bytes_per_request": net.stats.bytes / done,
        "by_type": dict(net.stats.by_type),
        "consistent": consistent,
        "logs": logs,
    }


# (label, metric, format); a metric of None prints "-"
ROWS = [
    ("finished", lambda r: r["finished"], str),
    ("requests", lambda r: r["requests"], str),
    ("mean latency (ms)", lambda r: r["mean_ms"], "{:.2f}".format),
    ("p99 latency (ms)", lambda r: r["p99_ms"], "{:.2f}".format),
    ("throughput (req/s)", lambda r: r["throughput"], "{:.1f}".format),
    ("messages", lambda r: r["messages"], str),
    ("messages / request", lambda r: r["per_request"], "{:.1f}".format),
    ("paxos msgs / request", lambda r: r["paxos_per_request"], "{:.1f}".format),
    ("bytes / request", lambda r: r["bytes_per_request"], "{:.0f}".format),
]


def change(base, opt) -> str:
    """Optimized relative to baseline, in percent."""
    if (
        isinstance(base, bool)
        or not isinstance(base, (int, float))
        or not isinstance(opt, (int, float))
    ):
        return ""
    if base == 0:
        return "" if opt == 0 else "new"
    return f"{100 * (opt - base) / base:+.1f}%"


def agree(r: dict, key: str = "consistent") -> str:
    bad = [g for g, ok in r[key].items() if not ok]
    return "yes" if not bad else "NO: " + ",".join(bad)


def print_reports(name: str, reports: list[dict], arch: list[str] = ()) -> None:
    compare = [r["mode"] for r in reports] == MODES
    w = 14
    print(f"== {name}")
    for line in arch:
        print(line)
    if arch:
        print()
    print(
        f"{'':22}"
        + "".join(f"{r['mode']:>{w}}" for r in reports)
        + (f"{'change':>{w}}" if compare else "")
    )
    for label, metric, fmt in ROWS:
        values = [metric(r) for r in reports]
        cells = ["-" if v is None else fmt(v) for v in values]
        line = f"{label:22}" + "".join(f"{c:>{w}}" for c in cells)
        if compare:
            line += f"{change(*values):>{w}}"
        print(line)
    print(f"{'replicas agree':22}" + "".join(f"{agree(r):>{w}}" for r in reports))
    print(f"{'logs agree':22}" + "".join(f"{agree(r, 'logs'):>{w}}" for r in reports))
    print()


def print_summary(results: dict[str, list[dict]]) -> None:
    """One line per scenario: what optimized changes against baseline."""
    w = 14
    cols = [
        ("mean latency", "mean_ms"),
        ("p99 latency", "p99_ms"),
        ("throughput", "throughput"),
        ("msgs / req", "per_request"),
        ("paxos / req", "paxos_per_request"),
    ]
    print("== summary: optimized vs. baseline")
    print(
        f"{'scenario':22}"
        + "".join(f"{c:>{w}}" for c, _ in cols)
        + f"{'all agree':>{w}}"
    )
    for name, (base, opt) in results.items():
        ok = all(
            all(r["consistent"].values()) and all(r["logs"].values()) and r["finished"]
            for r in (base, opt)
        )
        print(
            f"{name:22}"
            + "".join(f"{change(base[k], opt[k]) or '-':>{w}}" for _, k in cols)
            + f"{'yes' if ok else 'NO':>{w}}"
        )


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "scenario",
        nargs="*",
        help="names under scenarios/ or paths to config.py files (default: all)",
    )
    parser.add_argument(
        "--mode", choices=[*MODES, "both"], default="both", help="default: both"
    )
    parser.add_argument("--seed", type=int, help="override NETWORK['seed']")
    args = parser.parse_args()

    names = args.scenario or all_scenarios()
    modes = MODES if args.mode == "both" else [args.mode]
    results = {}
    for name in names:
        sc = load_scenario(name)
        results[name] = [run(sc, m, args.seed) for m in modes]
        print_reports(name, results[name], describe_architecture(sc))
    if len(modes) == 2 and len(results) > 1:
        print_summary(results)


if __name__ == "__main__":
    main()
