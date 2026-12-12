"""
Tests and benchmarks: loads a scenario, starts its processes, runs the clients.

    python bench.py diamond                  # scenarios/diamond/config.py, its MODE
    python bench.py chain --mode both        # baseline vs. optimized side by side
    python bench.py path/to/config.py --seed 3

Each part gets only its section of the scenario file:
    NETWORK          -> network.Network
    GROUPS, TOPOLOGY,
    TIMING, MODE     -> one config dict per node (see node_config)
    WORKLOAD         -> the clients
    EVENTS           -> scheduled kill / restart / fault changes

Node classes must follow this contract:
    ExposedNode(uid, net, cfg) / InternalNode(uid, net, cfg)   network.Process subclasses
    .state         the group's application state (compared across replicas)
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

from network import Network, Process
from protocol import Reply, Request

SCENARIOS = Path(__file__).with_name("scenarios")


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

    def __init__(self, uid: str, net: Network, targets: list[str], requests: int, timeout: float):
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


def run(sc: ModuleType, mode: str, seed: int | None = None, classes: dict | None = None) -> dict:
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
        for i in range(work["clients"]):
            make = lambda uid, net: Client(uid, net, groups[entry], work["requests"], sc.TIMING["client_timeout"])
            clients.append(net.spawn(f"C{i + 1}", make))

    net.at(work["start"], start_clients)
    for event in sc.EVENTS:
        net.at(event["at"], apply_event, net, event)

    finished = net.run(until=lambda: bool(clients) and all(c.done for c in clients), limit=work["limit"])
    elapsed = net.now - work["start"]
    net.run(work["settle"])
    return report(net, groups, clients, mode, finished, elapsed)


def apply_event(net: Network, event: dict) -> None:
    def resolve(target: str) -> str:
        if target.endswith(".leader"):
            group = target.split(".")[0]
            leaders = [u for u in net.groups[group] if u in net.alive and getattr(net.nodes[u], "is_leader", False)]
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


def report(net: Network, groups: dict, clients: list[Client], mode: str, finished: bool, elapsed: float) -> dict:
    latencies = sorted(x for c in clients for x in c.latencies)
    consistent = {}
    for group, uids in groups.items():
        states = [net.nodes[u].state for u in uids if u in net.alive]
        consistent[group] = all(s == states[0] for s in states)
    return {
        "mode": mode,
        "finished": finished,
        "requests": len(latencies),
        "mean_ms": 1000 * statistics.fmean(latencies) if latencies else None,
        "p99_ms": 1000 * latencies[int(0.99 * (len(latencies) - 1))] if latencies else None,
        "throughput": len(latencies) / elapsed if elapsed > 0 else 0.0,  # requests per simulated second
        "messages": net.stats.sent,
        "per_request": net.stats.sent / max(1, len(latencies)),
        "by_type": dict(net.stats.by_type),
        "consistent": consistent,
    }


def print_reports(name: str, reports: list[dict]) -> None:
    rows = [
        ("finished", lambda r: str(r["finished"])),
        ("requests", lambda r: str(r["requests"])),
        ("mean latency (ms)", lambda r: f"{r['mean_ms']:.2f}" if r["mean_ms"] is not None else "-"),
        ("p99 latency (ms)", lambda r: f"{r['p99_ms']:.2f}" if r["p99_ms"] is not None else "-"),
        ("throughput (req/s)", lambda r: f"{r['throughput']:.1f}"),
        ("messages", lambda r: str(r["messages"])),
        ("messages / request", lambda r: f"{r['per_request']:.1f}"),
        ("replicas agree", lambda r: "yes" if all(r["consistent"].values()) else
            "NO: " + ",".join(g for g, ok in r["consistent"].items() if not ok)),
    ]
    print(f"scenario: {name}")
    print(f"{'':22}" + "".join(f"{r['mode']:>14}" for r in reports))
    for label, cell in rows:
        print(f"{label:22}" + "".join(f"{cell(r):>14}" for r in reports))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("scenario", help="name under scenarios/ or path to a config.py")
    parser.add_argument("--mode", choices=["optimized", "baseline", "both"], help="default: the scenario's MODE")
    parser.add_argument("--seed", type=int, help="override NETWORK['seed']")
    args = parser.parse_args()

    sc = load_scenario(args.scenario)
    mode = args.mode or sc.MODE
    modes = ["baseline", "optimized"] if mode == "both" else [mode]
    print_reports(args.scenario, [run(sc, m, args.seed) for m in modes])


if __name__ == "__main__":
    main()
