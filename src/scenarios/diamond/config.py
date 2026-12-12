"""
Diamond: client -> F -> (G and H) -> J.

F calls G and then H for every request, and both of them call J. J has two
callers, so in optimized mode it must merge their calls with a deterministic
rule (for example one from G, then one from H) so every J replica executes
them in the same order.
"""

# ---- jobs: what each group does with one request ---------------------------- #
# job(state, args): `state` is the replica's dict, the same on every replica.
# To call a downstream group:  result = yield ("G", args)
# Return the job's result. A job with no yield calls nobody.
# Must be deterministic: no time, no unseeded random, no set iteration order.


def f(state, x):
    left = yield ("G", x)
    right = yield ("H", x)
    state["requests"] = state.get("requests", 0) + 1
    return [left, right]


def g(state, x):
    state["seen"] = state.get("seen", 0) + 1
    return (yield ("J", ["G", x]))


def h(state, x):
    state["seen"] = state.get("seen", 0) + 1
    return (yield ("J", ["H", x * 10]))


def j(state, args):
    source, x = args
    state["total"] = state.get("total", 0) + x
    state["order"] = state.get("order", "") + source  # shows the merge order
    return state["total"]


# ---- cluster ----------------------------------------------------------------- #

GROUPS = {
    "F": {"role": "exposed", "nodes": ["F1", "F2", "F3"], "job": f},
    "G": {"role": "internal", "nodes": ["G1", "G2"], "job": g},
    "H": {"role": "internal", "nodes": ["H1", "H2"], "job": h},
    "J": {"role": "internal", "nodes": ["J1", "J2"], "job": j},
}

TOPOLOGY = {"F": ["G", "H"], "G": ["J"], "H": ["J"]}  # caller -> groups it may call

MODE = "optimized"  # or "baseline"; bench.py --mode overrides it

# ---- run settings (bench passes each section to the part that uses it) ------- #

WORKLOAD = {  # bench: the clients
    "clients": 1,  # each client has one request in flight at a time
    "requests": 100,  # per client
    "start": 0.5,  # simulated seconds before clients start (leader election)
    "settle": 1.0,  # time after the last reply for replicas to catch up
    "limit": 60.0,  # give up after this much simulated time
}

TIMING = {  # nodes
    "heartbeat": 0.05,
    "election_timeout": 0.3,
    "fetch_timeout": 0.2,
    "client_timeout": 1.0,
}

NETWORK = {  # network.Network
    "seed": 0,
    "latency": 0.001,  # one-way delay per message (seconds)
    "jitter": 0.0005,
    "tick": 0.005,  # how often every node's on_tick runs
    "faults": [],  # e.g. {"drop": 0.2}, {"drop": 1.0, "types": ["Call"], "dst": "G"}
}

EVENTS = []  # e.g. {"at": 1.0, "kill": "F.leader"}, {"at": 2.0, "restart": "G1"}
