"""
Chain of depth 5: client -> F -> G -> H -> J -> K.

Like `chain`, one group deeper. Each request goes down all five groups and
the result comes back up. In optimized mode only F runs Paxos; G, H, J and K
execute in the order F decided.
"""

# ---- jobs: what each group does with one request ---------------------------- #
# job(state, args): `state` is the replica's dict, the same on every replica.
# To call a downstream group:  result = yield ("G", args)
# Return the job's result. A job with no yield calls nobody.
# Must be deterministic: no time, no unseeded random, no set iteration order.


def f(state, x):
    state["requests"] = state.get("requests", 0) + 1
    result = yield ("G", x)
    state["last"] = result
    return result


def g(state, x):
    state["sum"] = state.get("sum", 0) + x
    return (yield ("H", state["sum"]))


def h(state, x):
    state["calls"] = state.get("calls", 0) + 1
    return (yield ("J", x * 2))


def j(state, x):
    state["total"] = state.get("total", 0) + x
    return (yield ("K", state["total"]))


def k(state, x):
    state["max"] = max(state.get("max", 0), x)
    state["count"] = state.get("count", 0) + 1
    return state["max"]


# ---- cluster ----------------------------------------------------------------- #

GROUPS = {
    "F": {"role": "exposed", "nodes": ["F1", "F2", "F3"], "job": f},
    "G": {"role": "internal", "nodes": ["G1", "G2"], "job": g},
    "H": {"role": "internal", "nodes": ["H1", "H2"], "job": h},
    "J": {"role": "internal", "nodes": ["J1", "J2"], "job": j},
    "K": {"role": "internal", "nodes": ["K1", "K2"], "job": k},
}

TOPOLOGY = {"F": ["G"], "G": ["H"], "H": ["J"], "J": ["K"]}  # caller -> groups it may call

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
