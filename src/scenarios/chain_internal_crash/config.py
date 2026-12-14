"""
Chain with internal replica crash & restart: client -> F -> G -> H -> J.

Kills G1 mid-run and restarts it later to verify that an internal replica
catches up from upstream outboxes and reaches identical state with G2.
"""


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
    return state["total"]


GROUPS = {
    "F": {"role": "exposed", "nodes": ["F1", "F2", "F3"], "job": f},
    "G": {"role": "internal", "nodes": ["G1", "G2"], "job": g},
    "H": {"role": "internal", "nodes": ["H1", "H2"], "job": h},
    "J": {"role": "internal", "nodes": ["J1", "J2"], "job": j},
}

TOPOLOGY = {"F": ["G"], "G": ["H"], "H": ["J"]}

WORKLOAD = {
    "clients": 1,
    "requests": 100,
    "start": 0.5,
    "settle": 30.0,  # Simulated time for sequential gap fetching after replies.
    "limit": 60.0,
}

TIMING = {
    "retain_results": True,  # Keep downstream replies throughout this restart test.
    "heartbeat": 0.05,
    "election_timeout": 0.3,
    "fetch_timeout": 0.2,
    "client_timeout": 1.0,
}

NETWORK = {
    "seed": 0,
    "latency": 0.001,
    "jitter": 0.0005,
    "tick": 0.005,
    "faults": [],
}

EVENTS = [
    {"at": 0.8, "kill": "G1"},
    {"at": 1.5, "restart": "G1"},
]
