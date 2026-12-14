"""
Diamond under packet drops, duplicates, and reordering:
client -> F -> (G and H) -> J.

Verifies that J1 and J2 still run G's and H's calls in the same order (the
order the vector clocks give) even when calls are dropped, duplicated, or
arrive out of order.
"""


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
    state["order"] = state.get("order", "") + source
    return state["total"]


GROUPS = {
    "F": {"role": "exposed", "nodes": ["F1", "F2", "F3"], "job": f},
    "G": {"role": "internal", "nodes": ["G1", "G2"], "job": g},
    "H": {"role": "internal", "nodes": ["H1", "H2"], "job": h},
    "J": {"role": "internal", "nodes": ["J1", "J2"], "job": j},
}

TOPOLOGY = {"F": ["G", "H"], "G": ["J"], "H": ["J"]}

WORKLOAD = {
    "clients": 1,
    "requests": 100,
    "start": 0.5,
    "settle": 1.0,
    "limit": 6000.0,
}

TIMING = {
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
    "faults": [
        {"drop": 0.2, "dup": 0.1, "jitter": 0.02},
    ],
}

EVENTS = []
