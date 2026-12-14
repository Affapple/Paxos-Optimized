"""
Binary tree of depth 5: client -> T, and every group calls its two children.

    level 1:  T                                   (exposed, runs Paxos)
    level 2:  T0 T1                               (internal)
    level 3:  T00 T01 T10 T11                     (internal)
    level 4:  T000 ... T111       (8 groups)      (internal)
    level 5:  T0000 ... T1111     (16 leaves)     (internal)

31 groups in all. Each request visits every group once, depth first (a group
calls child 0, waits for its result, then calls child 1). Every internal
group has a single caller, so in optimized mode each subtree just executes in
the order T decided.
"""

DEPTH = 5  # levels, root included

# ---- jobs: what each group does with one request ---------------------------- #
# job(state, args): `state` is the replica's dict, the same on every replica.
# To call a downstream group:  result = yield ("G", args)
# Return the job's result. A job with no yield calls nobody.
# Must be deterministic: no time, no unseeded random, no set iteration order.


def make_inner(children):
    """Non-leaf: count the request, call each child in turn, return the sum."""

    def inner(state, x):
        state["calls"] = state.get("calls", 0) + 1
        total = 0
        for i, child in enumerate(children):
            total += yield (child, x * 2 + i)
        state["sum"] = state.get("sum", 0) + total
        return total

    return inner


def leaf(state, x):
    state["calls"] = state.get("calls", 0) + 1
    state["total"] = state.get("total", 0) + x
    return state["total"]


# ---- cluster ----------------------------------------------------------------- #


def build_tree(depth):
    groups, topology = {}, {}
    level = ["T"]
    for d in range(1, depth + 1):
        next_level = []
        for g in level:
            role = "exposed" if g == "T" else "internal"
            replicas = 3 if role == "exposed" else 2
            nodes = [f"{g}_{i}" for i in range(1, replicas + 1)]
            if d < depth:
                children = [g + "0", g + "1"]
                topology[g] = children
                next_level += children
                job = make_inner(children)
            else:
                job = leaf
            groups[g] = {"role": role, "nodes": nodes, "job": job}
        level = next_level
    return groups, topology


GROUPS, TOPOLOGY = build_tree(DEPTH)  # TOPOLOGY: caller -> groups it may call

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
