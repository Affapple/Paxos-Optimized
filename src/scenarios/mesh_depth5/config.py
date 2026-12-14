"""
Layered mesh of depth 5: the diamond, stretched to 5 levels and fully
connected between levels. Every group calls every group in the level below.

    level 1:  A                (exposed, runs Paxos)
    level 2:  B1 B2
    level 3:  C1 C2            each called by B1 and B2
    level 4:  D1 D2            each called by C1 and C2
    level 5:  E                called by D1 and D2

Calls only go down. Every group from level 3 on has two callers, so in
optimized mode its replicas must interleave those callers' calls the same
way; the vector clocks carried on Calls and Results fix that order. Each such
group records the order it ran its calls in (state["order"]), so a mismatch
between replicas shows up in "replicas agree".

A request runs A once, each B once, each C 2 times, each D 4 times and E 8
times.
"""

WIDTHS = [1, 2, 2, 2, 1]  # groups per level, top to bottom

# ---- jobs: what each group does with one request ---------------------------- #
# job(state, args): `state` is the replica's dict, the same on every replica.
# To call a downstream group:  result = yield ("G", args)
# Return the job's result. A job with no yield calls nobody.
# Must be deterministic: no time, no unseeded random, no set iteration order.


def make_job(name, children):
    """Record who called, call every child in turn, return the sum."""

    def job(state, args):
        caller, x = args
        state["calls"] = state.get("calls", 0) + 1
        state["order"] = state.get("order", "") + caller + ";"  # order the calls ran in
        total = x
        for i, child in enumerate(children):
            total += yield (child, [name, x + i + 1])
        state["sum"] = state.get("sum", 0) + total
        return total

    return job


def entry(job):
    """The exposed group gets a bare request value from the client."""

    def start(state, x):
        return (yield from job(state, ["client", x]))

    return start


# ---- cluster ----------------------------------------------------------------- #


def level_names(level, width):
    letter = chr(ord("A") + level)
    return [letter] if width == 1 else [f"{letter}{i}" for i in range(1, width + 1)]


def build_mesh(widths):
    levels = [level_names(d, w) for d, w in enumerate(widths)]
    groups, topology = {}, {}
    for d, names in enumerate(levels):
        children = levels[d + 1] if d + 1 < len(levels) else []
        for g in names:
            exposed = d == 0
            job = make_job(g, children)
            groups[g] = {
                "role": "exposed" if exposed else "internal",
                "nodes": [f"{g}_{i}" for i in range(1, (3 if exposed else 2) + 1)],
                "job": entry(job) if exposed else job,
            }
            if children:
                topology[g] = list(children)
    return groups, topology


GROUPS, TOPOLOGY = build_mesh(WIDTHS)  # TOPOLOGY: caller -> groups it may call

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
