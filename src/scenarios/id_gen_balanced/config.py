"""
ID generator (balanced): two databases, one sequence, equal client load.
    client -> A (database) --\
                              >--> ID (next-id provider)
    client -> B (database) --/
"""


def database(state, row):
    new_id = yield ("ID", 1)  # reserve one id
    state.setdefault("rows", {})[str(new_id)] = row
    return new_id


def next_id(state, count):
    first = state.get("next", 1)
    state["next"] = first + count
    return first


GROUPS = {
    "A": {"role": "exposed", "nodes": ["A1", "A2", "A3"], "job": database},
    "B": {"role": "exposed", "nodes": ["B1", "B2", "B3"], "job": database},
    "ID": {"role": "internal", "nodes": ["ID1", "ID2"], "job": next_id},
}

TOPOLOGY = {"A": ["ID"], "B": ["ID"]}


def CHECK(states):
    """Every id handed out once, to one database, with no gaps."""
    ids = [int(i) for db in ("A", "B") for i in states[db].get("rows", {})]
    issued = states["ID"].get("next", 1) - 1
    if len(ids) != len(set(ids)):
        dup = sorted({i for i in ids if ids.count(i) > 1})
        return f"ids given out twice: {dup[:10]}"
    if sorted(ids) != list(range(1, issued + 1)):
        missing = sorted(set(range(1, issued + 1)) - set(ids))
        return f"ID issued {issued} ids, databases hold {len(ids)}; missing {missing[:10]}"
    return None


WORKLOAD = {
    "clients": {"A": 1, "B": 1},
    "requests": 50,
    "start": 0.5,
    "settle": 1.0,
    "limit": 60.0,
}

TIMING = {
    "heartbeat": 0.05,
    "election_timeout": 0.3,
    "fetch_timeout": 0.2,
    "skip_timeout": 0.0,
    "client_timeout": 1.0,
}

NETWORK = {
    "seed": 0,
    "latency": 0.001,
    "jitter": 0.0005,
    "tick": 0.005,
    "faults": [],
}

EVENTS = []
