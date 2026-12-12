"""
Internal group node (G, H, J): a group that only other groups call, never a
client. This is the group the project optimizes. config.json "mode" selects:

baseline
    The group runs its own Paxos, like F: every Call it receives is proposed
    and ordered again before it executes (g, h or j from app.py). This is the
    redundant second consensus round the project removes.

optimized
    No Paxos. The caller's log already fixed the order, so the node executes
    Call(k) messages strictly in order of k. Calls that arrive early are
    buffered; if call k is still missing after fetch_timeout, the node sends
    Fetch(k) to a replica of the calling group. Results are cached in
    result[k], so a repeated call is answered from the cache and never executed
    twice. Cache entries are dropped once every caller replica has sent
    Executed past k.

In both modes each result goes back as Result(k). In the diamond topology J has
two callers (G and H); in optimized mode it merges their calls with a
deterministic rule (for example one call from each caller in turn), so every J
replica executes them in the same order.
"""

from exposed_node import Learner, Paxos  # same Paxos as F: baseline mode and learner-of-F
