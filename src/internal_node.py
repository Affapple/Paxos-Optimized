"""Internal group node (G2, G3, ...), owned by Person 2.

No Paxos. Executes Call(k) strictly in order of k, buffers early calls,
sends Fetch(k) on gaps, keeps result[k] for duplicates, and sends Result.
"""
