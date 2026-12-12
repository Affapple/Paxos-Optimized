"""Exposed group node (G1), owned by Person 1.

Runs protocol.Paxos, executes the decided log, numbers outgoing calls with
next_seq[callee], keeps outbox[k], and answers Request / Fetch / Stable.
"""
