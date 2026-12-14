# Paxos-Optimized

Optimizing chained Paxos groups by removing redundant consensus rounds.

## The problem

A system has several groups of nodes. Each group runs Paxos and is responsible
for one function. Some functions call other functions, so one request can go
through a chain of groups:

```
Client --calls--> G1 (runs f_1) --f_1 calls--> G2 (runs f_2)
```

In the basic design, each group has its own proposers, acceptors and learners,
and each group runs a full Paxos round for every request it receives. A request
from the client is therefore agreed on twice: once in G1 and once in G2.

This project shows that the second round is not needed, and it builds a system
that skips it.

## The main idea

Consensus is only used to agree on the **order** of inputs. If every request
that G2 receives already has a fixed position in an order that G1 has agreed
on, G2 does not need to agree on anything again.

So in this design:

- **Only the first group (G1) runs Paxos.**
- **Downstream groups (G2, G3, ...) have no proposers and no acceptors.** They
  are deterministic replicas that execute calls in the order G1 decided.

This is safe because of the rules of state machine replication: if all
replicas start in the same state, get the same inputs in the same order, and
run deterministic code, they all reach the same state. G1's log fixes the
order of G2's inputs, so every G2 replica goes through the same states.

## How it works

### Sequence numbers

A timestamp is not enough. If a G2 replica receives call 10, it must know if
call 9 exists before it can execute 10. G1's slot numbers do not work either,
because not every slot calls f_2.

Each G1 replica keeps a counter `next_seq[G2]` as part of its replicated state.
All G1 replicas execute the same log, so they all give the same number `k` to
the same call. The numbers have no gaps.

### Request flow

1. The client sends a request to G1. G1 runs Multi-Paxos as usual.
2. Each G1 replica executes slot `s`. When f_1 calls f_2, the replica:
   - takes `k = next_seq[G2]++`,
   - stores `outbox[k] = args` in its state,
   - sends `CALL(k, args)` to G2 and waits for the result.
3. Each G2 replica executes calls strictly in order of `k`.
   - Calls that arrive early are buffered.
   - If call `k` is still missing after a timeout, the replica fetches
     `outbox[k]` from any G1 replica. No agreement is needed for this, because
     G1's log is the source of truth.
4. G2 removes duplicate calls by `k` and keeps a result cache `result[k]`.
   Repeated calls are answered from the cache and are never executed again.
   This gives exactly-once RPC semantics.
5. A G1 replica accepts the first `RESULT(k, v)` it gets from any G2 replica.
   The result does not need to go through Paxos, because `v` depends only on
   G1's log, so every G1 replica gets the same `v`.

### Who sends the calls

- **Simple option:** every G1 replica sends `CALL`. G2 removes the duplicates.
- **Cheaper option:** only G1's leader sends `CALL`, and G2 sends each `RESULT`
  to all G1 replicas. If the leader crashes, the gap filling in step 3 recovers
  the missing calls.

### Cleanup

- G1 deletes `outbox[k]` only after G2 has saved a durable snapshot that
  includes `k`.
- G2 deletes `result[k]` once every G1 replica reports that it has executed
  past `k`.

## What we save

One-way message delays per request, with stable leaders and Phase 1 already
done:

| Step                 | Baseline | Without consensus in G2 |
| -------------------- | -------: | ----------------------: |
| Client → G1 leader   |        1 |                       1 |
| G1 Phase 2a + 2b     |        2 |                       2 |
| G1 → G2              |        1 |                       1 |
| G2 Phase 2a + 2b     |        2 |                       0 |
| G2 → G1              |        1 |                       1 |
| G1 → client          |        1 |                       1 |
| **Total**            |    **8** |                   **6** |

Other savings:

- No quorum messages and no acceptor disk writes in G2.
- G2 needs only **f + 1** replicas instead of 2f + 1, because G1 provides the
  order and the durability (the same argument as Vertical Paxos).
- G2 never takes part in G1's leader election.

Two more optimizations work under some conditions:

- **Tail call:** if f_1 returns f_2's result unchanged, G2 replies directly to
  the client. Total: 5 delays.
- **G2 as a learner of G1:** if f_2's arguments depend only on the client
  request (not on G1's state), G1's acceptors also send their Phase 2b messages
  to G2. G2 executes as soon as it sees a quorum, in parallel with G1. Combined
  with the tail call, the total is 4 delays, the same as a single Paxos group.

## When a group can skip consensus

A group can run without its own consensus **if and only if** every request it
receives already has a position in an agreed order that all of its replicas
compute in the same way.

- **One replicated upstream group:** the condition holds.
- **Chains (G1 → G2 → G3):** the condition holds all the way down. G2 numbers
  its calls to G3 in the same deterministic way, so only the first group runs
  consensus.
- **DAGs with a single root (the diamond: F → G, H → J):** J has two callers,
  so their calls must be interleaved the same way on every J replica. Every
  call blocks, so all calls below one root happen one after another, and a
  vector clock orders them: J records each call it runs (`"G>J": k`), the
  clock goes back to G with the `Result` and on to H with F's next `Call`, so
  each `Call` into J lists the calls into J that happened before it, and J
  runs a call only after all of them. A missing call is fetched as usual. J
  runs the calls in the order they were made, whatever order the jobs call G
  and H in, and however many times. Only groups with several callers add
  clock entries.
- **Several upstream groups with different roots (`id_gen_balanced`):** their
  calls happen at the same time, so no clock orders them, and the replicas
  of the group run them in the order they arrive and disagree. The group needs
  its own consensus, or a deterministic merge such as one call from each
  upstream in turn, where an idle upstream must send "skip" markers (as in
  Mencius) and the group moves at the speed of the slowest upstream.
- **Clients calling G2 directly:** these requests have no agreed position, so
  G2 needs consensus for them. G1's calls can keep the fast path if G2's own
  Paxos log is treated as one more upstream in the merge.

## Limitations and pitfalls

- **Determinism is required.** No wall-clock time, no unseeded randomness
  (seed it from the slot or from `k`), no dependence on thread scheduling, and
  no dependence on hash-map iteration order. One non-deterministic step makes
  the G2 replicas drift apart without any error.
- **Blocking.** G1 executes its log in order and waits for each f_2 call, so
  G1's throughput is limited by the round trip to G2. Pipelining needs a
  deterministic rule, for example: the results of calls made at slot `s` are
  applied before slot `s + W` executes, which allows `W` calls in flight.
- **No cycles.** If G2 calls back into G1 while G1 is waiting for G2, the
  system deadlocks. The call graph must be acyclic.
- **G2 depends on G1.** G2 can only be rebuilt while G1 still has the outbox or
  G2 has a durable snapshot. If G2 must survive on its own, it should keep its
  own consensus.

## Test scenarios

- G1's leader crashes in the middle of a call.
- A G2 replica crashes and catches up.
- `CALL` messages are dropped, duplicated or reordered.
- A restarted G1 replica re-sends old calls (they must be answered from the
  result cache).

## Related work

- **Calvin** (Thomson et al., SIGMOD 2012): order inputs once, then execute
  deterministically with no further agreement.
- **NOPaxos** (Li et al., OSDI 2016): a sequencer assigns gap-free sequence
  numbers, so replicas skip consensus in the normal case.
- **CORFU / Tango** (Balakrishnan et al.): services built as deterministic
  views over a shared log.
- **Compartmentalized Paxos** (Whittaker et al., VLDB 2021): separating the
  ordering, acceptance and execution roles.
- **Vertical Paxos** (Lamport, Malkhi & Zhou, PODC 2009): f + 1 replicas when
  an external service handles ordering and configuration.
- **Mencius** (Mao, Junqueira & Marzullo, OSDI 2008): skip messages for idle
  proposers.
- **RIFL** (Lee et al., SOSP 2015): exactly-once RPC, used here for duplicate
  removal and the result cache.

## Acknowledgments

This project builds on the Python implementation of the Paxos algorithm from
[cocagne/paxos](https://github.com/cocagne/paxos), in particular
[`paxos/functional.py`](https://github.com/cocagne/paxos/blob/master/paxos/functional.py),
by Tom Cocagne. Many thanks to the author for making this work available.
