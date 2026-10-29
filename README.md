# RFSA

`rfsa-daemon` is a small replicated state machine engine written in Rust. It combines three
well-established techniques:

- a **content-addressed causal DAG** of events,
- **anti-entropy replication**: peers exchange frontiers and pull whatever they're missing, and
- **deterministic evaluation** of a single total order on every replica.

Each replica accepts writes locally, without leader election or a synchronous quorum. Replicas
converge on identical state once they've exchanged events. On one desktop machine a replica
sustains about 80–85k writes/s on a single event-loop thread, and a healed partition re-converges
in about 48 ms.

The current state machine is a ledger of account balances with deposit, withdraw and a
conditional `withdraw_if`. The conditional operation is there on purpose: it's the case where
coordination-free replication is hard.

---

## Building blocks, and how they're combined

None of the ingredients is new, and this project doesn't claim otherwise. The table shows what is
borrowed from where.

| Technique | Established in | Role here |
|---|---|---|
| Content addressing (Merkle-style hashes) | Git, IPFS, Merkle DAG stores | An event's id is the SHA-256 of its content, parent ids included. An id names one immutable event and its whole history. |
| Causal DAG, frontiers | Causal broadcast, CRDT causal-history stores | Each event names the replica's current frontier (its tips) as parents |
| Anti-entropy | Dynamo, epidemic and gossip protocols | Replicas advertise frontiers every 50 ms; an unknown tip triggers a pull of the missing events |
| Total order from partial order | Lamport's total order with tie-breaks; DAG-ordering protocols | A fixed sort key turns the causal partial order into one sequence |
| Deterministic state machine | State machine replication | Every replica applies that sequence to the same initial state |
| Stability-based garbage collection | Causal stability (as used in pure op-based CRDTs) | An event every replica is known to hold is folded into a checkpoint and dropped |

What the project contributes is the combination, and a careful implementation of it:

- The Rust engine is a line-by-line port of a Python reference model ([`rfsa_sim/`](rfsa_sim)). It
  reproduces the model's recorded behaviour **byte for byte**: the same event ids, delivery order,
  balances and message log ([`contract_verification.rs`](rfsa-daemon/tests/contract_verification.rs)).
- The engine is a single process that recovers from crashes, with measured throughput and
  recovery numbers.

## The core mechanism

### From partial order to total order

Every event records `(author, seq, height, parents, payload)`:

- `parents` are the ids of the replica's tips when the event was created.
- `height` is one more than the highest parent's height.

The parent links give a **partial order**: *a* precedes *b* if *a* is an ancestor of *b*. Two
events written concurrently on different replicas are unordered.

Every replica sorts events by the same key, **(height, author, id)**. Height respects causality,
because a child is always higher than its parents. Author and the content hash break ties between
concurrent events. The result is a **strict total order** that every replica computes on its own,
with no messages exchanged about the order itself.

### Conditional operations without locks

Take an account holding 100, with two replicas each accepting `withdraw_if 80` before hearing
from the other. Each replica says yes locally: no lock, no vote. When the events meet, both
replicas sort them identically, apply them in that order, and the second `withdraw_if` finds 20
and has no effect. **Every replica rejects the same one.** The invariant that a balance never goes
below zero through `withdraw_if` holds in the converged state without any consensus round.

### What this costs: provisional results, and finality

There is no free lunch here. A conditional operation isn't invariant-confluent: two individually
valid withdrawals can be invalid together. For such operations, no protocol can be both
coordination-free and immediately final (Bailis et al., *Coordination Avoidance in Database
Systems*, VLDB 2015; the CALM theorem). RFSA chooses availability and pushes coordination
**off the write path**:

- **A local acknowledgement means "recorded", not "final".** An event with a lower height can still
  arrive and sort ahead of it, which can change a `withdraw_if` outcome.
- **An event is final once it's stable,** meaning every replica has advertised holding it or a
  descendant. From then on no unseen event can sort before it, so it's folded into the
  checkpoint. The `state` command reports both values: `balances` (provisional, including every
  event seen so far) and `checkpoint` (final).
- Finality therefore needs to hear from **every** replica. This is the asynchronous coordination
  that leader-based systems do synchronously, and it's why an offline replica stalls it (see
  [Limitations](#limitations-v01)).

If a "yes" must never be taken back, use a leader- or quorum-based system.

### Crash recovery

Every delivered event is appended to a write-ahead log (`<data>/events.log`). The log is
flushed and fsynced **before each frontier advert**. A peer folds an event only after every
replica has advertised holding it. So anything a peer may already have folded is guaranteed to be
in a crashed replica's log. Anything not yet advertised hasn't been folded anywhere and comes back
through anti-entropy. A full checkpoint (`state.json`, write-then-rename with fsync) is taken
every 30 s and on clean shutdown, and empties the log. A regression test hard-kills a replica
after its peer has folded the replica's events, and checks that it rejoins.

## Performance

Release build, one replica, clients over the local socket, measured on a single desktop machine
(Windows 11, and Linux under WSL2 on the same hardware). Reproduce with the command in
[Checking it yourself](#checking-it-yourself).

| Concurrent clients | Writes/s (Windows · Linux) | p50 ack latency | p99 ack latency |
|---|---|---|---|
| 1 | 31,227 · 16,988 | 0.025 · 0.047 ms | 0.085 · 0.137 ms |
| 10 | 77,029 · 63,567 | 0.108 · 0.124 ms | 0.226 · 0.460 ms |
| 50 | 86,609 · 79,849 | 0.497 · 0.482 ms | 3.6 · 5.8 ms |

| Partition heal, 3 replicas, 10 rounds | min | median | max |
|---|---|---|---|
| Windows | 47.6 ms | 48.2 ms | 52.0 ms |
| Linux (WSL2) | 45.7 ms | 47.1 ms | 61.1 ms |

How to read these:
- **Throughput is bounded by one thread.** The daemon applies commands on a single event loop.
  Going from 10 to 50 clients adds 12–26% throughput but about 4× median latency, which is
  queueing. The tail at 50 clients is that queue.
- **"Ack" is the local acknowledgement**, sent after the event is applied in memory and
  broadcast, before it's fsynced or final (see above).
- **Heal time is set by the advert interval** (`--hb`, 50 ms by default), not by transfer cost.
  The stopwatch starts before the partition is lifted and stops when all three replicas report
  identical frontiers, delivered counts and balances.
- These are single-machine loopback numbers. Cross-machine latency and loss will move them.

## Limitations (v0.1)

- **Compaction and finality need every peer.** Stability requires each replica to have advertised
  an event, so while any peer is offline nothing new becomes final, and unstable events stay in
  memory. Failure detection or membership changes would be needed to make progress without it.
- **Static membership.** The peer list is fixed at start-up. Changing it means restarting every
  replica with the new list.
- **A short window before persistence.** Writes are acknowledged before the next log flush, which
  is at most one advert interval (≤ 50 ms) later. A write is lost only if its replica crashes
  inside that window **and** no peer received it. Once any peer holds it, the restarted replica
  gets it back.
- **No peer authentication or encryption.** Peers are identified by UDP source address, and
  traffic is plaintext JSON. Run it only on a trusted network.
- **State grows with history.** The set of delivered event ids is never pruned, and each
  checkpoint rewrites the whole state.
- **One state machine.** Only the account ledger is implemented; the operation set is fixed.

## Quick start

Requires [Rust](https://rustup.rs) and Python 3.10+.

```bash
cd rfsa-daemon && cargo build --release        # binary: target/release/rfsa-daemon
```

Start three replicas, one per terminal. Every replica gets the same `--peers` list and its own
position in it as `--id`, and all must start with the same `--accounts`:

```bash
rfsa-daemon --id 0 --peers 127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002 --data node0 --accounts alice=100,bob=100
```
```bash
rfsa-daemon --id 1 --peers 127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002 --data node1 --accounts alice=100,bob=100
```
```bash
rfsa-daemon --id 2 --peers 127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002 --data node2 --accounts alice=100,bob=100
```

Then write on one replica and read from another:

```bash
pip install ./rfsa-client
```

```python
import asyncio
from rfsa_client import Client

# Linux/macOS: <data>/rfsa.sock. Windows: named pipes r"\\.\pipe\rfsa-7000", r"\\.\pipe\rfsa-7001".
NODE0, NODE1 = "node0/rfsa.sock", "node1/rfsa.sock"

async def main():
    async with await Client.connect(NODE0) as node0, await Client.connect(NODE1) as node1:
        await node0.write("deposit", "alice", 25)
        await asyncio.sleep(0.1)                        # let anti-entropy deliver it
        print((await node1.state())["balances"])        # {'alice': 125, 'bob': 100}

asyncio.run(main())
```

`write(op, acct, amt)` takes `deposit`, `withdraw` or `withdraw_if`. The client also has `block`
(which simulates a partition) and `updates()`, a live feed of delivered events. Ctrl-C, SIGTERM or the `shutdown` command saves a
checkpoint and exits. Run `rfsa-daemon` without arguments for every option.

## Repository layout

| Path | Contents |
|---|---|
| [`rfsa-daemon/`](rfsa-daemon) | The Rust engine, its tests and benchmarks |
| [`rfsa-client/`](rfsa-client) | The asyncio Python client (no dependencies) |
| [`rfsa_sim/`](rfsa_sim) | The Python reference model and its frozen behavioural contract (`contract_golden.json`) |

## Checking it yourself

```bash
python -m rfsa_sim.contract                  # reference model still reproduces its golden output
cd rfsa-daemon && cargo test                 # contract port, 3-replica cluster, crash recovery, WAL
cargo test --release --test benchmark_suite -- --ignored --nocapture --test-threads 1   # numbers above
```

CI runs the contract check, `cargo test` and the client test on Linux and Windows for every pull
request.
