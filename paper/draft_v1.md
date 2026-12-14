# RFSA: Partition-Available State Replication via Causal DAGs, Selective CALM, and Sharded Cells

**Draft v1 — Working Preprint (`cs.DC` / `cs.FL`)**

---

## Abstract

Consensus protocols such as Raft give applications strict linearizability, but they pay for it with unavailability whenever a network splits or a leader stalls: any minority partition must stop accepting writes. At the other extreme, conflict-free replicated data types (CRDTs) never block on coordination, yet they restrict developers to algebraically commutative updates and struggle with everyday conditional operations such as bounded withdrawals or compare-and-swap.

We present **RFSA** (*Relativistic Frame Synchronization Architecture*), a leaderless, clock-free replicated state machine built around a content-addressed causal DAG. Every node accepts writes locally—even when completely disconnected—orders delivered events deterministically by `(height, author, hash)`, and folds confirmed history into checkpoints once all live peers' frontiers descend from it. We implement both a Python reference specification and a Rust daemon (`rfsa-daemon`) locked byte-for-byte against a deterministic behavioral contract, and mechanize our core safety invariants in **Lean 4** (`0 sorry`).

Starting from an empirical diagnosis of why a naive global DAG hits two fundamental limits—straggler-induced finality stalls and $O(n^{1.88})$ all-to-all bandwidth growth—we show how **selective CALM execution** and **causal sharding** resolve both without sacrificing exact convergence:
1. Partitioning monotonic-only keys (`--calm --mono-keys`) eliminates stability waits and replay buffers (`0.142 ms` median finality across a `3v2` partition with 10% packet loss on real daemons, vs. `0/50` finalized in baseline), while Lean 4 proofs establish both the general soundness of early monotonic folding and an explicit counterexample where early folding on shared keys diverges.
2. Grouping nodes into small (3–5 node) RFSA cells linked by stability-gated, WAL-backed, idempotent cross-shard credits flattens scaling from $n^{1.71}$ bytes and $n^{2.32}$ memory down to **$O(1)$ per node** (`6.7 KB/s`, an **88× bandwidth reduction** and **285× memory reduction** at 80 simulated nodes) while preserving exact global conservation across cross-shard transfers.

We also report negative results from failed optimizations (Bloom-filter sync deduplication and age-based DAG pruning) and honest limitations of the current prototype, including the need for multi-host hardware soak testing.

---

## 1. Introduction: The Cost of Waiting for Everyone

Distributed state machines usually force a stark choice between **stopping during splits** and **giving up general state**.

In leader-based consensus such as Raft, a write only counts once a majority quorum stores it. On a healthy LAN, that model is clean and fast. Under a network partition, however, any minority side—and *both* sides of an even split—must refuse writes entirely until connectivity returns and elections finish. Conversely, pure CRDTs remain writable on every replica, but only by requiring every update to commute natively—a poor fit for conditional operations like `withdraw_if(alice, 80)` or `compare_and_swap`.

Physical systems offer a different intuition: reality maintains **causal consistency**, not an instantaneous global clock. Howard and Walpole articulated this principle for shared-memory multicore structures as *relativistic causal ordering* (RACES '12), letting concurrent readers proceed without global barriers while deferring reclamation until quiescent grace periods pass. RFSA extends a similar trade-off to **partition-prone distributed clusters**:

> **Accept every write immediately into a local causal DAG, resolve conflicts deterministically after communication resumes, and wait for global observation only when order actually matters.**

That design makes an explicit contract with applications:
* **Writes never block on a leader or quorum** (while membership is active).
* **Conditional operations can tentatively reverse** when partitions heal (measured at **0.9%** in a 20-node even split), and clients can query `status` / `final()` to distinguish tentative local acknowledgments from irreversible outcomes.
* **Safety never relies on synchronized clocks**: unlike lease-based read optimizations, RFSA uses timers only for liveness (heartbeat cadence and optional eviction), never for ordering.

Yet as we scaled RFSA from a 5-node prototype toward larger deployments, two structural bottlenecks emerged from our own measurements:
1. **Straggler finality stalls:** Even a pure `deposit`—whose result never depends on concurrent operations—had to wait on the slowest peer's frontier before becoming final or leaving the unstable replay buffer.
2. **Quadratic all-to-all scaling:** Even after replacing $O(n)$-sized vector clocks with a parent-hash DAG, per-node bandwidth still grew as **$n^{1.88}$** (`1,792 KB/s` at 160 nodes) because every node advertised frontiers to every peer and waited for all $n$ nodes to confirm stability.

This paper traces the full engineering and formal-methods arc of solving both bottlenecks: what worked, what backfired, what had to be proved in Lean 4, and what broke when we injected realistic WAN delays onto real Rust daemon processes.

---

## 2. Core Protocol and Settled References

### 2.1 Causal DAG Replication
RFSA (`rfsa_sim/core/node.py`, ported to Rust in `rfsa-daemon/src/core/node.rs`) runs a pluggable `StateMachine` (`apply`, `check`, `snapshot`, `restore`) replicated across $n$ peers:

1. **Content-Addressed Events:** A write creates an event `(author, seq, height, parents, payload)`, where `parents` are the node's current frontier tips and `height = 1 + max(parents.height)`. Its identifier `id` is the first 16 bytes of the SHA-256 hash of its canonical JSON encoding.
2. **Causal Delivery:** On arrival, an event is delivered immediately if all `parents` are already stored or settled; otherwise it sits in `pending` while missing ancestors are fetched round-robin from peers. Nodes reject events whose `height` is not strictly above their parents (`bad_height`).
3. **Deterministic Total Order:** All delivered unstable events are replayed on top of a folded checkpoint `base` in canonical tuple order:
   $$(\text{height},\ \text{author},\ \text{id})$$
   Because SHA-256 identifiers break all ties identically on every replica, any two nodes holding the same event set compute the exact same state without exchanging ordering votes.
4. **Frontier Anti-Entropy and Stability Folding:** Every `hb` ms (default `50 ms`), each node broadcasts its tip references to peers (`Msg::Frontier`). Unknown tips trigger a targeted `Sync` request for missing DAG subgraphs. An event `e` becomes **stable** (`is_stable`) once every active peer's latest advertised frontier descends from `e`. Stable prefixes fold into `base` in canonical order and leave memory.
5. **Transport Security & Durability:** All UDP and TCP snapshot traffic is sealed with a 32-byte HMAC-SHA256 tag keyed by a shared cluster secret over `(sender_addr, payload)`. Before advertising any event or reporting any operation as `final`, `rfsa-daemon` flushes events and `{"folded": key}` markers to a write-ahead log (`events.log`), halting rather than taking a `final` answer back if disk writes fail.

### 2.2 Settled References: Fixing the 1.2 GB/Day Metadata Leak
Our initial DAG design retained a `HashSet<String>` (`delivered`) of every event ID ever seen so late duplicates or child citations of long-folded parents would not trigger endless re-fetches. At 200 writes/s (17 million events/day), that set grew by **~1.2 GB of RAM/day** and added **~600 MB/day** to snapshots and checkpoints.

A naive fix—keeping IDs for a sliding time window and forgetting older ones—failed four distinct ways under our clock-fault suite (`clock_chaos.py`): nodes could no longer distinguish a forgotten parent from an undelivered one, either stalling compaction permanently or looping parent fetches forever.

The clean solution (**Settled References**) attaches `[author, seq, height]` metadata alongside each parent or tip ID in transit (12 bytes per reference, outside the content hash so event IDs remain unchanged). Because every node's own events form a sequential chain, each node tracks only `fseq[author]`—the highest sequence number folded from each author—plus any void intervals from evicted nodes. Any reference with `seq <= fseq[author]` or falling inside a closed void gap is **settled** and counts as already present without keeping an unbounded ID set.

---

## 3. Lessons from Failed Optimizations (Negative Results)

Before adopting CALM and sharding, we tested two classic distributed-systems shortcuts in `rfsa_sim` (`RESULTS.md` §§ 8–9). Both failed decisively:

1. **Age-Based Pruning (`dmax_h`) Stalls Compaction and *Increases* Memory:**
   Dropping DAG history older than a time/height cutoff `dmax_h` produced a razor-sharp cliff at the worst-case stability lag (`92–102` heights, or ~4.0 s, at 20 nodes under 10% loss). Above that boundary, age pruning freed nothing that stability folding hadn't already collected. Below it—even by a single height—ancestry walks failed, **stranding 1,210–1,526 unstable events**, stalling compaction (`9%–96%`), and **raising peak memory by 13–31%**. Pruning only *after* stability eliminates the cliff entirely.
2. **Bloom-Filter Sync Cuts Steady Traffic, Doubles Partition Heal Time:**
   Attaching a 1% false-positive Bloom filter of held-back/recent IDs to `Sync` requests cut steady-state sync reply bytes by **60–78%** (and total traffic by ~24–27%). During a 10 s partition heal, however, heal-time sync waste was already only ~2%, while Bloom false positives forced extra round-trips that **more than doubled heal time** (`175 ms → 380 ms`). We removed both mechanisms at our protocol reference lock.

---

## 4. Breaking Finality Stalls with Selective CALM

### 4.1 Why Pure Monotonicity Isn't Enough—and Where CALM Fits
According to the CALM Theorem (*Consistency As Logical Monotonicity*), a distributed program has a coordination-free, consistent implementation if and only if it is monotonic. In RFSA's bank ledger, `deposit(acct, amt)` is monotonic and commutative, whereas `withdraw_if(acct, amt)` is non-monotonic.

Crucially, **operation-level monotonicity alone is not enough to fold state early**. If an account mixes `deposit` and `withdraw_if`, folding a higher-height `deposit(50)` into `base` before a lower-height `withdraw_if(120)` arrives lets the withdrawal observe `150 >= 120` and succeed (`30` final balance) instead of failing against `100` (`150` canonical balance).

We therefore implement **two distinct CALM tiers** in `StateMachine` and `rfsa-daemon` (`--calm`, `--mono-keys`):
1. **Tier 1 — Monotonic-Only Partition Keys (`--mono-keys`):** Keys declared monotonic-only at startup reject non-monotonic writes at ingress. Operations on these keys fold immediately into `base` upon delivery (`fold_calm`), immediately report `{"stage": "final", "applied": true}`, and bypass `ledger.live` entirely. Events remain in `store` until `is_stable` so peers can still fetch missing history, and `on_frontier` walks through `calm_folded` entries so non-monotonic ancestors are never masked.
2. **Tier 2 — Monotonic Op-Ack on Mixed Keys:** When `--calm` is enabled without isolating the key, `deposit` operations still keep canonical ordering inside `ledger.live` before folding into `base`, **but** `status(id)` reports `final` immediately once ingress-checked and non-evicted, because a valid deposit's own `applied: true` outcome can never reverse.

*(To preserve safety, `--calm` cannot be combined with `--evict`, since eviction retroactively voids partitioned writes.)*

### 4.2 Empirical Results (Simulator + Real Daemons)

In the Python simulator (`calm_experiment.py`, 7 nodes, 200 ops/s, 10% loss + 100 ms jitter + 4 s `3v4` split):

| Experiment | Mode | Finalized During Split | Finality p50 / p99 (ms) | Peak `ledger.live` | Converged / Max Div |
|---|---|---:|---:|---:|---|
| Pure Monotonic (`deposit` only) | Baseline | 388 / 1,986 | 2,121.7 / 6,564.8 | 1,346 | `True` / `0` |
| Pure Monotonic (`deposit` only) | `calm_key` | **1,354 / 1,986** | **0.0 / 0.0** | **0** | `True` / `0` |
| Segregated Keys (8 mono / 8 mixed) | Baseline | 425 / 2,022 | 1,793.2 / 6,620.3 | 1,442 | `True` / `0` |
| Segregated Keys (8 mono / 8 mixed) | `calm_key` | **940 / 2,022** | **0.0** / 6,071.6 *(mono: 0.0/0.0)* | **699** | `True` / `0` |
| Shared Keys (all 16 mixed) | `calm_op_ack` | **723 / 2,043** | **1,185.5** / 6,138.8 *(dep: 0.0/0.0)* | 1,316 | `True` / `0` |
| Shared Keys *(unsafe control)* | `unsafe_naive_fold` | 723 / 2,043 | 1,183.1 / 6,133.3 | 888 | **`False` / `681`** |

Running the same experiment across **5 real `rfsa-daemon` processes** over loopback UDP with HMAC sealing, WAL persistence, and a `3v2` partition + 10% packet loss (`calm_sharding_proof.rs`):
* **Baseline:** `0/50` monotonic-key ops finalized during the split; `max_unstable_split = 60`.
* **`--calm --mono-keys m0,m1`:** **`50/50` finalized during the split** at **`0.142 ms` p50 / `2.275 ms` p99**, checkpoint absorbed `m0+m1` immediately mid-split, and `max_unstable_split` halved to `30`.
* **Crash recovery (`calm_crash_and_wal_replay`):** Hard-killing a partitioned `--calm` node after fast-folding `m0 += 25` and restarting from `events.log` preserved `checkpoint.m0 = 1025` with zero double-application.
* **Join snapshots (`snapshot_preserves_calm_folded_without_double_apply`):** Adding `calm_folded` to `Snapshot` prevents a newly joined replica from double-applying in-flight fast-folded events.

---

## 5. Breaking the $O(n^2)$ Wall with Causal Sharding + CALM Receipts

### 5.1 Why Switching to a DAG Still Scaled Quadratically
In our WAN transport scaling benchmark (`scale_transport.py`, 10 writes/s/node, 3 WAN regions, 1% loss, 40–160 nodes):
* Legacy vector clocks grew at `msgs ~ n^1.05`, **`bytes ~ n^2.00`** (`10,654 KB/node/s` at 160 nodes), `mem ~ n^2.03`.
* Parent-hash DAG cut traffic by a nearly constant **5.8–6.1×**, yet still scaled at `msgs ~ n^1.01`, **`bytes ~ n^1.88`** (`1,792 KB/node/s` at 160 nodes), `mem ~ n^2.14`.
* On real daemons under `tc netem` chaos (`100 ms ± 50 ms`, 10% loss), 100 nodes consumed **15.9–16.4 CPU cores** and began overflowing UDP receive buffers (`RcvbufErrors`).

The culprit is fundamental: every node still tracks global state and exchanges all-to-all frontier adverts every 50 ms, while mean parent width grows as $n^{0.66}$. Replacing all-to-all adverts with fan-out-8 gossip only trades bandwidth for memory, stretching stability lag to 1.3 s at 50 nodes and 47 s at 1,000 nodes (`RESULTS.md` §5).

### 5.2 Small Causal Cells Linked by Idempotent CALM Credits
Instead of scaling one global cluster, we partition keys across $S$ independent **3–5 node RFSA cells**—the exact regime where RFSA is fast and cheap—and execute cross-shard transfers **without two-phase commit (2PC) locks**:

1. **Source Cell Debit:** A client submits `withdraw_if(src_acct, amt, xshard={to, dst_acct})` to Shard $A$.
2. **Stability Gate:** Once Shard $A$ folds the debit (`is_stable` + `applied == true`) and `sync()`s its `Folded` WAL marker to disk, the author node enqueues an `OutboxItem` keyed by the debit's event ID `tx_id`.
3. **At-Least-Once CALM Receipt:** Every `rtx` ms (`200 ms`), the source node sends an HMAC-sealed `Msg::XShardCredit { tx_id, from, payload }` round-robin to peers in Shard $B$ until `Msg::XShardAck(tx_id)` returns and is logged to `events.log`.
4. **Replicated Canonical Deduplication:** On Shard $B$, receiving `XShardCredit` emits an idempotent `deposit` carrying `tx_id`—**and** `Ledger::seen_tx` deduplicates `tx_id` during canonical replay.

**Why replicated `Ledger::seen_tx` proved essential:** When we added realistic WAN delay (`20 ms` base + `15 ms` exponential jitter) and 5% loss to real Rust daemons, round-robin retries occasionally reached a *second* replica in Shard $B$ before the first replica's `deposit` event finished propagating across Shard $B$. Per-node deduplication alone allowed both replicas to emit `deposit`s, double-crediting transfers (`53` deliveries instead of `48` at $N=6$). Moving `seen_tx` into canonical `Ledger` replay eliminated double-credits completely, and `daemon_native_xshard_outbox_and_crash_recovery` verified exact conservation (`s0=850, s1=1150`) even across a hard `kill` before ACK.

### 5.3 Scaling Results

In `sharding_experiment.py` (10 writes/s/node, 3 WAN regions, 1% loss, 10% cross-shard transfers, $k=5$ nodes/shard):

| $n$ Nodes | Mode (Shards) | msgs / node / s | KB / node / s | Peak Mem / node | Cross-Shard p50/p99 | Global Sum |
|---:|---|---:|---:|---:|---:|---:|
| 10 | Global (1) | 223.2 | 16.2 | 20.0 KB | — | 14,878 |
| 10 | **Sharded (2)** | **98.3** | **8.2** | **7.1 KB** | 438 / 862 ms | **14,878** |
| 20 | Global (1) | 476.1 | 52.0 | 84.9 KB | — | 30,465 |
| 20 | **Sharded (4)** | **99.1** | **7.0** | **9.0 KB** | 421 / 881 ms | **30,465** |
| 40 | Global (1) | 969.4 | 155.2 | 446.2 KB | — | 59,718 |
| 40 | **Sharded (8)** | **98.3** | **7.1** | **8.2 KB** | 412 / 843 ms | **59,718** |
| 80 | Global (1) | 1,969.8 | 590.8 | 2,448.6 KB | — | 120,131 |
| 80 | **Sharded (16)** | **98.8** | **6.7** | **8.6 KB** | 444 / 729 ms | **120,131** |

Fitted growth exponents flatten from `msgs ~ n^1.04`, `bytes ~ n^1.71`, `peak_mem ~ n^2.32` (Global) to **`msgs ~ n^0.00`**, **`bytes ~ n^-0.09`**, **`peak_mem ~ n^0.07`** (Sharded)—an **88× bandwidth reduction** and **285× memory reduction** at 80 nodes, with exact money conservation.

On **real `rfsa-daemon` processes** with injected WAN delay (`20 ms` + `15 ms` jitter) and `5%` UDP loss (`calm_sharding_proof.rs`, $k=3$):
* At $N=6$ and $N=12$, global runs finished faster wall-clock (`521.2 ms` vs. `568.3 ms`; `571.0 ms` vs. `850.0 ms`) because cross-shard transfers serialize debit stabilization before emitting credits, while global fires both halves upfront.
* By **$N=18$**, sharding crossed over ahead (**`956.0 ms` vs. `978.8 ms`**) with all 27 native cross-shard transfers conserved (`59,190`).

---

## 6. Mechanized Safety Proofs in Lean 4

We formalized the protocol core and both extensions in **Lean 4** (`lean/RFSA/*.lean`, compiled with `lake build`, 0 `sorry`, zero external Mathlib dependencies):

* **`Order.lean` (`converge`):** Any two replicas holding duplicate-free permutations of the same collision-free event set compute the identical state under `(height, author, id)` canonical replay.
* **`Protocol.lean` (`parent_before`, `prefix_fixed`):** Models honest fixed-membership nodes emitting events above local max height over an asynchronous lossy/reordering network. Proves parents always sort before children, and once an event `e` is `stable` at node `i`, no future reachable step can ever introduce an event sorted before `e`.
* **`CALM.lean` (`calm_order_irrelevant`, `calm_early_fold_safe`, `unsafe_early_fold_diverges`):** Proves that globally commutative operations need no sorting, and that folding `isMono` events immediately in any arrival order before canonically replaying `!isMono` events equals global canonical replay—provided `isMono` commutes with all events. Also provides a machine-checked counterexample proving divergence (`30 ≠ 150`) when early-folding on a shared key.
* **`Sharding.lean` (`shard_projection_eq`, `xshard_receipt_irreversible`, `idempotent_credit_converges`):** Proves per-shard canonical replay matches global replay on disjoint shard keys, proves cross-shard debits cannot flip once `stable` (`prefix_fixed`), and proves at-least-once deduplicated credit receipts converge under arbitrary permutations—explicitly capturing the invariant discovered during proof construction that `txId` must uniquely determine `amt`.

---

## 7. Comparison Against Raft and Clock Faults

Across 20-node WAN splits (`RESULTS.md` §2, §7), RFSA sustained **3,034 local writes** during a 10 s split where Raft accepted **0**, and bulk anti-entropy healed in **188 ms** (DAG) vs. **1,005 ms** (Raft re-election + catch-up), at the cost of **0.9%** tentative reversals and higher steady-state p50 latency under packet loss (`395 ms` vs. `189 ms` at 10% loss; `p99 538 ms` vs. `1,577 ms`).

In clock-fault sweeps (`clock_chaos.py`, §14), Lease-Read Raft served up to `74–92` stale reads when isolated with a 90% slow clock, whereas ReadIndex Raft and RFSA never compromised their respective guarantees. However, RFSA's 90% slow clock still stretched finality from `250 ms` to `750–1,250 ms` via slower heartbeats and caused isolated nodes to accept `104–392` writes subsequently voided on eviction.

---

## 8. Limitations and Honest Scope

1. **Single-host real-daemon evaluation:** All real-daemon tests (`tc netem` up to 100 nodes and `calm_sharding_proof.rs` up to 18 nodes) ran on one machine over loopback interfaces; multi-host 72-hour soak runs (`tests/soak_slurm.sh`) remain open as our production gate.
2. **Simplified Raft baseline:** Simulator Raft benchmarks lack batching (and `jitter_test.py` lacks PreVote/CheckQuorum, though `clock_chaos.py` adds PreVote and ReadIndex).
3. **Unbounded `seen_tx` & `--calm` / `--evict` exclusion:** `Ledger::seen_tx` currently retains cross-shard transaction IDs without TTL/epoch pruning, and `--calm` rejects `--evict` because retroactive voiding conflicts with immediate local folding.
4. **Crash-fault model only:** RFSA assumes a trusted private network (HMAC cluster key, WireGuard for confidentiality) and is not Byzantine-fault tolerant.
5. **Membership mid-vote death:** As documented in `ROADMAP.md` §2, if a member dies after all peers second a change that requires its vote, dynamic membership rounds can still hang without a full quorum-consensus membership layer.

---

## 9. Related Work & Conclusion

RFSA sits at the intersection of causal broadcast, optimistic replication (Dynamo), CRDT/CALM theory (*Keep CALM and CRDT On*, Milano et al., VLDB 2023; *Sal*, 2026; *Crdtlib*, 2026), and relativistic causal ordering in shared memory (Howard & Walpole, RACES '12; Triplett et al., 2011). Rather than forcing applications to be pure CRDTs or forcing leaders to stall during partitions, RFSA combines deterministic non-monotonic DAG replay with selective CALM fast-paths and stability-gated cross-cell receipts. Mechanized Lean 4 proofs and a contract-verified Rust daemon confirm that keeping exact causality inside small 3–5 node cells—and communicating monotonically across cell boundaries—breaks both finality stalls and $O(n^2)$ scaling while preserving strict state convergence.
