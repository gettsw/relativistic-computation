# RFSA-Sim stress experiments

Reproduce with `python -m rfsa_sim.benchmarks.stress scale|partition|loss|conflict`; raw numbers are in
`results/*.json`. Every figure is one seeded run of a discrete-event simulator written in Python:
times are simulated milliseconds, CPU figures are this simulator's wall clock, not a production
runtime. All runs ended with every op on every node and identical balances (`converged=True`).

The RFSA side is the replicated ledger (`sim/microkernel_sim.py`): every event is broadcast to every
peer, each node sends a heartbeat event and an ack vector every 50 ms, and un-acked events are
retransmitted every 200 ms. The thermodynamic cutoff (`dmax=3`) prunes the causal poset only.

**Reference lock (git tag `reference-v1`).** The DAG replica now lives in `rfsa_sim/core/`
(`node.py`, `ledger.py`, `prune.py`, `transport.py`) and its behaviour is frozen by
`rfsa_sim/contract.py` and `contract_golden.json`. Three changes since the runs below:
- **Removed experiments.** The Bloom and recency sync filters (section 8) and DAG age pruning
  (`dmax_h`; section 7's pruning table and section 9) are gone. Pruning happens only once an event
  is stable. The code and its scripts remain at git tag `pre-lock`, and the raw numbers stay in
  `results/`.
- **Fetch retries now go round-robin** over peers instead of to a random peer, so nothing in the
  protocol is random. Single-seed checks moved by about run-to-run noise (p99 ±30 ms, bytes
  ±11%), with the same convergence.
- **DAG peak memory was slightly overstated.** A node's own unstable events were counted twice
  (store + own), about 1/n of stored events. At 160 nodes that is under 1%; at 6 nodes, 7% of
  peak bytes.

## 1. Scaling (10 to 160 nodes)

Fixed load of 10 ops/s per node, 3 WAN regions (+70 ms between regions), 10 ms jitter, 1% loss.

| nodes | msgs / node / s | KB / node / s | of which heartbeat + ack | to-all p50 / p99 | peak entries / node | sim CPU |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 429 | 45 | 84% | 291 / 473 ms | 311 | <1 s |
| 20 | 933 | 172 | 81% | 367 / 529 ms | 729 | 2 s |
| 40 | 1,951 | 665 | 80% | 391 / 528 ms | 1,540 | 16 s |
| 80 | 4,063 | 2,656 | 78% | 434 / 598 ms | 3,291 | 118 s |
| 160 | 8,330 | 10,654 | 76% | 465 / 656 ms | 7,227 | 930 s |

Per-node messages grow as n^1.07 and per-node bytes as n^1.97. Every message carries an n-entry vector
clock, and every node talks to every other node. Extrapolating the fit, 1,000 nodes would need about
59k messages and about 390 MB per node per second. Bandwidth runs out long before memory or compute.
The Alexandrov horizon bounds what a node *keeps*, not what it *sends*, so it does nothing for message
complexity. Propagation delay grows only slowly (p99 473 to 656 ms). Peak memory per node grows
linearly, because the causal-stability checkpoint has to hear from all n nodes.

Runs above 160 nodes were not attempted: 160 nodes already took 15 minutes of CPU for 4.5 simulated
seconds. Getting per-node bandwidth flat would need protocol changes that are not implemented:
gossip dissemination (O(log n) fan-out instead of broadcast), compact clocks (dotted version vectors,
interval tree clocks), and sparser heartbeats and acks, which are about 80% of the traffic.

## 2. Partition and heal (20 nodes, 10 s even split)

Calm network, 300 ops/s throughout; 3 s before the split, 10 s split into two halves of 10, 10 s after.
Raft clients retry every second until committed.

| | Raft | RFSA |
|---|---|---|
| ops submitted during the split | 3,034 | 3,034 |
| majority-durable during the split | 0 | 0 |
| acknowledged during the split | 0 | 3,034 (locally, tentative) |
| heal to every earlier op majority-durable | 1,005 ms | 455 ms |
| heal to every earlier op on all 20 nodes | n/a | 507 ms |
| traffic peak after heal vs steady state | 3.0x | 14.6x |
| elections | 2 | none |
| divergence / causal violations | none (logs agree) | none (all nodes = full canonical replay) |
| tentative outcomes changed after the merge | n/a | 30 of 3,506 conditional ops (0.9%) |

With an even split, neither side has a majority, so neither system can make anything durable during
the split. RFSA stays available for local, tentative writes and reconciles about 2x faster after the
heal. The cost of that is a reconciliation burst of 14.6x the steady message rate (Raft 3x), because
every node retransmits its whole backlog to every peer at once. Also, 0.9% of conditional withdrawals
that a client saw accepted (or rejected) during the split came out the other way after the merge.
That is visible to clients, not silent, but an application has to handle it.
Scale was 20 nodes and 10 s, not 200 nodes and 5 minutes; see the CPU column in experiment 1.

## 3. Memory under sustained 30-40% loss (5 nodes, 60 s)

500 ops/s flood, 50 ms jitter. "Growth" is the slope of per-node footprint over the second half of
the load. The footprint is causal poset + unstable ledger + held-back events + un-acked events.

| loss | admission cap | admitted | rejected | durable ops/s | peak entries (poset / ledger / held-back / un-acked) | growth | after heal |
|---:|---:|---:|---:|---:|---|---:|---:|
| 30% | none | 30,083 | 0 | 497 | 2,185 (20 / 1,792 / 818 / 318) | -0.1 /s | 30 |
| 30% | 400 | 8,380 | 21,703 | 138 | 676 (20 / 474 / 262 / 100) | -0.7 /s | 30 |
| 40% | none | 30,083 | 0 | 495 | 2,900 (20 / 2,430 / 936 / 368) | -1.2 /s | 31 |
| 40% | 400 | 5,866 | 24,217 | 97 | 661 (20 / 543 / 244 / 103) | +0.3 /s | 30 |

Memory flatlines: second-half growth is zero within noise and drains to about 30 entries once the
loss stops. It flatlines at about 100x the n·(dmax+1) = 20 bound, though. That bound holds exactly,
but only for the causal poset. The ledger waiting for causal stability, events held back for
missing predecessors, and un-acked events are not pruned by the thermodynamic cutoff, and cannot be
without breaking reliable delivery. The level is set by loss and latency (how long stability takes),
not by the cutoff. Flatlining also depends on the offered load staying under retransmit capacity.
Overload was not tested and would grow without bound unless admission control is on. Admission
control (refuse new client ops above a footprint cap) cuts the peak about 4x, at the cost of
rejecting 72-80% of writes. Sixty simulated seconds per run, not two hours; heap/GC behaviour of a
real runtime is not modelled.

## 4. Conflict profile and merge cost (8 nodes, 1000 ops/s, 50 ms jitter)

Concurrency is sampled over 20,000 random op pairs. *Order-sensitive* means a concurrent pair on the
same key where at least one op is a conditional withdrawal. A *reversal* is a conditional withdrawal
whose tentative outcome at its origin differs from its final outcome.

| keys | concurrent pairs | order-sensitive (of concurrent) | commute natively | reversals | sim CPU per op (receive / compact / emit) |
|---:|---:|---:|---:|---:|---:|
| 1 | 7.9% | 74.6% | 25.4% | 9.2% | 674 µs (536 / 42 / 54) |
| 4 | 7.9% | 19.2% | 80.8% | 10.8% | 668 µs (527 / 43 / 54) |
| 16 | 7.9% | 4.6% | 95.4% | 11.2% | 690 µs (542 / 46 / 57) |
| 256 | 7.9% | 0.3% | 99.7% | 0.0% | 735 µs (570 / 56 / 58) |

CPU per op is flat across contention. The merge never does extra work for a conflict: every op goes
into the log and the canonical replay is the same for all of them. Conflicts cost correctness, not
CPU. About 80% of CPU is the receive path, which handles n-1 deliveries per op. Reversals do not
track order sensitivity: 16 keys reverse slightly more often than 1 key. A reversal needs a balance
close to the withdrawal threshold. With one hot key the balance is driven far negative and most
conditional withdrawals fail whatever the order; with 256 keys balances stay far above the threshold.
Absolute µs are Python-simulator costs.

## 5. Causal metadata vs Dynamo-style version vectors

`python -m rfsa_sim.benchmarks.metadata`. *Measured* = RFSA simulation with every send tapped
(10 writes/s/node, 3 WAN regions, 1% loss). *Exact* = protocol formulas. *Model* = not implemented.
Encodings: RFSA dense clock 8 B/entry; version vectors and delta clocks 12 B/entry (id + counter).
Dynamo side: replication factor 3, dotted version vectors (4 entries); classic Dynamo truncates at 10.

**Per-message metadata (exact).** RFSA sends 8n bytes on every event and ack vector; a DVV is 48 bytes
regardless of cluster size. **RFSA's dense clock costs more than a DVV once n > 6**, and more than a
truncated classic-Dynamo clock once n > 15. At 1,000 nodes it is 8,000 B against 48 B.

**Per-node metadata bandwidth.** The formula matches the measured dense bandwidth to within
0–7% at n = 5–40, so the larger sizes below are computed, not simulated.

| n | RFSA now | + delta clocks (measured fit) | + ack/heartbeat fan-out 8 (model) | both | Dynamo DVV |
|---:|---:|---:|---:|---:|---:|
| 20 | 148 KB/s | 96 KB/s | 80 KB/s | 52 KB/s | 2.2 KB/s |
| 100 | 3.9 MB/s | 2.2 MB/s | 1.0 MB/s | 0.59 MB/s | 3.4 KB/s |
| 1000 | 390 MB/s | 190 MB/s | 81 MB/s | 39 MB/s | 17.5 KB/s |

- *Delta clocks* (send only entries changed since the last send on a link) save only 35–40%: measured
  entries per message grow as n^0.93 (about 0.41n), because 20 heartbeats/s from every node keep
  nearly every clock entry moving. This is a lower bound on cost: it needs FIFO links, and
  retransmits are sent in full.
- *Ack/heartbeat fan-out f = 8* cuts the n² control traffic, but causal-stability detection then
  waits to hear from every peer. The model gives 1.3 s at 50 nodes, 3.1 s at 100 and 47 s at 1,000.
  The unstable ledger grows in proportion, so this trades bandwidth for memory.
- Both together are a 9.9x reduction at 1,000 nodes. That is still about 2,200x a DVV's metadata
  bandwidth, because every node still receives every event with an O(n) clock. Epidemic gossip of the
  *data* would not help: every node must still receive every event, and gossip delivers it about
  f times.

**Per-node metadata memory.** RFSA holds O(n) clocks for in-flight events (measured peak ≈ 40n − 67
events) plus an n × n ack matrix. Dynamo holds a DVV per key it replicates. RFSA's memory is
independent of data size, so it uses less memory than Dynamo above a key-count crossover:

| n | RFSA per node | Dynamo per node, per 1M keys | Dynamo larger above |
|---:|---:|---:|---:|
| 20 | 118 KB | 6.9 MB | 16,801 keys |
| 100 | 3.1 MB | 1.4 MB | 2.2M keys |
| 1000 | 313 MB (extrapolated) | 141 KB | 2.3 billion keys |

**Churn (exact).** A vector clock needs a slot for every node that has ever existed, unless slots are
retired, which takes a coordinated agreement RFSA doesn't have. With 20 active nodes replaced at 10 per
hour, the clock is 7,220 entries (58 KB per message) after 30 days and 87,620 entries (701 KB) after a
year. A DVV stays at 48 B because it only names the key's current replicas.

**What the extra bytes buy.** A DVV orders writes to one key. RFSA's clock orders every event across
all objects, which is what makes cross-object causal delivery and the deterministic global replay
possible. Cross-object causality in Dynamo-style stores (e.g. COPS, Eiger) needs dependency metadata
of its own. The fair comparison is RFSA against those systems, which is not done here.

## 6. Content-addressed parent-hash DAG (measured on the same executions)

`python -m rfsa_sim.benchmarks.content_dag`. With full causal fidelity, an event's parents are its
author's frontier tips (the maximal delivered events), and "deliver once the parents are here" admits
the same orders as vector-clock causal delivery. Each event's exact parent set is therefore read off
the vector-clock run; no refactor is needed to know the wire cost. 16 B per parent hash (truncated
SHA-256, as proposed; 32 B untruncated), 8 B per vector-clock entry. Frontier advertisements and
missing-parent fetches are not counted, so these are lower bounds for the DAG.

| n | heartbeats | parents per event (mean / p99 / max) | vector clock B/msg | DAG B/msg | DAG / VC |
|---:|:--:|---:|---:|---:|---:|
| 10 | on | 4.4 / 9 / 10 | 80 | 71 | 0.88 |
| 20 | on | 5.8 / 16 / 19 | 160 | 93 | 0.58 |
| 40 | on | 9.8 / 30 / 35 | 320 | 157 | 0.49 |
| 80 | on | 17.1 / 66 / 75 | 640 | 273 | 0.43 |
| 10 | off | 2.7 / 7 / 8 | 80 | 44 | 0.55 |
| 80 | off | 13.5 / 35 / 40 | 640 | 216 | 0.34 |

Mean parents grow as n^0.66 with heartbeats (n^0.77 without), so **the DAG does not make metadata
O(1)**. Under uniform writers, an author has seen events from a growing number of concurrent peers
since its last event, and full fidelity must cite each of them. It does grow more slowly than the
vector clock, about 2.3x smaller at 80 nodes. Extrapolating the fit, about 5x smaller at 1,000 nodes
(about 1.4 KB against 8 KB per message), still about 30x a DVV. Tails are close to O(n): p99 is 66 parents at n = 80.
Capping parents at a constant restores O(1) messages only by leaving uncited tips in the frontier
and weakening the causal relation the replay relies on. Its effect needs the real implementation to
measure.

A genuine structural win: hashes don't name nodes, so the DAG has **no churn problem**. Section 5's
clock width growing with every node that ever existed disappears. What the DAG costs instead:

- Ancestry tests become graph walks over retained history instead of an O(n) comparison. That
  conflicts with dark-matter pruning: once ancestors are pruned, e < f can't be decided.
- Δσ, the Alexandrov diamond and the staleness cutoff are all defined on vector clocks and would
  need re-deriving (e.g. on per-author sequence numbers plus DAG height).
- Causal stability, which ledger compaction depends on, still needs to know which events every
  *active* node has. That is O(n) state per node and frontier advertisements on the wire, now
  O(n_active) rather than O(n_ever).
- Lost parents cost a fetch round trip, and a fetch only works while some peer still retains the
  event.

This lower bound is consistent with Charron-Bost (1991): characterising causality exactly needs
n-dimensional information. A DAG relocates part of it into retained history; it doesn't remove it.

## 7. DAG transport against vector clocks with the same recovery (20 nodes, 300 ops/s)

`python -m rfsa_sim.benchmarks.dag_transport fetch|partition` (`pruning` was removed at the reference lock). Both transports live in the
harness; the core is untouched. Three variants run the same workload on the same network:

- **VC:** vector clocks with each origin retransmitting its un-acked backlog on a 200 ms timer.
- **VC+sync:** vector clocks with pull-only anti-entropy, retransmit timer off. After a grace period
  a node that sees a gap (an event held back, or a peer's ack clock still ahead of its own) sends
  its clock to that peer. The peer replies with exactly the retained events past it.
- **DAG:** events carry parent hashes and nothing else causal. A missing parent is fetched by hash
  after the grace period. A peer's frontier advert naming unknown tips triggers a sync: send my
  tips, receive everything beyond them. Stability comes from walking the local DAG down from each
  peer's tips.

Both sync paths are limited to one request per node per 200 ms. All runs converged, with balances
equal to a full canonical replay and no lost ops, except the one pruning row marked below.

**Partition healing** (same 20-node, 10 s even split as section 2, calm network):

| | VC (retransmit) | VC+sync | DAG |
|---|---:|---:|---:|
| heal to every earlier op majority-durable | 455 ms | 175 ms | 188 ms |
| heal to every earlier op on all 20 nodes | 507 ms | 205 ms | 206 ms |
| traffic peak after heal vs steady state | 14.6x | 1.1x | 1.2x |
| total traffic for the run | 411 MB | 123 MB | 28 MB |

**With the same recovery protocol, healing is identical.** Section 2's 2.5x advantage came entirely
from bulk anti-entropy, not from the DAG. The DAG keeps a byte advantage: 4.3x less traffic than
VC+sync, because its frontier adverts replace heartbeat events and ack vectors that each carry an
n-entry clock.

**Fetch and sync overhead under jitter and loss:**

| network | grace | DAG fetches / event | synced events already held (DAG / VC+sync) | durable p50 / p99: DAG, VC, VC+sync | MB: DAG / VC / VC+sync |
|---|---:|---:|---:|---|---:|
| jitter 100 ms | 0 | 7.43 | 96% / 93% | 149/212, 216/282, 212/286 | 23 / 41 / 43 |
| jitter 100 ms | 150 ms | 1.32 | 97% / 94% | 172/251, 216/282, 214/284 | 21 / 41 / 42 |
| jitter 100 ms | 400 ms | 0.05 | 98% / 95% | 202/294, 216/282, 228/305 | 17 / 41 / 38 |
| chaos (10% loss) | 0 | 8.51 | 86% / 81% | 224/338, 356/469, 527/840 | 26 / 51 / 48 |
| chaos (10% loss) | 150 ms | 3.35 | 86% / 81% | 296/438, 356/469, 527/830 | 28 / 51 / 48 |
| chaos (10% loss) | 400 ms | 1.30 | 89% / 75% | 376/590, 356/469, 580/904 | 29 / 51 / 48 |

- **Per-hash fetches:** fetching immediately costs 7–9 per event, mostly for parents still in
  flight; a 400 ms grace cuts that to 0.05–1.3. Almost every fetch resolves in one round trip
  (1.0–1.3 attempts).
- **Sync waste is about timing, not closure.** About 75–98% of synced events were already at the
  requester, *for both representations*. The vector-clock sync is exact about what the requester
  has delivered, yet still ships what is merely in flight to it. This corrects the first version of
  this section, which blamed the DAG's closure walk.
- **Lower DAG latency comes from its extra repair path.** Under loss, VC+sync has the worst tail,
  because its only repair is the rate-limited sync. The DAG also repairs single losses through
  per-hash fetches, which have no per-node limit. A vector-clock node could do the same with
  per-(origin, counter) fetches.

**Pruning conflicts** (chaos network, grace 150 ms; the DAG's cutoff is in height, about 23 levels per second under load. An earlier version said 12, averaging over idle time when the DAG doesn't grow, which overstated every window about 2x):

| `dmax_h` (history kept) | walks into pruned history | fetches of pruned events | never stable at end | peak / final entries per node |
|---:|---:|---:|---:|---:|
| none | 0 | 2 | 0 | 19,223 / 0 |
| 100 (4.3 s) | 0 | 2 | 0 | 19,223 / 0 |
| 40 (1.7 s) | 21,734 | 0 | 1,492 (all) | 30,256 / 30,256 |
| 10 (0.4 s) | 28,409 | 1,985 | 1,492 (all) | 25,236 / 24,196; 59 ops never majority-durable, not converged |

Conflicts are all-or-nothing:

- **Long enough history:** with about 4.3 s retained, there were none.
- **Too short (1.7 s):** stability walks run into pruned history and can never learn that a peer
  holds the older events. Compaction stops for good, and memory peaks 1.6x higher than unpruned and
  never drains.
- **About 0.4 s:** fetches also start finding only pruned copies, and the run fails to converge
  within its window.

An age cutoff is only safe after stability, at which point it is ordinary garbage collection. The
thermodynamic cutoff cannot bound memory in this design.

**Memory** (same chaos workload, peak per node):

| | entries | approximate bytes | dominated by |
|---|---:|---:|---|
| VC (retransmit) | 1,426 | ~0.3 MB | unstable ledger, held-back events |
| VC+sync | 3,249 | ~0.7 MB | unstable ledger, held-back events, events kept for sync |
| DAG | 19,223 | ~0.5 MB | per-peer knowledge sets: 16,798 references (n × unstable events) |

Vector-clock entries carry an n-entry clock (160 B at n = 20); most DAG entries are 16 B references.
So the two use similar bytes at this size, but the DAG's knowledge sets grow as n × backlog. Its
set of delivered ids also grows without bound, because forgetting an id would let a late duplicate
be re-delivered.

## 8. Sync deduplication: Bloom filter vs skipping recent events (20 nodes)

*Historical: the script and filters were removed at the reference lock (code at tag `pre-lock`).*
`python -m rfsa_sim.benchmarks.sync_dedup`. Two filters on the sync responder, for both pull-only
transports:

- **bloom:** the request carries a 1% false-positive Bloom filter. For the vector clock it covers
  events the requester holds back; for the DAG it covers held-back events plus everything delivered
  in the last second. The salt is fresh per request.
- **recent200:** the responder skips events it delivered in the last 200 ms, on the theory that they
  are still in flight to the requester too.

Each duplicate is classified at the requester: *had* (it was already there when the request went
out) or *in flight* (it arrived while the request and reply were travelling). No summary can catch
the second kind.

**Steady state under chaos** (10% loss, 100 ms jitter, 5 s at 300 ops/s):

| transport | filter | synced events | duplicates (had / in flight) | sync reply | total traffic | durable p50 / p99 |
|---|---|---:|---:|---:|---:|---:|
| VC+sync | none | 72,762 | 81% (50,698 / 8,349) | 14.4 MB | 46.8 MB | 527 / 830 ms |
| VC+sync | bloom | 16,264 | 47% (0 / 7,574) | 3.2 MB (-78%) | 35.8 MB (-24%) | 571 / 907 ms |
| VC+sync | recent200 | 67,226 | 83% | 13.3 MB | 45.7 MB | 997 / 1,453 ms |
| VC+sync | both | 9,560 | 21% (0 / 2,055) | 1.9 MB (-87%) | 34.6 MB | 1,029 / 1,504 ms |
| DAG | none | 95,494 | 86% (74,198 / 7,533) | 13.3 MB | 27.3 MB | 296 / 438 ms |
| DAG | bloom | 38,005 | 85% (25,530 / 6,810) | 5.3 MB (-60%) | 20.0 MB (-27%) | 295 / 443 ms |
| DAG | recent200 | 110,321 | 91% | 15.4 MB | 30.4 MB | 357 / 510 ms |
| DAG | both | 63,589 | 87% | 8.7 MB | 23.8 MB | 356 / 513 ms |

- **Most waste was not in flight.** 86–91% of duplicates were events the requester *already had*,
  mostly events held back waiting for a missing predecessor. That is exactly what a Bloom filter
  can remove.
- **The Bloom filter is a clear steady-state win.** It cuts sync replies 60–78% and total traffic
  about a quarter, with no latency cost. For the vector clock it removes every "had" duplicate. For
  the DAG it leaves events delivered more than a second ago that the responder still can't see past
  the requester's tips; a longer window would catch more, at a larger filter.
- **The recency filter is a net loss.** It removes only some in-flight duplicates, and it withholds
  exactly the fresh events a lagging node needs, adding 60–470 ms to latency.

**Partition heal** (section 2's 10 s even split):

| transport | filter | duplicates | heal → majority / all |
|---|---|---:|---:|
| VC+sync | none | 1.5% | 175 / 205 ms |
| VC+sync | bloom | 0.2% | 380 / 973 ms |
| VC+sync | recent200 | 1.9% | 375 / 779 ms |
| DAG | none | 2.2% | 188 / 206 ms |
| DAG | bloom | 17% | 369 / 404 ms |
| DAG | recent200 | 1.3% | 198 / 373 ms |

**Deduplication does not speed up the heal; it roughly doubles the time.** Heal-time waste was only
1.5–2.2% to begin with (the 75–98% figure was steady state). With thousands of events per sync, a 1%
false-positive rate almost certainly withholds a few that are needed, and recovering them costs one
more sync round (200 ms). The recency filter withholds the newest events outright. Practical
setting: use the Bloom filter only while a node is near the frontier, and drop it for large gaps.

## 9. Pruning-window sensitivity: where compaction stops for good (DAG, 20 nodes)

*Historical: age pruning was removed at the reference lock (code at tag `pre-lock`).*
`python -m rfsa_sim.benchmarks.pruning_sweep`.

- **Setup:** chaos network, 300 ops/s for 5 s, three seeds.
- **Baselines:** an unpruned run per seed measures how fast the DAG grows under load (23–25 heights
  per second). It also measures each event's *stability lag*: how far below the frontier it was
  when it finally folded.
- **Sweep:** windows from 2.0 to 8.0 s, plus 0.5x to 1.5x of each seed's largest lag.

| seed | largest stability lag | p99 lag | boundary | compacted at 2.0 / 3.0 / 3.5 s | backlog left below boundary | peak memory below / at or above boundary |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 92 heights (4.0 s) | 81 | dmax_h ≥ 92 | 9% / 59% / 91% | 1,210–1,492 events | 598–675 KB / 519 KB |
| 2 | 100 heights (4.0 s) | 86 | dmax_h ≥ 99 | 10% / 85% / 96% | 1,340–1,482 | 623–663 KB / 505 KB |
| 3 | 102 heights (4.1 s) | 93 | dmax_h ≥ 101 | 14% / 60% / 87% | 1,510–1,526 | 638–708 KB / 567 KB |

- **The boundary is the largest stability lag, to within one height.** Compaction completes 100% if
  the window is at least the largest lag the run produces, and stalls permanently if it is shorter.
  The stall is partial at first: everything that folded before the first pruned-history walk stays
  folded, and nothing folds after it. That gives the 9–96% compaction ramp below the boundary.
- **The tail is what matters.** The p99 lag sits 9–14 heights below the boundary, so a cutoff set
  from it would stall. The rule: retained history must exceed the largest stability lag the system
  will ever see. That lag grows with load, loss and cluster size; it was about 4 s here, and about
  1.5 s at 6 nodes.
- **Age pruning saved no memory at any window.** At or above the boundary it removes nothing that
  stability-based cleanup hadn't already freed: peak memory equals the unpruned run exactly. Below
  the boundary, peak memory is 13–31% higher, because the unstable backlog can no longer be freed.
  In this design an age cutoff is either a no-op or destructive. The safe setting is to prune only
  stable events, which removes the cliff entirely.

## 10. Transport scaling, 40 to 160 nodes (legacy VC, VC+sync, DAG)

`python -m rfsa_sim.benchmarks.scale_transport`. Same workload and network as section 1: 10 writes/s
per node, 3 WAN regions, 10 ms jitter, 1% loss. All 12 runs converged. Memory bytes are estimated
from entry counts: vector-clock entries carry an n-entry clock; DAG entries are events or 16 B
references.

| n | variant | msgs / node / s | KB / node / s | peak memory / node | durable p50 / p99 | to-all p99 | sim CPU |
|---:|---|---:|---:|---:|---:|---:|---:|
| 40 | VC | 1,951 | 665 | 0.6 MB | 163 / 276 ms | 528 ms | 26 s |
| 40 | VC+sync | 1,735 | 655 | 0.9 MB | 101 / 207 ms | 635 ms | 28 s |
| 40 | DAG | 955 | 131 | 0.5 MB | 84 / 101 ms | 416 ms | 3 s |
| 80 | VC | 4,063 | 2,656 | 2.2 MB | 196 / 310 ms | 598 ms | 160 s |
| 80 | VC+sync | 3,513 | 2,585 | 4.3 MB | 138 / 270 ms | 751 ms | 192 s |
| 80 | DAG | 1,937 | 443 | 2.0 MB | 90 / 125 ms | 450 ms | 25 s |
| 120 | VC | 6,174 | 5,966 | 4.9 MB | 211 / 320 ms | 615 ms | 626 s |
| 120 | VC+sync | 5,288 | 5,798 | 9.7 MB | 162 / 300 ms | 767 ms | 990 s |
| 120 | DAG | 2,914 | 975 | 5.1 MB | 94 / 137 ms | 475 ms | 89 s |
| 160 | VC | 8,330 | 10,654 | 9.3 MB | 217 / 326 ms | 656 ms | 2,095 s |
| 160 | VC+sync | 7,073 | 10,311 | 18.9 MB | 187 / 344 ms | 836 ms | 3,683 s |
| 160 | DAG | 3,901 | 1,792 | 9.4 MB | 97 / 144 ms | 492 ms | 233 s |

Growth exponents vs n (per node):

| | messages | bytes | peak memory |
|---|---:|---:|---:|
| VC | n^1.05 | n^2.00 | n^2.03 |
| VC+sync | n^1.01 | n^1.99 | n^2.16 |
| DAG | n^1.01 | n^1.88 | n^2.14 |

- **The DAG's traffic advantage is a constant factor that saturates, not one that keeps growing.**
  Against VC+sync it is 5.0x at 40 nodes, then 5.8x, 5.9x and 5.8x at 80, 120 and 160. Against
  legacy VC: 5.1x, 6.0x, 6.1x, 5.9x. That is larger than the 4.3x measured at 20 nodes, but it
  flattens after about 80 nodes. DAG bytes still grow as n^1.88, nearly quadratic, because frontier
  adverts go to every peer 20 times a second, just as heartbeats and acks did. The adverts are
  smaller than n-entry clocks, but their count is still n² per interval. Breaking the n² needs
  sparser adverts (gossip fan-out, section 5).
- **Messages:** every variant sends O(n) messages per node per second. The DAG sends half as many,
  because one frontier advert replaces a heartbeat event plus an ack vector.
- **Memory:** the DAG holds more *entries*: 9–15x at 40 nodes, 35–71x at 160 (516,160), almost all 16 B
  references in per-peer knowledge sets (n × unstable backlog). In estimated bytes it matches legacy
  VC (9.4 vs 9.3 MB at 160) and is half of VC+sync, which keeps every delivered event until stable.
  All three grow about n², so per-node memory hits trouble at roughly the same scale whichever is
  used.
- **Latency:** the DAG has the lowest durable tail at every size (p99 101–144 ms against 207–344 ms),
  from its extra per-hash repair path (section 7), not from the representation.
- **Simulator CPU:** the DAG ran 9–16x faster in this simulator, mostly because the vector-clock
  path does numpy work per message. That says little about production costs.

## 11. v0.2 replica against Raft under chaos (20 nodes, 1000 ops/s)

`python -m rfsa_sim.benchmarks.jitter_test --nodes 20 --scenarios calm chaos severe --systems raft dag --markdown`
(raw: `results/jitter_v02.json`). `dag` is `core/node.py`, the replica the daemon runs; Raft and
the networks are as in `jitter_test.py`'s docstring. 5 s of Poisson load, then 3 s of calm network.
Chaos: 100 ms mean jitter, 10% loss. Severe: 200 ms mean jitter, 15% loss. Each delay is capped at
500 ms, and the exponential jitter reorders messages.

| scenario | system | durable ops/s | p50 / p99 ms | lost | converged |
|---|---|---:|---:|---:|---|
| calm | Raft | 995 | 23 / 43 | 0 | yes |
| calm | v0.2 | 999 | 10 / 15 | 0 | yes |
| chaos | Raft | 940 | 189 / 1,577 | 0 | yes |
| chaos | v0.2 | 925 | 395 / 538 | 0 | yes |
| severe | Raft | 885 | 395 / 2,248 | 1 | yes |
| severe | v0.2 | 850 | 756 / 1,131 | 0 | yes |

- **Tail:** v0.2's p99 is 2.9x lower under chaos and 2.0x lower under severe, but its **p50 is
  about 2x higher** in both. Under severe its p99 is 1.1 s, so a 700 ms cap does not hold.
- **Not from leader elections:** Raft held one election (at startup) in every run. Its tail comes
  from one leader retransmitting lost AppendEntries on a 50 ms heartbeat. This Raft has no PreVote
  or CheckQuorum and does not batch, so it is a weak baseline, not a production one.
- **Different guarantees:** durable means on a majority. Raft's durable ops are committed in a
  fixed order; v0.2's can still be reordered by events not yet delivered (section 2).
- **Memory:** after the calm 3 s every v0.2 node had folded everything (0 entries held). During
  load the peak was 0.3 MB/node calm and 2.2–2.3 MB/node under chaos/severe. The peak is set by how
  long stability takes under loss, as in section 3, not by a fixed bound. The n·(dmax+1) bound
  belongs to the old poset and does not apply to v0.2. Raft's log (5,010 entries) is never
  truncated, because there are no snapshots.
- 100 nodes was not run: section 10 puts 160 nodes at about 15 CPU-minutes for this much
  simulated time.

### OCC baseline

`--systems occ`: optimistic concurrency over the same Raft log (see `jitter_test.py`'s docstring).
Each op carries the account version it read from its local replica and aborts at apply time if
that version is stale; the client re-reads and retries, up to 20 aborts. 20 nodes, 1000 ops/s, same
networks; `--gate` passed for every run. Raw: `results/jitter_occ_hot.json`, `results/jitter_occ_1000keys.json`.

| keys | scenario | Raft ops/s, p50 / p95 / p99 ms | OCC ops/s, p50 / p95 / p99 ms | v0.2 ops/s, p50 / p95 / p99 ms |
|---:|---|---|---|---|
| 2 | calm | 995, 23 / 35 / 43 | 30, 671 / 2,837 / 3,287 | 999, 10 / 14 / 15 |
| 2 | chaos | 940, 189 / 1,148 / 1,577 | 5, 1,475 / 4,802 / 5,427 | 925, 395 / 500 / 538 |
| 2 | severe | 885, 395 / 1,456 / 2,248 | 3, 2,455 / 6,289 / 6,983 | 850, 756 / 996 / 1,131 |
| 1000 | calm | 1008, 23 / 36 / 43 | 1009, 23 / 40 / 61 | 1010, 10 / 14 / 15 |
| 1000 | chaos | 958, 190 / 1,144 / 1,405 | 931, 223 / 1,518 / 2,468 | 939, 395 / 495 / 532 |
| 1000 | severe | 908, 410 / 1,457 / 2,346 | 535, 1,048 / 3,469 / 4,531 | 871, 737 / 941 / 1,023 |

- **With 2 hot accounts OCC collapses** (5,000 ops, 4,763–4,974 never durable). Each account
  changes every ~2 ms and a follower's copy lags by at least a 50 ms heartbeat, so almost every
  read is stale. This shows the workload, not OCC in general: at 1,000 accounts it matches Raft
  when calm.
- **With low contention OCC is still behind Raft under loss**: each abort costs another full
  commit round trip, so the tail grows (p99 2.5 s chaos, 4.5 s severe) and severe drops to 535 ops/s.
- **v0.2 has the lowest p95 and p99 under loss in every row, but its p50 is about 2x Raft's.** It never aborts:
  conflicting ops are all kept and resolved by the deterministic replay, which is a weaker guarantee
  than OCC's serializable validation (a client's tentative outcome can still change, section 2).

## 12. Real daemons under tc netem (5 nodes, Linux)

`python tests/test_daemon_chaos.py path/to/rfsa-daemon` (CI runs it on Ubuntu with `--secs 3`). Not
the simulator: 5 `rfsa-daemon` processes in a private network namespace, with `tc netem` on its
loopback delaying, reordering and dropping every packet between them. Poisson writes at 200/s for
5 s to random nodes, then netem off. Release build, WSL2 (Ubuntu 24.04) on one machine; two runs.

| netem | durable/s | local ack p99 | durable p50 / p95 / p99 ms | lost | converged | settle after netem off | peak RSS |
|---|---:|---:|---:|---:|---|---:|---:|
| delay 5ms | 185 | 9.6–10.6 ms | 6 / 12 / 14–20 | 0 | yes | 13–15 ms | 3.2 MB |
| delay 100ms ±50ms, loss 10% | 185 | 7.9–8.7 ms | 142–148 / 271–278 / 326–343 | 0 | yes | 121–318 ms | 4.0–4.2 MB |
| delay 200ms ±100ms, loss 15% | 184–185 | 8.2–8.4 ms | 400–402 / 649–684 / 768–869 | 0 | yes | 223–269 ms | 5.5–5.7 MB |

- Every write reached every node with identical balances in every run, through the real kernel
  path, the daemon's own retransmits and syncs, and the WAL.
- Not comparable row for row with section 11: 5 nodes rather than 20, 200 writes/s rather than
  1,000, and netem's jitter is normal around the mean delay, where the simulator adds exponential
  jitter to 5 ms. No Raft runs on real processes here.
- One machine: the daemons share its CPU, and the test client's write rate tops out near 185/s.

## 13. Real daemons at 20, 50 and 100 nodes

`python tests/test_daemon_chaos.py path/to/rfsa-daemon --profiles calm chaos --nodes 20 50 100`.
Same harness as section 12 (release build, WSL2 with 32 cores, one machine), 5 s of Poisson writes
at about 190/s, two runs; ranges cover both. CPU is all daemons together over the load window;
bytes are loopback bytes delivered, per node; UDP drops are the namespace's RcvbufErrors.

| nodes | netem | durable p50 / p95 / p99 ms | lost | converged | settle | CPU cores | ms CPU per node per s | KB/node/s | UDP rcvbuf drops |
|---:|---|---:|---:|---|---:|---:|---:|---:|---:|
| 20 | 5 ms | 6 / 11 / 14 | 0 | yes | 17 ms | 0.36–0.41 | 18–21 | 78 | 0 |
| 50 | 5 ms | 7 / 13 / 16–17 | 0 | yes | 49–51 ms | 1.39–1.46 | 28–29 | 143–144 | 0 |
| 100 | 5 ms | 9 / 16–17 / 20 | 0 | yes | 85–92 ms | 6.15–6.39 | 62–64 | 253–257 | 0 |
| 20 | 100 ±50 ms, 10% loss | 188–191 / 279–289 / 306–317 | 0 | yes | 301–358 ms | 0.47–0.54 | 24–27 | 237–240 | 0 |
| 50 | 100 ±50 ms, 10% loss | 188–189 / 272–273 / 295–296 | 0 | yes | 372–400 ms | 2.40–2.54 | 48–51 | 562–564 | 0 |
| 100 | 100 ±50 ms, 10% loss | 193–195 / 276–282 / 301–303 | 0 | yes | 372–419 ms | 15.9–16.4 | 159–164 | 1,151–1,162 | 0–46 |

- **Correctness held at every size:** every write reached all 100 nodes with identical balances.
- **Latency barely moves with n.** Chaos p99 stays near 300 ms from 20 to 100 nodes. It is set by
  the network delay and loss, not by cluster size, at this write rate.
- **Cost grows faster than n.** Bytes per node grow as about n^0.75 when calm and n^1.0 under chaos.
  Total daemon CPU grows as about n^1.7 calm and n^2.1 under chaos: 16 of 32 cores at 100 nodes under
  chaos, for only 190 writes/s. The write rate is fixed, so this is the per-peer protocol traffic
  (frontier adverts and sync to every other node; section 10), not the workload.
- **First buffer pressure at 100 nodes under chaos:** one run dropped 46 datagrams on full UDP
  receive buffers. Recovered by the protocol, but it is where the default socket buffers stop
  being enough.
- **Limits of this setup.** All daemons share one machine and one loopback, so the 50→100 CPU jump
  (6.6x for 2x nodes) mixes the protocol with scheduler and softirq contention on the host. The test
  client used at most 0.7 of a core, so it was not the bottleneck. 100 nodes was the largest size
  tried. netem's queue limit is raised to 1,000,000 packets. A first sweep with the default 1,000
  failed sends at 20+ nodes under chaos, because one queue carried every daemon's traffic; that
  measured the queue, not the protocol.

## 14. Clock faults: lease reads, ReadIndex and v0.3 (5 nodes, simulator)

`python -m rfsa_sim.benchmarks.clock_chaos` (CI runs `--gate` with seed 1). This asks whether
clock faults break Raft's time-based reads, and whether they break v0.3.

**Setup.**
- **Load:** 5 nodes, 300 writes/s and 300 reads/s for 8 s, then a calm network.
- **The faulty node:** one node gets the fault. For Raft it is the leader when the load starts; v0.3 uses the same index.
- **What a fault does:**
  - A clock fault changes how fast that node's timers run and every time it reads.
  - A pause stops the node and queues everything addressed to it. Its clock either keeps running (SIGSTOP) or freezes (a suspended VM).
  - Isolation cuts the node off from its peers, but clients can still reach it.
- **Raft:** both read modes run PreVote, and followers ignore a RequestVote that arrives within the 500 ms minimum election timeout of hearing from the leader.
  - Lease reads are answered locally for 400 ms of the leader's own clock. When the lease has lapsed, they fall back to ReadIndex.
  - ReadIndex reads wait for a heartbeat round that started after the read arrived.
- **What counts as stale:** a read is stale if it misses a write that committed before the read was issued.
- **v0.3:** eviction is on (`t_evict` 1 s), because it is the only part of v0.3 that reads a clock.
- **Coverage:** seeds 1–6 on two networks: calm, and severe (15% loss). Ranges below are over the seeds; 432 runs in all.
- **v0.3 version:** with the two rejoin fixes described at the end of this section. The numbers before them are given there.

| network | fault | lease Raft: stale reads (seeds with any) | ReadIndex: stale | v0.3: checkpoint backwards | v0.3: lost | v0.3: voided | v0.3: reversed | v0.3: settle ms | v0.3: orphans |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| calm | healthy | 0 (0/6) | 0 | 0 | 0 | 0 | 11–38 | 250 | 0 |
| calm | drift 200 ms/min slow (3,333 ppm) | 0 (0/6) | 0 | 0 | 0 | 0 | 12–29 | 250 | 0 |
| calm | drift 10% slow | 0 (0/6) | 0 | 0 | 0 | 0 | 10–32 | 250 | 0 |
| calm | drift 50% fast | 0 (0/6) | 0 | 0 | 0 | 0 | 13–36 | 250 | 0 |
| calm | isolated 2 s (correct clock or 10% slow) | 0 (0/6) | 0 | 0 | 0 | 105–132 | 11–43 | 250 | 0 |
| calm | isolated 2 s, 30% slow | 0 (0/6) | 0 | 0 | 0 | 105–132 | 14–33 | 250 | 0 |
| calm | isolated 2 s, 50% slow | 0–13 (4/6) | 0 | 0 | 0 | 105–132 | 14–48 | 250 | 0 |
| calm | isolated 2 s, 90% slow | 74–92 (6/6) | 0 | 0 | 0 | 104–132 | 11–45 | 750 | 0 |
| calm | paused 5 s (clock running or frozen) | 0 (0/6) | 0 | 0 | 0 | 51–65 | 10–38 | 250 | 0 |
| calm | paused 5 s frozen, then isolated | 0 (0/6) | 0 | 0 | 0 | 51–65 | 10–40 | 250 | 0 |
| severe | healthy | 0 (0/6) | 0 | 0 | 0 | 0 | 64–148 | 500–750 | 0 |
| severe | drift (200 ms/min, 10% slow, 50% fast) | 0 (0/6) | 0 | 0 | 0 | 0 | 54–161 | 500–750 | 0 |
| severe | isolated 2 s (correct clock to 30% slow) | 0 (0/6) | 0 | 0 | 0 | 108–159 | 61–156 | 500–750 | 0 |
| severe | isolated 2 s, 50% slow | 0 (0/6) | 0 | 0 | 0 | 126–162 | 64–140 | 750–1,000 | 0 |
| severe | isolated 2 s, 90% slow | 0–34 (3/6) | 0 | 0 | 0 | 125–150 | 73–147 | 1,250 | 0 |
| severe | paused 5 s (clock running or frozen) | 0 (0/6) | 0 | 0 | 0 | 268–333 | 61–151 | 500–750 | 0 |
| severe | paused 5 s frozen, then isolated | 0 (0/6) | 0 | 0 | 0 | 325–392 | 63–147 | 500–750 | 0 |

What the columns mean:
- **Settle:** time after the network heals until every replica holds the same events and has folded all of them.
- **Voided:** writes that were acknowledged and then voided by an eviction.
- **Reversed:** tentative `withdraw_if` outcomes that changed later.
- **Orphans:** events still waiting for their parents after settling, re-fetched forever. Nonzero before the second fix below.

**Clock drift alone broke nothing.** The 200 ms per minute drift (3,333 ppm), 10% slow and 50% fast
gave no stale lease reads and left v0.3 unchanged. A lease 20% shorter than the election timeout
absorbs any rate error below 20%; quartz drifts 10–100 ppm.

**Lease reads went stale only past their margin, and only with a partition.** The leader had to be
cut off from its peers and its clock had to run below 0.8 times real time.
- **50% slow:** 0–13 stale reads (4 of 6 seeds).
- **90% slow:** 74–92 stale reads on every seed (calm network).
- **30% slow:** never stale. That is unsafe in theory, but the new leader would have to be elected and commit within the extra 171 ms the lease stretched to.
- **Severe network:** elections are slower, so the window rarely opens (0–34 stale, 3 of 6 seeds).
- **Pauses:** a 5 s pause never caused a stale read, with the clock running or frozen. On resume, the old leader handles the queued messages that carry the new term before it handles a read, so it steps down first.

**ReadIndex never served a stale read** in its 144 runs, because it has no clock in its read
path. This is the fair no-clock baseline: Raft can serve linearizable reads without trusting time,
at the cost of one heartbeat round per batch of reads.

**v0.3 kept its own guarantees under every fault.** Every replica ended equal to the canonical
replay, no write that wasn't voided was lost, and no checkpoint went backwards. Before the rejoin
fixes below, one did, through a defect rather than a clock. That isn't the same promise as linearizable reads. v0.3 never
offers those: tentative outcomes changed 10–166 times per run, under healthy clocks too. "Clocks
can't break v0.3" is true only because v0.3 promises less.

**Clocks still reach v0.3, through its timers.** A node whose clock runs 90% slow advertises its
frontier ten times less often. Finality then settles in 750 ms instead of 250 ms (calm network),
and 1,250 ms instead of 500–750 ms (severe). Eviction is timer-driven as well, but drift never
caused one: only isolation and pauses did.

**The cost v0.3 pays is voided writes.** An isolated or paused node keeps acknowledging writes that
the eviction then voids:
- 104–162 per 2 s isolation;
- 268–392 per 5 s pause, on the severe network. Writes queued during the pause are accepted when the node resumes, before it learns it was voted out.

Raft never acknowledges those writes, because they never commit. A tentative acknowledgement is
within v0.3's stated guarantee, but clients see acknowledged writes vanish.

**Raft's gaps were in availability, not safety.** On the severe network a one-way delay can reach
500 ms, so a round trip can take up to 1 s, which is longer than the 500–1000 ms election timeout. PreVote adds a round, so
elections can fail for seconds. 4 of the 144 severe-network Raft runs left reads unanswered after
20 retries: at most 438 reads, about 6 s without a leader. Clocks play no part; it also happens
with a correct clock.

**Two v0.3 defects found and fixed, both in eviction and rejoin, not caused by clocks.** Both are
fixed in `node.py` and `node.rs`. The contract scenario `rejoin-ahead` reproduces both, so the golden
file now holds the Rust port to the fix.
1. **The checkpoint went backwards on rejoin.** Seed 4, severe network, isolated 2 s, 50% slow:
   - At 3.1 s the faulty node had folded the cluster's first writes.
   - At 5.1 s it rejoined and installed a snapshot from a member that had not folded them yet.
   - For 5 s its "final" checkpoint had lost writes it had already reported as final, until it folded them again.
   - The end state was correct.
   - **Cause:** `install` replaced the checkpoint with the snapshot's, however far the serving member had folded. A member that learns of the eviction just before the node's first message after the heal serves it before it can fold without the node.
   - **Fix:** the ledger records the greatest canonical key it has folded, and a snapshot carries it. A node that has folded further keeps its own checkpoint, and takes only the snapshot's entries past it. It still takes the snapshot's membership, void gaps and votes.
   - **Why not refuse the snapshot:** a refused node would wait for a member to catch up. Under steady load it keeps folding as fast as the members do, so it might never rejoin.
   - **After:** this happened in 1 of the 144 v0.3 runs (the seed 4 run above), which now passes.
2. **Orphaned voided events.** A rejoining node discards its own voided writes that no peer had seen, but some of them had already reached peers.
   - Their children stayed pending on those peers for good, and the peers re-fetched the missing parents every 200 ms: 4–143 orphans per isolation run, and 5,763 fetch requests in one 30 s run.
   - No write that matters depends on them, so state and finality were unaffected. It was a memory and traffic leak.
   - **Fix:** in each compaction, a node drops a pending event once two things hold: it is void under a gap its author has closed by voting back in, and no event here waits for it. It also cancels fetches that only that event wanted.
   - **Why this is safe:** an author that voted back in has replaced its own events with a snapshot, so nothing else will supply those parents. If a live member did deliver the event, its frontier advert brings the event back by sync. A gap still open (the author not yet back) is left alone. Until its author's vote back in arrives, an event past that vote looks void too.
   - **After:** no orphans in any run, and the gate now requires that. On seeds 1 and 4 (48 v0.3 runs):
     - fetch requests fell 13% (89,640 to 78,094), and failed fetches 53% (19,998 to 9,490);
     - events resent by sync rose 1.2%;
     - the total settle time fell from 37.3 s to 24.8 s;
     - no event was dropped more than twice on one node, so there is no drop-and-refetch loop.
   - **Settle after a 5 s pause:** on the severe network it fell from 3,750–4,750 ms to 500–750 ms. Most likely, peers no longer wait out fetch rounds for parents that only the paused node had.
   - **Still open:** an evicted node that never comes back leaves its gap open. Peers keep fetching the parents of the few of its voided events they hold pending.

**Not covered.**
- **HLC and TrueTime systems.** Neither system here compares clock readings across nodes, so a constant offset changes nothing for either. Comparing against Spanner's commit wait would need a transaction model this harness doesn't have.
- **Real-process pauses.** Pauses are simulated; SIGSTOP on real daemons isn't tested.

## 15. Real daemons: latency on a lossy LAN, and a soak dry run (one machine)

**Latency.** `python tests/test_daemon_chaos.py rfsa-daemon --profiles calm lan1 lan5 lan10 lan15 chaos severe --secs 10`.
- **Setup:** release build; 5 daemons in a private network namespace under WSL2, with `tc netem` on its loopback; Poisson writes at about 180/s for 10 s.
- **The `lan` rows:** 1 ms delay and the given loss, as on a LAN or a WireGuard tunnel inside one site.
- **What is timed:** durable is delivered on a majority. Final is the origin's notice that the write folded, which is when `final()` returns.

| netem | durable p50 / p95 / p99 ms | final p50 / p99 ms | lost | settle ms | peak RSS MB | KB/node/s |
|---|---:|---:|---:|---:|---:|---:|
| delay 5 ms | 8 / 21 / 24 | 82 / 116 | 0 | 14 | 3.8 | 55 |
| delay 1 ms, loss 1% | 2 / 17 / 20 | 76 / 203 | 0 | 12 | 3.8 | 49 |
| delay 1 ms, loss 5% | 2 / 18 / 40 | 100 / 369 | 0 | 13 | 4.0 | 52 |
| delay 1 ms, loss 10% | 5 / 34 / 59 | 235 / 665 | 0 | 196 | 4.2 | 61 |
| delay 1 ms, loss 15% | 15 / 150 / 307 | 496 / 1,545 | 0 | 221 | 4.8 | 84 |
| delay 100 ±50 ms, loss 10% | 144 / 282 / 339 | 949 / 2,030 | 0 | 168 | 4.8 | 134 |
| delay 200 ±100 ms, loss 15% | 409 / 640 / 732 | 2,245 / 4,485 | 0 | 205 | 6.2 | 241 |

- **The 700 ms goal (ROADMAP item 5) holds on a LAN up to 5% loss:** p99 to final is 369 ms. Durable p99 stays under 310 ms even at 15% loss.
- **Final latency is what grows with loss.** Folding needs every member's advert to have covered the write, so one lost advert costs a whole heartbeat round (50 ms). That compounds at 10–15% loss: 665 ms and 1.5 s at p99. The WAN-like rows wait on the delay as well.
- **Re-measured after a review.** The first run stopped timing at convergence, before the slowest writes had folded, so the final column left them out. The test now waits for every write's final notice (none went missing). This run is also on the daemon that flushes each write before sending it (README, "Performance"). Runs vary: at 10% loss, p99 to final was 799 ms in the first run and 665 ms here.
- **Cheap levers, unused** because the goal holds where the cluster is meant to run (ROADMAP item 5): advertise right after a local write, a shorter heartbeat on small clusters.
- One machine: the 5 daemons share its CPU, and every row converged with nothing lost.

**Soak dry run.** `python tests/soak.py --local 3 --minutes 6 --rate 50` (ROADMAP item 4), re-run after the review on the fixed daemon and harness.
- **Setup:** 3 release daemons in a private namespace on one machine, with `--evict 1000 --retire 30000`.
- **Faults, one at a time:** loss 1/5/10/15% (netem on loopback); one node partitioned (the daemons' `block` command); `kill -9` then restart, once within `--evict` (the node recovers from its own disk) and once past it (it rejoins by snapshot); `SIGSTOP` for 2.5–7.5 s; one node replaced for good (killed, its data wiped, retired, a fresh node joining at its address).
- **Not run on one machine:** clock steps, a full disk and reboots; they need real hosts.
- **Checks after every fault:** all checkpoints equal; every acknowledged write final or voided; the deposit account adding up; no checkpoint ever going back, sampled every second. Right after the quick restart: the node's checkpoint hasn't gone back, and the writes it last reported final still are.

| | result |
|---|---|
| fault cycles | 4 (39 settle checks) |
| failed checks | 0 |
| lost writes | 0 (none even in the allowed window just before a `kill -9`) |
| voided writes | 56–130 per partition, as expected: written on the cut-off node |
| settle after each fault | 0.5 s (the checker's own pause) |
| final p50 / p99 ms, loss faults | 68–141 / 119–613 |
| final p99 ms, around partition, the long `kill -9` and pause | 920–1,028 |
| final p99 ms, around the quick `kill -9` | 327–563 |
| RSS per node | 4.0–5.3 MB, flat |
| state.json | grows to about 420 KB, then flat: the last 10,000 final outcomes kept for `status` |

**The harness catches what it should.** The same run against the daemon from before the fold markers (PR #10's) fails at the first quick `kill -9`: the restarted node's checkpoint of the deposit account went from 533 back to 0, and the writes it had reported final were tentative again (1,186 failed checks, exit status 1). The first version of the harness passed that daemon: its only `kill -9` held the node down past `--evict`, so it came back by snapshot.

**With 5 nodes** (`--local 5 --minutes 8`), which adds a 2–3 split: 6 fault cycles, 57 checks, 0 failed. Each split voided 65–121 writes (the two cut-off nodes'), with final p99 0.8–1.1 s around it. The daemon from before the eviction fix (ROADMAP item 2) hung on 2 of 6 splits under the same harness: the 3 couldn't vote the 2 out, so nothing was voided and nothing on the 3 became final until the heal (final p50 1.5–1.9 s, p99 3.1–3.6 s around those splits).

**Defects the dry runs found, fixed with this section:**
- **A restarted node took final answers back.** `kill -9` between checkpoints lost its folding progress: it restarted from the last `state.json` (saved every 30 s) and re-folded only once its peers advertised again. The log now records each compaction's progress, `{"folded": key}`, synced before a client can see the answer as final, and a restart replays it. Test: `final_answers_survive_a_crash_before_the_next_checkpoint`.
- **The harness itself:** concurrent requests shared one client connection, the consistency check needed a quiet cut, and `--retire` was shorter than a partition fault. A node cut off longer than `--retire` is retired and never rejoins under its id, by design: keep `--retire` well above the longest outage you expect.
- **Found by an independent review** (ROADMAP item 4 has the full list): failed disk writes could still take a final answer back or diverge a node (the daemon now stops instead), a node's own write could reach its peers but not its log, and four harness checks could pass falsely.
- **Found by the first 5-node runs** (ROADMAP items 2 and 4): two nodes cut off together were never voted out, which stalled finality on the majority side. The harness had five bugs: two runs sharing a machine killed each other's daemons; a heal stopped at the first node that didn't answer; a check took a 2 s timeout per open write on a silent node; a cancelled close crashed it; and the per-second watcher and a check could both count the same final write, so `d` looked short by the writes counted twice.

**Still to do:** the real run, 72 hours each on 3 and then 5 machines (ROADMAP item 4): over WireGuard with clock, disk and reboot faults where there is root, or on a SLURM cluster's CPU nodes without them (`tests/soak_slurm.sh`). This section's numbers come from one machine.

## Summary against the stated goals

| Goal | Result |
|---|---|
| Flat per-node bandwidth as n grows | Not met: messages ~ n, bytes ~ n². Needs gossip and compact clocks. |
| Faster, coordination-free reconciliation than Raft after a split | Met (455 vs 1,005 ms), at a 14.6x traffic burst and 0.9% reversed tentative outcomes. |
| Memory capped at n·(dmax+1) under 30-40% loss | Poset cap met; total footprint flat but about 100x larger; admission control trades writes for memory. |
| Merge cost stays low as conflicts rise | Met: CPU per op flat from 1 to 256 keys; conflicts surface as reversals instead. |
| Less metadata than Dynamo-style vectors | Not met above n = 6 per message; RFSA uses less memory only for large key spaces; clock width grows without bound under churn. |
| O(1) metadata via a parent-hash DAG | Not met: parents grow as n^0.66 (2.3x smaller than clocks at n = 80, about 5x extrapolated to 1,000); removes the churn problem. |
| DAG transport practical (fetch, pruning, healing) | Healing equals vector clocks with the same bulk sync (188 vs 175 ms); DAG keeps a 4.3x traffic advantage. Sync waste (75-98%) is the same for both. Age pruning before stability stalls compaction permanently. |
| Sync deduplication speeds up the heal | Not met: a Bloom filter cuts steady-state sync bytes 60-78%, but doubles heal time (175 to 380 ms) via false-positive re-sync rounds; heal-time waste was only about 2%. |
| A safe pruning window with margin | Boundary found: compaction completes if and only if the window is at least the largest stability lag (about 4 s here, exact to one height); p99 is not enough. Age pruning never saved memory; prune only stable events. |
| DAG traffic advantage grows with density | Not met: about 5.8x over VC+sync from 80 to 160 nodes (5.0x at 40), flat; DAG bytes still about n^1.9 because frontier adverts go all-to-all. |
| v0.2 p99 under 10-15% loss below 700 ms, ahead of Raft | Partly met: 538 ms at 10% loss (Raft 1,577); 1,131 ms at 15% loss (Raft 2,248). p50 is about 2x Raft's. Converged with nothing lost in every run. |
| p99 below 700 ms on a lossy LAN (real daemons, section 15) | Met up to 5% loss: 40 ms durable, 369 ms to final. To final at 10% and 15% loss: 665 ms and 1.5 s. Durable stays under 310 ms. |
| Safety that doesn't depend on clocks (v0.3 vs time-based Raft reads) | Met for v0.3's own, weaker guarantees under every clock fault. But drift alone didn't break lease reads either: it took a partition plus a clock running below 0.8x. ReadIndex Raft is clock-free and was never stale. Found and fixed 2 v0.3 rejoin defects (checkpoint regression, orphaned voided events). |
