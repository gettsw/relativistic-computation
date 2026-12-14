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

### 10b. Fixed cluster write rate: data vs overhead (DAG, 10 to 160 nodes)

`python -m rfsa_sim.benchmarks.scale_transport --variants dag --nodes 10 20 40 80 160 --total-rate 400`
(raw: `results/scale_transport_total400.json`). Same network as above, but the cluster writes 400/s at
every n (10 per node at 40 nodes) instead of 10/s per node. Every node must receive every write, so
the data each node needs is the same at every n; whatever still grows is protocol overhead. Bytes are
split by message kind. The 40-node row equals section 10's DAG row, as it should.

| n | KB / node / s | event KB | frontier KB | sync reply KB | frontier share | event B / msg | frontier B / msg | peak memory / node | durable p99 |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 10 | 60 | 24 | 26 | 9.7 | 43% | 158 | 148 | 0.13 MB | 157 ms |
| 20 | 112 | 33 | 66 | 12.9 | 59% | 199 | 178 | 0.29 MB | 130 ms |
| 40 | 214 | 41 | 158 | 14.6 | 74% | 245 | 207 | 0.47 MB | 101 ms |
| 80 | 366 | 46 | 307 | 12.8 | 84% | 273 | 199 | 0.67 MB | 93 ms |
| 160 | 822 | 50 | 758 | 13.6 | 92% | 297 | 244 | 1.6 MB | 94 ms |

Growth exponents vs n, with the 10 writes/s per node sweep (same command without `--total-rate`) for
comparison:

| | total bytes | event bytes | frontier bytes | event B / msg | frontier B / msg | peak memory |
|---|---:|---:|---:|---:|---:|---:|
| fixed cluster rate | n^0.92 | n^0.26 | n^1.19 | n^0.23 | n^0.16 | n^0.84 |
| 10 writes/s per node | n^1.72 | n^1.61 | n^1.71 | n^0.58 | n^0.68 | n^2.10 |

- **Per-node bytes ≈ (messages per node) × (bytes per message), and both factors grow with n.** The
  message count grows with the peer count: frontier adverts go to n−1 peers 20 times a second. The
  message size grows with the cluster write rate: frontiers and events carry one reference per
  concurrent head, and more writes in flight means more heads. Section 10's near-n² is the product
  of the two. Holding the cluster rate fixed removes most of the size factor (frontier B/msg n^0.68 to
  n^0.16); gossip fan-out would remove the count factor.
- **With the data held constant, overhead is the whole growth, and it grows about n^1.2.** Event
  traffic (the data) is nearly flat: 158 to 174 event messages per node per second, bytes n^0.26 only
  because events carry more parent references with more authors. Frontier adverts go from 43% to 92%
  of the bytes.
- **Memory follows the same split.** Per-peer knowledge sets are n × the unstable backlog; the backlog
  depends on the cluster rate, so memory drops from n^2.10 to n^0.84.
- **Consequence for the bandwidth goal:** at a fixed write rate per node, every node must take in
  about 10·n events per second, so no transport can give flat per-node bandwidth under full
  replication. The reachable target is bytes ∝ cluster write rate, which needs the advert count to
  stop growing with n (gossip) and their size to stop growing with the write rate.

### 10c. Local regions instead of full replication (DAG, 10 to 160 nodes)

`python -m rfsa_sim.benchmarks.regions` (code and design notes in its docstring). Nodes sit on a
ring and the accounts are split into n regions of 2 accounts. Region g is replicated only by the r
nodes g … g+r−1, so each node hosts r replicas, and each region runs the replica among its r nodes.
Bank operations on different accounts commute, so regions need no order between them. Each node
writes 10/s to accounts of the regions it covers. Network as section 10 (3 WAN regions by
node % 3, so every chain link crosses a WAN boundary). There are **no operations across regions**
yet. Traffic is per node over the 2 s load window; settle is submit to folded at all r replicas,
with a 6 s heal so every write settles. All 42 runs below converged (every replica equals its
region's canonical replay) with no write left unsettled.

Two ways to learn stability inside a region:
- **adverts:** the unchanged replica. Every replica sends its frontier to the r−1 others 20 times a
  second, so a node sends r(r−1) adverts per tick.
- **chain:** no adverts. A region's replicas form a chain along the ring, so every chain link is a
  ring link. Holdings are causally closed, so a replica's holdings are r numbers (highest seq per
  author). The chain passes back the minimum, D, together with each replica's own seq, S, and the
  head forwards both as G and H. An event folds once G says every replica holds it and this
  replica holds everything up to H. A node sends at most one message per tick to each ring
  neighbour: the entries that changed, for all its regions at once, on a reliable in-order stream
  with a cumulative ack. Neighbours also exchange holdings, and a replica that falls behind a
  neighbour asks it for a sync, which replaces the adverts' loss recovery.

  A first version folded on G alone and left a region with one replica's balance wrong. G says
  everyone holds e, but a replica can still lack a lower-sorting event that a peer wrote before it
  saw e. The adverts rule avoids this by walking a peer's tips only once all of them are here; H
  is the chain's version of that guarantee. Over 80 seeds at 10 nodes (r = 3 and 5), folding on G
  alone diverged in 10 (all at r = 3); with H, none did. `test_chain_stability_converges_and_settles_every_write`
  runs two of the failing seeds.

**Flat in n** (raw: `results/regions.json`; 20, 40 and 80 nodes lie on the same lines):

| n | r | stability | KB / node / s | event KB | control KB | peak memory | durable p99 | settle p50 / p99 |
|---:|---:|---|---:|---:|---:|---:|---:|---:|
| 10 | 3 | adverts | 7.4 | 1.9 | 5.1 | 2 KB | 91 ms | 247 / 417 ms |
| 160 | 3 | adverts | 7.5 | 1.9 | 5.2 | 2 KB | 99 ms | 249 / 454 ms |
| 10 | 3 | chain | 3.8 | 1.9 | 1.7 | 3 KB | 102 ms | 520 / 808 ms |
| 160 | 3 | chain | 3.8 | 1.9 | 1.8 | 4 KB | 100 ms | 551 / 806 ms |
| 10 | 5 | adverts | 23.2 | 4.1 | 18.4 | 3 KB | 94 ms | 267 / 468 ms |
| 160 | 5 | adverts | 22.1 | 3.9 | 17.4 | 4 KB | 92 ms | 263 / 459 ms |
| 10 | 5 | chain | 7.2 | 4.0 | 3.0 | 8 KB | 89 ms | 969 / 1,420 ms |
| 160 | 5 | chain | 7.0 | 3.9 | 2.9 | 8 KB | 93 ms | 986 / 1,319 ms |

Every growth exponent vs n is between −0.01 and 0.02 for traffic and settle time (memory up to
n^0.12, at 2–8 KB). Against full replication at the same per-node write rate (section 10b's
comparison sweep, 160 nodes): 3,070 KB/node/s and 9.5 MB become 7.5 KB/node/s and 2 KB at r = 3
with adverts, and 3.8 KB/node/s with the chain. The full-replication figure is a whole-run average,
which includes idle heal time, so the gap over the load window is larger still.

**Growing r at 40 nodes** (`--nodes 40 --r 3 5 7 9 13 17 --stability adverts chain`, raw:
`results/regions_r.json`):

| r | adverts KB / node / s | of which frontier | chain KB / node / s | of which link | event KB (both) | settle p50 adverts / chain | peak memory adverts / chain |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 3 | 7.4 | 5.1 | 3.9 | 1.8 | 1.9 | 253 / 550 ms | 2 / 3 KB |
| 5 | 21.8 | 17.2 | 7.1 | 3.0 | 3.8 | 262 / 981 ms | 3 / 7 KB |
| 7 | 45.2 | 37.7 | 10.4 | 4.0 | 6.1 | 274 / 1,411 ms | 6 / 13 KB |
| 9 | 73.2 | 63.5 | 13.2 | 4.8 | 7.9 | 283 / 1,828 ms | 8 / 19 KB |
| 13 | 156.6 | 141.6 | 18.7 | 5.9 | 12.1 | 296 / 2,661 ms | 11 / 35 KB |
| 17 | 275.0 | 255.2 | 23.4 | 6.8 | 15.9 | 306 / 3,473 ms | 15 / 48 KB |

| growth vs r | bytes | settle p50 | peak memory |
|---|---:|---:|---:|
| adverts | r^2.08 | r^0.11 | r^1.10 |
| chain | r^1.04 | r^1.06 | r^1.56 |

- **Adverts cost r(r−1), the chain costs about r.** Frontier bytes are 0.85–0.94 KB/s per
  region-peer pair, so C(r) ≈ 20·r(r−1)·s_a + λ·(r−1)·s_e with s_a ≈ 44 B and s_e ≈ 100 B. Chain
  control grows only r^0.77 (1.8 to 6.8 KB/s), so from r = 7 on the data itself (λ·(r−1), about
  1 KB/s per extra replica) is most of the chain's traffic: it is near the floor that replication
  sets. At r = 17 the chain sends 12x less than adverts.
- **The chain pays in settle time, about 210 ms per extra replica.** A write settles after D has
  travelled to the head and G back, 2(r−1) hops, each about 105 ms here: 70 ms of WAN, since every
  ring link crosses a WAN boundary in this layout, plus base delay, jitter and up to one 50 ms
  tick. Adverts settle in about the slowest of r arrivals, nearly flat in r. Durable latency (a
  majority holds the write) is the same for both and falls slightly with r. A ring laid out by
  geography would cut most of the 70 ms per hop.
- **Memory follows settle time** (Little's law: what a node holds ≈ write rate × time to settle,
  summed over its r regions). The chain holds writes longer, so its memory grows faster: r^1.56,
  48 KB at r = 17, against r^1.10 for adverts.

**r set by durability** (`--r-auto`, raw: `results/regions_auto.json`): r is the smallest odd r
with n · P(a region loses its majority) ≤ 10⁻⁶ when each node fails with probability 1%. That gives
r = 9 from 10 to 80 nodes and r = 11 at 160, and larger r beyond: 11 at 1,000 nodes, 13 at 10⁴, 15
at 10⁵. Since cost depends on r alone, the r sweep above gives the cost at those sizes.

| n | r | adverts KB / node / s | chain KB / node / s | settle p50 adverts / chain |
|---:|---:|---:|---:|---:|
| 10 | 9 | 76.0 | 13.9 | 279 / 1,738 ms |
| 40 | 9 | 73.2 | 13.2 | 283 / 1,828 ms |
| 80 | 9 | 76.1 | 13.3 | 287 / 1,869 ms |
| 160 | 11 | 111.8 | 15.4 | 288 / 2,267 ms |

- **Total cost is N log N with the chain and N log² N with adverts.** Cost per node depends only on
  r, and r grows as log N to hold the system's failure odds fixed. The chain's cost per node is
  about linear in r, adverts' about quadratic. From 80 to 160 nodes r goes 9 to 11: chain cost
  rises 16% (linear in r predicts 22%), adverts 47% (r(r−1) predicts 53%).
- **What the chain gives up:** settle time grows with r, so with r ∝ log N it grows as log N too
  (1.7 to 2.3 s here), and a failed node stalls stability for every region whose chain passes
  through it until eviction routes around it. That second cost is not measured yet.
- **What this does not show.** With no cross-region operations, flat cost in n is close to
  guaranteed by construction. These runs show that nothing else in the replica (membership, sync,
  compaction) is global, and they set the baseline for operations that cross regions.
- **What regions give up.** Durable means a majority of a region's r replicas, not of all n nodes.
  A global question (total balance) has no single replica that can answer it; it needs a snapshot
  assembled from every region.

### 10d. Stability without a head: the two-way sweep

The chain's head is a special replica: every report passes through it, and every replica waits for
G to come back from it. `--stability sweep` removes it. The minimum and the own seqs travel both
ways along the same links: each replica gets min(top) and S over everyone before it from its
predecessor (L, SL) and over everyone after it from its successor (the chain's D, S), and computes
G = min(L, D) and H = max(SL, S) itself. Every replica runs the same rule and talks only to its two
ring neighbours. Each side's minimum arrives in one message with its seqs, so the chain's safety
argument holds per side. 80 seeds at 10 nodes (r = 3 and 5, including the two seeds that broke the
G-only chain) all converged with nothing unsettled; every run below converged too.

| r (n = 40) | chain KB / node / s | sweep KB / node / s | settle p50 chain / sweep | settle p99 chain / sweep | peak memory chain / sweep |
|---:|---:|---:|---:|---:|---:|
| 3 | 3.9 | 3.8 | 550 / 347 ms | 853 / 544 ms | 3 / 2 KB |
| 5 | 7.1 | 7.0 | 981 / 579 ms | 1,282 / 838 ms | 7 / 5 KB |
| 9 | 13.2 | 13.5 | 1,828 / 1,023 ms | 2,171 / 1,339 ms | 19 / 14 KB |
| 17 | 23.4 | 24.7 | 3,473 / 1,868 ms | 3,783 / 2,166 ms | 48 / 37 KB |

- **Settle time halves:** about 105 ms per extra replica instead of 210 (sweep r^0.97). A write is
  folded everywhere once the reports from both ends of the region have crossed it, r−1 hops,
  instead of reaching the head and coming back, 2(r−1).
- **Bytes are the same, within 5%** (r^1.09 vs r^1.04): L and SL change a little more often than
  the head's G and H, so link bytes are 8.1 instead of 6.8 KB/s at r = 17.
- **Memory falls with settle time** (37 instead of 48 KB at r = 17), as Little's law predicts.
- **Flat in n** (raw: `results/regions_sweep_n.json`): 3.7 KB/node/s and 347 ms p50 at r = 3 from
  10 to 160 nodes; with r from durability (`results/regions_auto.json`) 13.7 KB/s and 1.05 s at 80
  nodes, 16.1 KB/s and 1.26 s at 160 (chain: 15.4 KB/s and 2.27 s).
- **Settle is still linear in r.** With nearest-neighbour links only, a report needs r−1 hops to
  cross the region, so r−1 is the floor for any structure on these links. Settle time in log r
  without a special replica needs longer links (recursive doubling: distances 1, 2, 4, …) at about
  log r times the bytes. Not built. A failed middle replica still stalls the region until eviction,
  as for the chain; not measured.

### 10e. Placement: order each region's replicas by zone

In the layouts above, WAN zone = ring position % 3, so every ring link crosses a WAN boundary: the
worst case for the chain and the sweep, whose reports move only along ring links. `--layout zoned`
gives zones in blocks of consecutive positions. It uses the fewest blocks (so the fewest zone
crossings along a region's path) for which the regions are spread as well as on the ring: no more
regions with a majority in one zone, and no region with more replicas in one zone than the ring's
worst. That keeps what a zone outage costs unchanged. A first version checked only the worst
region; at r = 3 it put 2 of 3 replicas of most regions in one zone, which showed up as a 24 ms
durable p50. At r = 3 nothing better than the ring is possible (3 replicas in 3 zones), so zoned
equals ring there. Raw: `results/regions_layout.json`, `results/regions_layout_auto.json`.

| r (n = 40) | WAN hops per region path, ring / zoned | sweep settle p50, ring / zoned | chain settle p50, ring / zoned | sweep memory, ring / zoned |
|---:|---:|---:|---:|---:|
| 5 | 3.9 / 2.1 | 579 / 447 ms | 981 / 715 ms | 5 / 4 KB |
| 9 | 7.8 / 2.4 | 1,023 / 660 ms | 1,828 / 1,133 ms | 14 / 10 KB |
| 13 | 11.7 / 2.7 | 1,463 / 865 ms | 2,661 / 1,440 ms | 23 / 17 KB |
| 17 | 15.6 / 2.4 | 1,868 / 1,054 ms | 3,473 / 1,800 ms | 37 / 25 KB |

- **Settle time falls 1.8x at r = 17, with no change in bytes** (sweep 23.8 KB/node/s against
  24.7) and the same durable latency (78 ms p50). Adverts barely change (306 to 301 ms): they go
  direct, so they cross zones either way.
- **With r from durability:** 160 nodes, r = 11, the sweep settles in 733 ms p50 against 1,255 ms on
  the ring and 2,267 ms for the ring chain. It is still flat in n (636 to 733 ms from 10 to 160
  nodes).
- **The tick is now the main cost.** Fitting settle ≈ c + 16 hops + w × WAN hops to the two r = 17
  sweep rows gives w ≈ 62 ms per WAN crossing and about 55 ms for every other hop. Base delay and
  jitter are about 15 ms of that; most of the rest is waiting for the next 50 ms tick, at both the
  link and the compaction. I had predicted 35 ms per local hop and 0.7 s at r = 17. Forwarding a
  changed minimum at once, instead of on the next tick, is the next lever. Not built.
- **Settle time still grows with r** (r^0.65 here, since most of the added hops are local); it
  stays linear in the number of hops.
- 80 zoned runs (chain and sweep, 10 nodes r = 5 and 20 nodes r = 7, 20 seeds each) all converged
  with nothing unsettled.

### 10f. Transfers across regions

`--cross f` turns a share f of the writes into transfers to an account in another region, chosen
uniformly, so almost always far away on the ring. A transfer runs in two steps:
- **Debit:** a withdraw_if in the source region, carrying the destination. Whether it goes through
  is final once it folds there; before that, an event that sorts earlier could still change the
  balance it sees.
- **Credit:** the replica that wrote the debit, on folding it, sends a deposit to one replica of
  the destination region, retrying until acked. That replica emits it once.

A deposit cannot fail, so the two regions never coordinate: no locks, no two-phase commit, no
global order. The price is money in flight, held by neither region, from the debit's fold until
the credit lands. Transfer amounts go up to 400 (other writes up to 60), so 8–10% of debits are
rejected for funds and the no-credit path runs too.

**Checks.** On top of every replica matching its region's replay, `converged` now requires that
the credits across all regions are exactly the debits that went through in the canonical replay,
each once. Two broken variants fail this check on every seed tried: crediting regardless of the
outcome, and every replica crediting with no dedupe. Over 80 runs with f = 0.5 (sweep on both
layouts, chain, adverts; 20 seeds each; 7,780 transfers, 580 rejected), every run passed.

**Cost is flat in n.** Sweep, zoned layout, r = 9, 6 seeds per cell. Rates are over the last 1 s of
load (`--skip 1000`), once credits have started; raw: `results/regions_cross_n.json`.

| n | KB / node / s, f = 0 | KB / node / s, f = 0.5 | transfer: credit durable p50 | transfer: credit settled p50 / p99 |
|---:|---:|---:|---:|---:|
| 10 | 13.0 | 19.6 | 655 ms | 1,210 / 1,641 ms |
| 20 | 13.3 | 19.4 | 654 ms | 1,202 / 1,608 ms |
| 40 | 13.3 | 19.6 | 655 ms | 1,218 / 1,625 ms |
| 80 | 13.2 | 19.8 | 641 ms | 1,180 / 1,581 ms |
| 160 | 13.4 | 20.0 | 644 ms | 1,187 / 1,618 ms |

A single seed showed f = 0.5 cost creeping up with n (17.2 to 20.4 KB/s from 10 to 80 nodes). It
was noise: a small cluster has only about 100 writes in the 1 s window (sd 1.7 KB/s at 10 nodes).

**Cost grows linearly in f** (40 nodes, r = 9, one seed; raw: `results/regions_cross.json`):

| f | sweep KB / node / s | adverts KB / node / s |
|---:|---:|---:|
| 0 | 13.1 | 79.9 |
| 0.1 | 15.1 | 82.5 |
| 0.25 | 17.3 | 86.6 |
| 0.5 | 18.8 | 92.0 |
| 1.0 | 25.5 | 101.8 |

- **A transfer costs one extra write plus two small messages.** The credit is an ordinary write
  in the destination region, so writes per node become λ(1 + f): event bytes rise 7.7 to 15.8 KB/s
  from f = 0 to 1, and link bytes rise with them. The transfer message and its ack add 0.4 KB/s at
  f = 0.5, whatever the distance. Nothing a transfer does depends on n or on how far apart the
  regions are, so total cost stays N log N.
- **A transfer takes two settles.** The credit is durable at the destination about 650 ms after
  the debit was submitted (the debit's settle plus one hop) and settled there after about 1.2 s.
  Settle time inside regions is unchanged (about 640 ms).

**What this does not cover.**
- **Operations that need several regions at once,** such as a condition on two accounts in
  different regions, or an invariant across them. These need real coordination (escrow or
  two-phase commit). Not built.
- **Global reads.** A total over all accounts read mid-run misses the money in flight. A
  consistent snapshot has to count the transfers sent but not yet credited (Chandy–Lamport's
  channel state) (step 3).
- **Failure of the debit's author.** Only the replica that wrote the debit sends the credit; if
  it dies after folding, the credit is never sent. Every replica of the source region folds the
  debit, so any of them could send it after a timeout, and the destination's dedupe already makes
  that safe. Not built; failures are not modelled here.
- **Memory for dedupe.** The receiving replica remembers every transfer it has credited. A real
  node could forget one once the source region has folded past the ack.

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
