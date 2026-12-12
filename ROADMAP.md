# Roadmap: RFSA to production on a small trusted cluster

## The milestone

**Production on a small trusted cluster:** 3–7 nodes on a private network (a LAN, a VPC, or
hosts joined by WireGuard/Tailscale), running for weeks without operator help, with the
guarantees in the README stated honestly to applications.

Decided with the user (2026-10-30):

- **Cluster size:** 3–7 nodes. Larger clusters are a later milestone.
- **Network:** trusted and private. PR #3's HMAC authentication is the in-protocol security; the
  network provides confidentiality.
- **Latency goal (p99 under 700 ms at 15% loss):** soft. Re-measure on real hardware at realistic
  loss before tuning anything.

Starting point: main at `7c1f273` (v0.3), plus PR #3 (HMAC-SHA256 cluster key, CI green, open).

**Sizes:** S is up to 2 days, M about a week, L two weeks or more. Every protocol change is made
in the Python reference (`rfsa_sim/core/node.py`) and the Rust port, with a new contract scenario
in `contract_golden.json`, and the sizes include that work.

## Order of work

| # | Item | Decision | Size | Blocks the milestone? |
|---|---|---|---|---|
| 0 | Merge PR #3 (authentication) | now | — | yes |
| 8 | Seen-id set grows forever | **done**: references carry keys, no id set | M | yes: it fails a multi-day soak |
| 2 | Membership rounds can stall | **mostly done**: dead epochs; a death mid-vote still hangs | M | yes |
| 3 | Departed nodes never leave `peers` | **done**: `--retire MS` | S–M | yes |
| 7 | Answers can change | **done**: `status`, `final()`, feed notices | M | yes |
| 1 | No encryption | **done**: deployment guide (WireGuard), replays checked; native encryption later | S now | no |
| 4 | Never run on real hardware | **fix now**: soak test, the milestone's exit gate | L | yes (it is the gate) |
| 5 | Latency misses its target | **measure in the soak**, tune only if it misses there | S–M | no |
| 6 | All-to-all scaling | **later**: gossip when the target grows past about 20 nodes | L | no |

Items 8, 2, 3 and 7 land before the soak test starts, so the soak tests the code that will ship.
Item 1 is documentation only for this milestone.

---

## 8. The seen-id set only grows (fix now)

**Why it blocks.** Every node keeps `Node::delivered`, a `HashSet<String>` of every event id it has
ever delivered (`rfsa-daemon/src/core/node.rs:202`). It also goes everywhere the node goes:

- every snapshot sent to a joining or rejoining node (`serve`, `node.rs:519`);
- every `state.json` checkpoint, every 30 s (`main.rs:31` already flags this);
- every `state` reply to a client.

An id is 32 hex characters, so about 70 bytes in memory and about 35 bytes of JSON. At 200
writes/s that is 17 million ids a day: roughly **1.2 GB of RAM a day, and about 600 MB added to
every snapshot and checkpoint each day.** A multi-day soak would fail on this alone.

**Done** (the plan below replaced a first attempt that the simulator rejected).

The first approach kept ids for a window and then forgot them. The clock-fault gate (`clock_chaos`)
found four ways it went wrong, all around evicted nodes' voided writes. In each, a node could no
longer tell a parent it had forgotten from one it had never received. Some runs stopped folding,
and in others events waited for a parent forever.

**What shipped: references carry keys.** Each reference to an event carries `[author, seq, height]`
beside its id: the parents inside an event, and the tips in a frontier advert. That is about 12
bytes per reference, and it is not part of the hash, so event ids are unchanged. A reference is
*settled* if its event is void for good, or at or below the checkpoint's greatest key, where
nothing new can be ordered. A settled reference counts as present without being fetched. So:

- the `delivered` set is gone; a node holds no ids beyond its unstable store;
- an arriving event that is itself settled is a duplicate or a no-op, and is dropped;
- snapshots and `state.json` carry no id list;
- void-for-good events leave the store without waiting for stability, but they don't move the
  checkpoint's greatest key, which only stable events may;
- `state` reports `delivered` as a count.

**Checks:**
- `rfsa_sim/tests/test_settled.py`: a minute at 200 writes/s with 5% loss leaves every node with
  an empty store; a late copy of a folded event is dropped; an event citing long-folded parents is
  delivered without fetching them.
- Contract scenario `settle`: late copies of folded events and voided writes, gone once their
  author is back. The golden file matches in Rust. In the other scenarios only the wire bytes
  change, plus one wasted sync that evict-rejoin no longer sends.
- `clock_chaos --gate` passes on seeds 1–6, and `jitter_test --gate` gives the same latencies as
  before.
- **Cost:** no rolling upgrade from v0.3, because the wire format and `state.json` changed.
- **Still to see:** flat RSS and `state.json` size in the soak test (item 4).

## 2. Membership rounds can stall (mostly done)

**Done: dead epochs.** A vote is final, and a change is decided once every member it keeps votes
for it. So an epoch is **dead** once no change can win it any more: every change voted for needs a
member who voted otherwise, and fewer than a quorum of members are left to vote for anything new.

- **Safe.** That condition only grows as votes arrive, and it can't hold for an epoch some node
  decided, since that needs every voter it counted to have voted the same. Every node that sees a
  dead epoch moves to the next one with no change.
- **Live.** A member whose vote wasn't the lowest-id voter's waits 3 adverts before proposing
  again, so the same race doesn't repeat.
- **Fewer races to begin with:**
  - a member seconds an open change it agrees with before proposing its own, including an
    eviction of nodes it also finds silent;
  - it won't second an admission or a return while a member that change needs has gone quiet
    (a quarter of `--evict`);
  - the sponsor admits no one while a member is quiet: evictions first;
  - a member that still hears a node an open eviction names votes for no change. Without that,
    the vote stayed open, and held back folding of that node's events, for good. The clock-fault
    gate hit this.
- **Checks:**
  - contract scenario `stall-revote`: two dead epochs, then the eviction, then the admission.
    Before this change, node 3 was never admitted.
  - `test_membership_races.py`: 20 seeds of random joins, temporary cuts and one permanent
    death under load.
  - `clock_chaos --gate`, seeds 1–6.

**Bugs this turned up, fixed with it:**
- **A rejoining node lost events it had advertised.** Installing a second, older snapshot wiped
  events it had already delivered and advertised, and peers had folded them on the strength of
  that advert, so it could never get them back. It now offers others' events it held again after
  installing.
- **Item 8's settled rule was wrong for returning nodes.** "Nothing new is ordered at or below the
  checkpoint" doesn't hold for a node back from an old snapshot: its first vote sits below
  others' checkpoints. One gate run diverged because of it. References now settle by author: the
  highest seq folded from each author, which is exact because an author's events fold in seq
  order.
- **Voided events left the store too early.** A gone event left before every member knew it was
  gone, and a lagging member then waited for it forever. It now waits until the vote that brought
  its author back has folded.
- **A gap could stay open for good.** When a node's vote to come back arrived in the same batch as
  the votes that evicted it, its void gap never closed, and its later writes stayed void on that
  node: a divergence, found by the gate.
- **The simulator read a message's sender id on arrival, not on sending.** Rust was right.

**Found by an independent review, fixed** (each with a test in `test_membership_races.py`):
- **An evicted node could write in the simulator.** The daemon's ingress refuses writes until a
  node is back in, but the reference didn't. A write made there between asking back in and being
  readmitted sorted below what a member had folded meanwhile, and two members applied a pair of
  withdrawals in opposite orders. The reference now refuses those writes too.
- **A restarted voter forgot its vote.** `my_vote` was saved only with `state.json`, so after a
  `kill -9` between checkpoints the vote came back from the log but the node didn't know it had
  voted. It could then fold past what a returning node hadn't seen, or vote twice. A node's vote
  in an epoch is now taken from its vote event, whenever that is delivered.
- **A snapshot could drop the node's own vote.** A node asking back in installed a snapshot sent
  before its latest vote existed, and discarded the vote. Peers had folded it, so the node
  fetched it for ever and folding stopped on every node. Installing now offers the node's own
  votes again, as it does others' events.
- **Two nodes asking back in at once could kill epochs for good.** Members split between the two
  votes every epoch (2,078 dead epochs in 20 s in one run). After a dead epoch the askers now ask
  again in id order, 3 adverts apart. Contract scenarios `two-rejoin` and `rejoin-own-vote` cover
  both paths in the Rust port.

**Still open: a member dies mid-vote.** It dies after every other member has voted for a change
that needs its vote, so the epoch can't be shown dead. The dead member may even have decided that
change before dying, so the survivors can't safely move on by any rule that only looks at the
votes cast. Membership then stops changing; writes and finality keep working, unless the dead
node's own events are what's waiting. `test_membership_races.py` xfails exactly this case (5 of 20
seeds, with a death in the middle of heavy churn).

The fix is a quorum-based membership protocol, Paxos-style: the proposer fixes the change,
including each evicted node's cut, and a quorum decides it. That replaces the all-members rule.
Size L. It belongs before the soak test only if the soak shows that deaths during membership
changes are realistic for 3–7 nodes; churn is low there, so this stays a known limit for now.

## 3. Departed nodes stay in `peers` (done)

**Done.** With `--retire MS` (it needs `--evict`), a member votes to retire a node that has been out
for that long. It is a membership change like the others, `{"op": "evict", ..., "retire": [j]}`
with `out` unchanged, and members second it.

**What retirement does:**
- the node's void gap closes for good, so everything it wrote past its cut is gone: settled
  everywhere, so pending events stop waiting for parents and fetches stop;
- its address becomes `""` in `peers`, so nothing is sent to it and its messages count as a
  stranger's;
- its id is never reused, but its address is free: a machine there comes back with `--join` as a
  new node.

A node that lost its `--data` must come back the same way, because it would reuse sequence
numbers.

**Checks:**
- Contract scenario `retire`: a write only the dead node had keeps its peers fetching. That stops
  once the node is retired, and nothing more is sent to it. Without `t_retire` the fetches never
  stop.
- Daemon test `dead_node_is_retired_and_its_address_rejoins_as_a_new_node`.

Left out: an operator `retire` command. The timer covers replacing a machine; add the command if an
operator needs to retire a node sooner.

## 7. Answers can change (done: the behaviour stays, the API shows it)

About 0.9% of tentative `withdraw_if` outcomes reverse after a split heals. That's the design's
trade. What was missing is a way for an application to see it.

**What it adds:**
- **Daemon `status`:** `{"cmd":"status","id":...}` returns `{"stage": "tentative" | "final" |
  "voided" | "unknown", "applied": bool}`. Final outcomes are recorded as events fold, for the last
  10,000. Older ids answer `unknown`.
- **Subscribe feed:** adds `{"final": id, "applied"}` as each event folds, and `{"changed": id,
  "applied"}` when a tentative outcome flips (checked at each compaction).
- **Client:** `status(id)`, and `await final(id)`, which returns `applied` once the write is final,
  raises `Voided` if an eviction cancelled it, and times out if a member is unreachable. `write()`
  still returns the id.
- **Applications:** `apply` returning `Err` now also means "had no effect" in `applied`. The bank's
  failed `withdraw_if` and the register's losing `cas` return `Err`; state is unchanged either way.
- **Docs:** the README's "The catch" shows the pattern: act on `final()` for anything you can't
  undo.

**Checks:**
- `status_shows_a_tentative_answer_reversed_after_a_heal`: both sides of a split are told
  "applied", and after the heal exactly one is final.
- The eviction test now checks that a cut-off node's writes say `voided` after it rejoins.
- `test_client.py` covers `final()` for an applied write, a rejected one and an unknown id.

Left out: a write reply carrying the tentative outcome. Computing it means replaying the unstable
ops on every write; `status` does that only when asked.

## 1. No encryption (done for this milestone: documented, not built)

Confidentiality comes from the network. The README's new "Deploying on several computers" section
covers a WireGuard tunnel between the computers, a firewall that opens the RFSA port on the tunnel
only, the daemon flags, key handling and replacing a computer. PR #3's cluster key keeps strangers
from talking to the cluster.

**Replays, checked.** A captured message can be replayed, since there is no nonce or clock in the
tag. By message:
- **events:** named by their hash, so a replay is deduplicated or settled;
- **frontier adverts:** an old one only repeats what that peer did hold;
- **old snapshots:** refused by epoch, or unable to move a checkpoint back;
- **sync requests:** each replay is answered again, costing bandwidth;
- **join requests:** a replayed hello can admit a computer that never shows up, until it is voted
  out.

So replays can't change data, only cost traffic and membership churn. WireGuard rules them out
from outside the tunnel. Recorded in the README's limits.

**Later, if an untrusted network is ever a target:** the Noise protocol (for example `snow`,
pattern `KK`, one static key per node) over the existing UDP and TCP paths. It would replace the
shared cluster key with per-node keys and add replay protection. Size M–L, including key
distribution and rotation.

## 4. Never run on real hardware (soak test, the exit gate)

**Setup.**
- **Hosts:** 3 nodes for the first runs, then 5. Separate physical machines or VMs on separate
  hosts. One more machine runs the load driver and checker, outside the cluster.
- **Network:** a real LAN, with WireGuard between the hosts as in item 1, so the soak tests the
  deployment the README will recommend.
- **Build:** release, `--evict` and `--key-file` on, the bank application. A second run uses `kv`.
- **Load:** a steady 50–200 writes/s across all nodes, `withdraw_if` mixed in, with hourly bursts
  to the throughput limit.
- **Length:** 72 hours per run.

**Faults** (a scripted schedule, one at a time with calm periods between, every one logged with a
timestamp):

| Fault | How |
|---|---|
| loss, delay, reordering | `tc netem` on each host's WireGuard interface: 1%, 5%, then 10% and 15% loss for comparison with RESULTS.md |
| partition | `nft` drop rules: one node isolated; a 2–3 split on 5 nodes |
| crash and restart | `kill -9`, restart from the same `--data` |
| pause | `SIGSTOP` for 5–60 s, then `SIGCONT` (RESULTS.md says this isn't tested on real processes) |
| reboot | power-cycle a host |
| clock | step the clock ±30 s, and slew with `adjtimex` |
| disk full | fill the data volume, then free it |
| replacement | remove one node for good, retire it (item 3), join a fresh one |
| join during evict | join a node while another is being evicted (item 2) |

**Checker** (runs continuously):
- every acknowledged write is recorded with its id; after each calm period, every one that is not
  voided is in every node's checkpoint;
- every node's checkpoint only ever moves forward (sampled each second);
- all nodes report the same state once the network is calm;
- RSS, open files, `state.json` size and per-node bandwidth stay flat over the run;
- latency: tentative ack, durable and final, as p50/p99 at each loss level.

**Build the harness** by extending `tests/test_daemon_chaos.py`: its writer, checker and netem
handling already exist for one host. What's new is running daemons over SSH and adding the fault
schedule. Size L: about a week for the harness, then the 72-hour runs and fixing what they find.

**Done when:** two consecutive 72-hour runs (3 nodes, then 5) finish with zero lost non-voided
writes, no checkpoint going backwards, every node converged after every fault, and flat RSS. The
numbers go into RESULTS.md as section 15.

## 5. Latency misses its target (measure, then decide)

**Decision.** The 700 ms p99 at 15% loss is a soft goal. 15% loss doesn't happen on a healthy LAN.
The soak measures p99 at 1%, 5%, 10% and 15% netem loss on real hosts.

- **If p99 at 5% loss is under 700 ms:** accept and record it. The 2× p50 against Raft is part of
  the design, which waits for frontier adverts from a majority.
- **If not, the cheap levers come first (S each):**
  - send a frontier advert straight after a local write instead of waiting up to `--hb` (50 ms);
  - shorten the fetch grace under loss (RESULTS.md section 7 shows the trade);
  - lower `--hb` on small clusters, where adverts are cheap.

**Done when:** RESULTS.md section 15 has the real-hardware latency table, and the README states the
p99 a deployment can expect.

## 6. All-to-all scaling (later)

**Decision.** Not needed for this milestone. At 20 nodes on real daemons the protocol used 0.4
cores and 78 KB/s per node when calm (RESULTS.md section 13). At 7 nodes it is far less. Gossip
becomes worth building when a target cluster grows past about **20 nodes**. By 100 nodes under chaos
it cost 16 cores for 190 writes/s and overflowed UDP receive buffers.

**Approach, when it is needed:**
- send frontier adverts to a random fan-out of about 8 peers per round instead of all peers;
- run syncs with one peer per round;
- keep event push all-to-all at first, because every node needs every event.

Stability then waits longer to hear from every peer (RESULTS.md section 5's model: about 1.3 s at
50 nodes), so measure finality latency and memory, not only bandwidth. Size L.

**Trigger:** a deployment target above 20 nodes, or the soak showing advert traffic as a real share
of the CPU at 7 nodes.

---

## Known limits accepted for this milestone

These stay as they are and are documented, not fixed:
- one join per epoch;
- `--join` is ignored once `state.json` exists;
- applications are compiled in (`--app`);
- snapshot state is a JSON number array.

None of these matters at 3–7 nodes with rare membership changes and small application state.

## Milestone checklist

- [x] PR #3 merged
- [x] 8: no seen-id set; `settle` scenario
- [x] 2: dead epochs; `stall-revote` scenario (a death mid-vote still hangs: quorum protocol, later)
- [x] 3: retire departed nodes (`--retire`); `retire` scenario
- [x] 7: `status`, change and final events, client `final()`
- [x] 1: README "Deploying" section (WireGuard, what HMAC covers, replays)
- [ ] 4: soak harness; two clean 72-hour runs; RESULTS.md section 15
- [ ] 5: real-hardware latency recorded; tuned only if p99 at 5% loss is over 700 ms
- [ ] README "Current limitations" rewritten against the result
