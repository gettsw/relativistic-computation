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
| 4 | Never run on real hardware | **harness done**, dry run clean; 72-hour runs on real machines to do | L | yes (it is the gate) |
| 5 | Latency misses its target | **done**: 369 ms p99 to final at 5% LAN loss | S–M | no |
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

**Found by the 5-node soak, fixed: two nodes cut off together.** Their last messages arrive a
little apart, so for a moment only one is past `--evict`. Members voted that one out alone, a
change that needs the other's vote, which never came. Membership, and with it finality, stopped
until the cut healed: on 19–25 of 40 seeds in the simulator. A member now waits while another
member is quiet (silent for a quarter of `--evict`), and votes out both once both are silent; it
seconds an eviction only if no quiet member is left to vote. Contract scenario `split-two` and
`test_two_nodes_cut_off_together_are_both_voted_out` cover it. It also clears 3 of the 5 seeds
below that used to hang.

**Still open: a member dies mid-vote.** It dies after every other member has voted for a change
that needs its vote, so the epoch can't be shown dead. The dead member may even have decided that
change before dying, so the survivors can't safely move on by any rule that only looks at the
votes cast. Membership then stops changing; writes and finality keep working, unless the dead
node's own events are what's waiting. `test_membership_races.py` xfails exactly this case (2 of 20
seeds, with a death in the middle of heavy churn; 5 before the fix above).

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

## 4. Never run on real hardware (harness done; the real runs are still to do)

**Done: `tests/soak.py`.** It runs a cluster on 3–5 hosts from a JSON config over SSH, reaching each
daemon's socket through `ssh -L` (the client now takes `tcp:HOST:PORT`).
- **Load:** deposits to a checked account, plus `withdraw_if` on two others.
- **Faults, each logged with a timestamp:** loss of 1, 5, 10 and 15% (netem on the tunnel
  interface); one node partitioned and, with 5 nodes, a 2–3 split (iptables); `kill -9` and
  restart; `SIGSTOP`; a clock step of ±30 s; a full data disk; one node replaced for good (retired,
  then a fresh one joins at its address); a reboot behind `--reboot`. Faults are held for 30–90 s.
- **Checks after every fault:**
  - all checkpoints equal;
  - every acknowledged write final or voided, none lost outside the documented `kill -9` window;
  - the checked account equal to the deposits that took effect;
  - no checkpoint ever going back (sampled every second);
  - RSS, open files, `state.json` size, and time to final from each daemon's own notice.
- **Local mode:** `--local N` runs the same schedule on one Linux machine, in a private network
  namespace. Partitions use the daemons' `block` command; clock, disk and reboot are skipped.
- **Without root** (`"root": false`, or `--slurm`): partitions use `block` and loss the daemons'
  `loss` command (each drops that fraction of incoming peer messages); clock, disk and reboot are
  skipped. `--slurm` runs one daemon per node of a SLURM job, the driver on the first, data in each
  node's `/tmp`; `tests/soak_slurm.sh` is the job script (`compute-long`, 7-day limit, on JARVIS).

**Dry run** (RESULTS.md section 15), re-run after the review's fixes: 4 fault cycles (39 checks), 0
failed checks, 0 lost writes, flat RSS.

**What the dry runs fixed:** a restarted node took final answers back. It lost its folding progress
since the last `state.json`. Fold markers in the event log fix it, with a daemon test.

**What an independent review found, fixed:**
- **The `kill -9` fault couldn't see the bug the fold markers fix.** The node was always down past
  `--evict`, so it came back by snapshot, which hid what its own disk had lost. There are now two
  `kill -9` faults: one back within `--evict`, after which the restarted node's checkpoint and the
  answers it last gave as final are checked straight away, and the long one. Against the daemon
  from before the fold markers, the quick one fails, as it should.
- **Failed disk writes could still take a final answer back, or diverge a node.** With its log
  unwritable, a node kept folding and told clients "final"; and after a snapshot it couldn't save,
  replaying its old log's fold markers folded the wrong history. Now a node with an unwritable log
  neither advertises nor folds, and one whose fold marker or post-snapshot save fails stops (exit
  status 1) before anyone hears. A node that installs a snapshot asks back in at its next advert,
  after the save, so if it stops, its peers still count it out and send it another.
- **A node's own write could reach its peers but not its log** (a `kill -9` before the buffer was
  written). Restarted, it would reuse that write's seq for another one. Own events now reach the OS
  before they are sent; a power cut can still do this (README, "Surviving crashes").
- **Harness checks that could pass falsely:** partitions after a node was replaced named stale ids
  (now the nodes' current ids); a fault that failed to apply went unnoticed (now a failed check);
  the remote partition's revert deleted every iptables rule on the host (now only its own); calls
  to a stopped node stalled the checks for seconds each (now skipped while it is down).
- **Time to final left out the slowest writes** (`test_daemon_chaos.py` stopped at convergence,
  before the last writes folded). It now waits for every notice; section 15's numbers are
  re-measured.

**First smoke run on JARVIS** (3 CPU nodes, 30 minutes): ssh between nodes, the tunnels to each
daemon, the static binary, partitions and a replacement across nodes all worked, and every check of
agreement passed. It found two harness bugs, now fixed: the job ran Python 3.9 (the module didn't
load), where a lock made before the event loop starts breaks on first contention, which silently
killed the load and checkpoint-watching tasks; and through `ssh -L` a reconnect succeeded before the restarted
daemon listened. A harness task that dies is now a failed check, and the job script prefers
`python3.11`. The second smoke run (Python 3.11.10, nodes c032, c035, c037) passed: two fault
cycles, 19 checks, 0 failures, writes at every check (31–47 around the quick `kill -9`, whose hold
is 0.6–1.5 s; about 22,600 around each replacement).

**First 72-hour attempt on JARVIS: both runs invalid.** SLURM put the 3-node and 5-node jobs on
shared nodes (c012–c014), and the harness found its daemons by their binary's path, which both
jobs shared. Each job's `kill -9` killed the other's daemon on c012. The 5-node run then found:
- **the two-node eviction hang** in item 2, now fixed. Its 2-3 split left the 3 members unable to
  vote the 2 out, so nothing became final for the whole split;
- **a heal that stopped at the first node that didn't answer** (the one the other job had
  killed), so the split never healed and every later check failed;
- **checks that took hours:** one 2 s timeout per open write on a node that wasn't answering;
- **a crash after 23 hours:** a timed-out connect cancelled a connection's close, and closing it
  again raised `CancelledError`, which no handler caught. Its cleanup then killed the 3-node
  job's daemons too.

A local 5-node run then found one more harness bug: the per-second watcher and a settle check
could both count the same write as final, so `d` looked 66 short of the deposits counted. The old
daemon under the fixed harness checks out, so no deposit was lost.

Now each run's daemons are matched by their data folder as well, a heal or fault reaches every
node even if one fails, a check skips a node that doesn't answer, connections are dropped without
waiting, one resolving pass runs at a time, and any harness task that ends early is a failed
check. When `d` doesn't add up, the check asks every node about the deposits it counted and
reports any that aren't final everywhere. A local 5-node soak with the split passes: 6 cycles, 57
checks (RESULTS.md section 15).

**Still to do: the real runs.** Two consecutive 72-hour runs, on 3 and then 5 machines, with
`--retire` well above the longest fault (the harness holds faults up to 90 s). Over WireGuard with
root, or on a SLURM cluster's CPU nodes without it (`sbatch -N 3 tests/soak_slurm.sh 72`, then
`-N 5`; no clock, disk or reboot faults there). Their numbers go into RESULTS.md section 15.

## 5. Latency misses its target (done: met on a LAN up to 5% loss)

Measured on real daemons under netem (RESULTS.md section 15), with 5 nodes and a 1 ms delay:

| loss | durable p99 | time to final, p99 |
|---|---|---|
| 5% | 40 ms | 369 ms |
| 10% | 59 ms | 665 ms |
| 15% | 307 ms | 1.5 s |

Per this item's rule, that's accepted and recorded, since p99 at 5% loss is under 700 ms. The
README now states what to expect.

The cheap levers stay unused: advertise right after a local write, and a shorter `--hb`. They
would cut time to final on lossier links, and are worth trying if the real soak shows a site with
loss above 5%.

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
- [x] 4: soak harness, local dry run clean (RESULTS.md section 15)
- [ ] 4: two clean 72-hour runs on real machines
- [x] 5: latency recorded (netem on real daemons); p99 at 5% loss under 700 ms, no tuning needed
- [ ] README "Current limitations" rewritten against the result
