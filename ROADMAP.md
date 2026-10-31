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
| 2 | Membership rounds can stall | **fix now** | M | yes |
| 3 | Departed nodes never leave `peers` | **fix the leak now**, keep the entry | S–M | yes |
| 7 | Answers can change | **fix now** (client API), accept the behaviour | M | yes |
| 1 | No encryption | **accept** on a trusted net, document it; native encryption later | S now | no |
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

## 2. Membership rounds can stall (fix now)

**Why it blocks.** If one member votes to add a node and another votes to evict one in the same
epoch, neither change can be decided (every staying member must vote the same `(out, add)`), and
no later change can happen either. Writes keep working, but with `--evict` on, a node that dies
afterwards can never be voted out, so finality stops and memory grows until it returns. On a
3–7 node cluster an operator adding a node while another flaps is a realistic way to get there.

**Approach.** Votes are DAG events, so every node sees the same votes in the same canonical
order. Use that, rather than a timer:

- A member's **latest vote in an epoch replaces its earlier ones.** The decision rule is unchanged
  and is applied to latest votes.
- When a member sees a vote in its epoch for a different change, it **re-votes for the proposal of
  the lowest-id member that has voted** in that epoch. A member votes again only when that
  lowest-id voter changes, so each member re-votes at most n−1 times per epoch, and all members
  converge once they have seen the same votes.
- The change that lost is not lost: whoever proposed it proposes it again in the next epoch (an
  evict is re-proposed while the node stays silent; a join stays queued with its sponsor).
- **Safety argument to write down and check:** two decisions in one epoch still need a majority of
  the same member set, so they share a voter, and a voter's latest vote is one vote. Deciding on
  the canonical order means every node decides the same thing at the same point.

HANDOFF.md suggested a timeout instead. The re-vote rule above needs no clock, which matches the
rest of the design (RESULTS.md section 14). If the simulator shows it flapping, fall back to the
timeout.

**Done when:**
- a contract scenario (`stall-revote`) has one member vote add and another vote evict in the same
  epoch, and both changes are decided, in two consecutive epochs, on every node;
- a randomized simulator test (many seeds, random joins, evictions and partitions) never leaves an
  epoch undecided for more than a few heartbeats after the network is calm;
- README's "that round stalls" sentence is deleted.

## 3. Departed nodes stay in `peers` (fix the leak, keep the entry)

**Decision.** Keep the entry. Ids are indices into `peers`, so removing one would renumber every
later node. A departed node's entry costs a few dozen bytes, which is nothing at 3–7 nodes with
rare churn. What must go is the **work** a departed node causes:

- peers keep fetching the parents of its voided events they hold pending, forever (RESULTS.md
  section 14, "Still open");
- its per-peer knowledge set, and whatever is still sent to its address.

**Approach.** Add a **retired** state, reached by a membership vote like eviction: either a
`retire` command from an operator, or automatically once a node has been out for `--retire MS`
(default off). On retirement, members drop that author's pending voided events, cancel their
fetches, free its per-peer state and stop sending to its address. A retired address can rejoin only
with `--join`, as a new id. That makes the existing pending-voided-event cleanup unconditional for
retired authors, which avoids the case it was careful about: an author that came back but whose vote
has not arrived yet.

**Done when:**
- a contract scenario (`retire`) evicts a node that never returns, retires it, and shows no pending
  events and no fetches for it afterwards;
- the soak test (item 4) includes one node replaced for good, and fetch traffic returns to its
  baseline afterwards.

## 7. Answers can change (accept the behaviour, fix the API)

**Decision.** About 0.9% of tentative `withdraw_if` outcomes reverse after a split heals. That is
the design's trade, not a bug (README, "The catch"). What is missing is a way for an application to
**see** it. Today a write returns only `{"id": ...}`, and the client offers no way to ask what
became of that id.

**Approach.**
- **Daemon:** a `status` command, `{"cmd":"status","id":...}`, returns
  `{"stage": "tentative" | "final" | "voided" | "unknown", "applied": true|false}`. `applied` is
  whether the application's `apply` succeeded in the canonical replay. The final outcome is recorded
  when the event folds and kept for the same window as item 8's ids. After that, `unknown` with a
  hint that the id is older than the window.
- **Subscribe feed:** emits `{"changed": id, "applied": ...}` when a tentative outcome flips, and
  `{"final": id, "applied": ...}` when it folds.
- **Client:** `write()` returns a handle with `.tentative` (the immediate answer) and
  `await handle.final()`. `final()` resolves once the write folds and raises `Voided` if an eviction
  voided it.
- **Guidance in the README:** acknowledge a user-visible action on `tentative` only if it can be
  undone; wait for `final()` for anything irreversible (money leaving the system). On 3–7 nodes in a
  calm network, `final` arrives in about one heartbeat round plus the network round trip, so roughly
  50–100 ms; the soak test measures it.

**Done when:** client tests cover `final()` for an applied write, a write whose outcome reverses
across a partition, and a voided write; the bank example in the README uses `final()`.

## 1. No encryption (accept on a trusted network)

**Decision.** For this milestone, confidentiality comes from the network: deploy on a private
LAN or VPC, or join hosts with WireGuard. PR #3's cluster-key HMAC keeps a stranger on that network
from injecting or altering events. Native encryption is not built now.

**Work now (S):** a "Deploying" section in the README that states the requirement, gives a
WireGuard example for the soak hosts, and says what HMAC does and doesn't cover. It authenticates;
it doesn't hide data or stop replays of old messages. Check whether a replayed message can do harm
beyond what the protocol already deduplicates, and record the answer.

**Later, if an untrusted network is ever a target:** use the Noise protocol (for example `snow`,
pattern `KK` with a static key per node) over the existing UDP and TCP paths. Noise suits UDP better
than DTLS and replaces the shared cluster key with per-node keys. Size M–L, including key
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
- [ ] 2: stall-free membership; `stall-revote` scenario
- [ ] 3: retire departed nodes; `retire` scenario
- [ ] 7: `status`, change and final events, client `final()`
- [ ] 1: README "Deploying" section (WireGuard, what HMAC covers)
- [ ] 4: soak harness; two clean 72-hour runs; RESULTS.md section 15
- [ ] 5: real-hardware latency recorded; tuned only if p99 at 5% loss is over 700 ms
- [ ] README "Current limitations" rewritten against the result
