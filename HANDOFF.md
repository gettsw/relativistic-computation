# Handoff: RFSA toward production on a small trusted cluster

## State

- `ROADMAP.md` is the plan: 3–7 nodes on a trusted private network. Its checklist says what is done.
- **On main:**
  - v0.3, the pluggable state machine;
  - cluster-key authentication (PR #3);
  - the roadmap (PR #4);
  - item 8, references that carry keys (PR #5).
- **Open, stacked:** each PR is based on the one before. Merge them in order; each one's base then becomes `main`.

| PR | Branch | Item |
|---|---|---|
| #7 | `claude/bold-gagarin-688efb` | 2: dead epochs end stalled membership rounds, plus five rejoin and settle fixes the tests turned up, and three a review found |
| #8 | `claude/item3-retire` | 3: `--retire MS` retires departed nodes |
| #9 | `claude/item7-finality` | 7: `status`, `final()`, feed notices |
| #10 | `claude/item1-deploy` | 1: README deployment guide (WireGuard); replays analysed |
| #11 | `claude/item4-soak` | 4 and 5: soak harness (`tests/soak.py`, with `--slurm`), fold markers in the event log, stopping on failed disk writes, LAN latency profiles, RESULTS.md section 15 |

- **Reviewed:** an independent review of #7 and #11 found 3 protocol bugs, 2 daemon bugs and 4 harness false passes. All are fixed on these branches, each with a test (ROADMAP items 2 and 4 list them). Each fix to #7 was merged forward into #8 to #11.
- **Not done:**
  - the 72-hour soak runs on 3 and then 5 real machines. These are item 4's exit gate; the harness and a clean local dry run are done. JARVIS (Stevens SLURM cluster) CPU nodes fit: `tests/soak_slurm.sh`, no root there, so no clock, disk or reboot faults. The first attempt there was invalid (the two jobs shared nodes and killed each other's daemons) but found the two-node eviction hang, now fixed (ROADMAP items 2 and 4).
  - item 6 (gossip), deferred by decision.
  - item 2 still has one known hang: a member that dies mid-vote (ROADMAP item 2).
- Every check below passed on the last run of each branch.

## Layout

- `rfsa_sim/core/node.py`: the Python reference replica. Its docstring is the protocol spec.
- `rfsa_sim/contract.py` and `contract_golden.json`: scripted scenarios. The Rust port must reproduce the golden file byte for byte. The scenarios are conflict, lost-parent, partition-heal, evict-rejoin, rejoin-ahead, settle, stall-revote, retire, two-rejoin, rejoin-own-vote and join.
- `rfsa-daemon/`: the Rust daemon.
  - `src/sm.rs`: the `StateMachine` trait, the interface an application implements.
  - `src/core/node.rs`: a port of `node.py`, generic over the state machine. It also holds `status` and the feed notices, which are daemon-only.
  - `src/core/ledger.rs`: the state machine's checkpoint plus the unstable operations, replayed in canonical order. It keeps the last 10,000 final outcomes.
  - `src/apps/bank.rs`, `src/apps/kv.rs`: the two applications.
  - `src/net.rs`: UDP, plus TCP for snapshots, sealed with the cluster key.
  - `src/wal.rs`: the event log, with events plus fold markers.
  - `src/main.rs`: command-line flags, `state.json`, and the local socket ingress.
- `rfsa-client/`: the Python client (`status`, `final`, and `tcp:HOST:PORT` paths) and `test_client.py`.
- `tests/`: tests that start real daemons.
  - `test_daemon_partition.py`.
  - `test_daemon_chaos.py`: netem; Linux only, runs in a user namespace. `--profiles lan1 lan5 lan10 lan15` give the LAN latency rows.
  - `soak.py`: the soak harness. It runs over SSH on 3–5 hosts, `--slurm` on a SLURM job's nodes, or `--local N` on one Linux machine.
  - `soak_slurm.sh`: the SLURM job script (`sbatch -N 3 tests/soak_slurm.sh 72`).
- `rfsa_sim/benchmarks/RESULTS.md`: every measured number, with its caveats. Section 15 is real daemons on a lossy LAN plus the soak dry run.
- `rfsa_sim/benchmarks/clock_chaos.py`: clock faults, pauses and isolation (section 14). CI runs `--gate`; run seeds 1–6 locally after protocol changes.
- Simulator tests worth knowing: `test_settled.py` (no id set kept), and `test_membership_races.py` (20 seeds, xfails only the known hang, plus the review's three races).

## How to verify

```bash
python -m rfsa_sim.contract
```
```bash
python -m pytest rfsa_sim/tests -q
```
```bash
cd rfsa-daemon && cargo test --locked
```
```bash
python tests/test_daemon_chaos.py rfsa-daemon/target/debug/rfsa-daemon --secs 3
```
```bash
python -m rfsa_sim.benchmarks.clock_chaos --gate
```
```bash
python tests/soak.py --local 3 --minutes 4 --rate 50 --daemon rfsa-daemon/target/release/rfsa-daemon
```

Environment notes for this Windows machine:
- On Windows, cargo needs `~/.cargo/bin` added to `PATH`.
- The netem test and the soak harness run only under WSL. The distribution is named `Ubuntu`: `wsl -d Ubuntu`.
  - Build there with `CARGO_TARGET_DIR=$HOME/rfsa-target-b`.
  - Call WSL from Bash with single quotes. In PowerShell, `$HOME` gets expanded on the Windows side.
- Write patch scripts to files, not heredocs. Heredocs here mangle `\n` and `\\` inside Python strings, and an unbalanced quote breaks them outright.
- `pkill -f soak.py` from inside `bash -lc` kills that shell too. Match on `python3 tests/soak.py`.
- `$?` doesn't survive `wsl -d Ubuntu -- bash -lc '...'` from here (it reads 0 or empty). Test success with `&& echo pass || echo fail`, or run a script file.
- The static JARVIS build: `rustup target add x86_64-unknown-linux-musl` (done in WSL), then `cargo build --release --target x86_64-unknown-linux-musl`.

## Design decisions to keep

- **References carry keys.** Every reference to an event carries `[author, seq, height]` beside its id: the parents inside an event, and the tips in a frontier advert. It is not hashed; the cluster key covers it in transit.
  - A reference is *settled* if its seq is at or below the highest seq folded from that author, or it is void for good (gone). A settled reference counts as present.
  - Nodes keep no ids beyond their store.
  - Settle by author, not by the checkpoint key: a node back from an old snapshot writes new events below other nodes' checkpoint key.
- **Gone events** don't hold folding up and don't move the checkpoint key. They stay stored until the vote that brought their author back has folded, or the vote that retired it.
- **Membership changes are DAG events.** A vote is `{"op":"evict","epoch":k,"out":[[j,seq],...]}`, with optional `"add":[addr,...]` and `"retire":[j,...]`. Both keys are omitted when empty, so older event ids stay unchanged.
- **Decision rule.** A change is decided when every member that stays votes for the same `(out, add, retire)`, and those members are at least a majority of the current members.
- **Dead epochs.** An epoch dies once no change can win it: every change voted for needs a member who voted otherwise, and fewer than a quorum of members are left to vote.
  - Votes are final, so dead is monotone and can't hold for an epoch some node decided.
  - Every node moves on with no change. A member whose vote wasn't the lowest-id voter's defers 3 adverts.
  - Members second before proposing. A member that still hears a node an open eviction names votes for no change.
- **Joining.** The lowest-id member sponsors a join, the others second it, and it admits no one while a member is quiet.
  - Each new address is appended to `peers`, so the newcomer gets the same id on every node.
  - A rejoining node re-offers events it held that the snapshot lacked (others', and its own votes), and records its own cut-off writes as voided.
  - It asks back in at its next advert, after the daemon has saved the snapshot: once members count it in, they won't send another.
  - An evicted node refuses writes until it is back in (in the reference too), so its next write descends from every staying member's vote.
- **A node's vote in an epoch is its vote event**, taken on delivery, also when replayed after a restart: it never votes twice, and keeps holding back what the returning node hasn't seen.
- **Askers take turns.** After a dead epoch, nodes asking back in ask again in id order, 3 adverts apart.
- **Evict together.** A member doesn't vote, or second a vote, to evict while another member it would still need is quiet (silent a quarter of `--evict`). Two nodes lost at once are voted out together; voting one out alone needed the other's vote, which never came.
- **Retiring.** A retired node's void gap closes for good, and its `peers` entry becomes `""`. Its address can come back only by `--join`, as a new id.
- **Final answers survive a crash.** After each compaction that folds anything, the event log gets `{"folded": key}` and is synced before a client can see the outcome. On replay the markers re-fold.
- **Stop rather than take an answer back.** With its log unwritable a node neither advertises nor folds. If a fold marker or the save after a snapshot fails, it exits with status 1 before anything goes out (the runtime is single-threaded, so nothing reaches a client until the loop yields).
- **Own events reach the OS before peers.** A kill -9 can't make a node forget an event its peers have (it would reuse that seq). A power cut still can: README, "Surviving crashes". This costs 14–26% of single-node write throughput.
- **Every peer message is sealed** (`net.rs`): a 32-byte HMAC-SHA256 tag under the cluster key, over the sender's address and the JSON, checked before parsing.
- **`apply` returning Err is a no-op, not a failure.** It is also how `applied: false` is reported. The bank's failed `withdraw_if` and the register's losing `cas` return Err.
- **`deliver` counts votes first**, before delivering an event whose author is unknown.
- **`"op": "evict"` is reserved** for votes.
- **`wire_size` exists for the golden file.**

## Known limits (in the README and RESULTS.md)

- **Weaker guarantee:** about 0.9% of tentative outcomes are reversed after a heal. `status` and `final()` show it.
- **Latency:** time to final p99 is 369 ms at 5% LAN loss, 0.7 s at 10% and 1.5 s at 15%. Typical durable latency is still about 2x Raft's p50 under WAN-like loss.
- **After a power cut or kernel crash,** a node may have sent writes its disk lost. Wipe its `--data` and `--join` it as a new node.
- **Membership:**
  - one join per epoch;
  - a member dying mid-vote can hang membership changes (ROADMAP item 2; the fix is a quorum protocol);
  - `--join` is ignored once `state.json` exists;
  - a node that loses `--data` must rejoin with `--join` as a new node.
- **Cost grows faster than node count** (all-to-all adverts); fine at 3–7 nodes (ROADMAP item 6).
- **Peer traffic is authenticated, not encrypted.** Replays can't change data, but they cost bandwidth and can admit a ghost node until it is voted out. Run over WireGuard (README, "Deploying on several computers").
- **The set of delivered ids grows forever.** A per-author seq watermark would catch late duplicates, but parents and frontier tips are bare hashes checked against this set (`node.rs` on_event, deliver, on_frontier), so forgetting an id needs parents to carry (author, seq): a wire and id change, and a new golden file. `--max-unstable N` (refuse client writes while N events aren't final) bounds the backlog that a stall builds up, not this set.
- **No rolling upgrades** from v0.3: the wire format and `state.json` changed.
- **Applications are compiled in. Snapshot state is a JSON number array** on the wire.

## Suggested next steps

1. **Merge PRs #7–#11 in order.**
2. **Run the soak on real machines:** 72 hours on 3 hosts, then 72 on 5. On JARVIS: a 30-minute smoke run on `compute-short` first (`sbatch -N 3 -p compute-short -t 00:50:00 tests/soak_slurm.sh 0.5`), then `sbatch -N 3 tests/soak_slurm.sh 72` and `-N 5`. Elsewhere with root, over WireGuard, `tests/soak.py --config`. Record the numbers in RESULTS.md section 15. This is the milestone's exit gate.
3. **If membership churn is realistic, a quorum-based membership protocol** (ROADMAP item 2's open case).
4. **Gossip,** only if a target grows past about 20 nodes (ROADMAP item 6).
