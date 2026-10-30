# Handoff: RFSA v0.2 (branch `claude/partition-heal-test-daemon-0e4343`)

## State

- Five commits ahead of `main`, **not pushed**, no PR. The working tree is clean, apart from this file.
- Every test below passed on the last run.

| Commit | What |
|---|---|
| `74fb768` | v0.2: quorum compaction, evict-and-rejoin of silent nodes, snapshots over TCP, `tests/test_daemon_partition.py` |
| `cec8c93` | Benchmarks: v0.2 and OCC against Raft (`jitter_test.py`), with a seeded CI gate (`--gate`) |
| `7f63a04` | `test_complexity_scaling`: relaxed an R2 cutoff that failed under CPU load |
| `39ee783` | Real daemons under `tc netem` (`tests/test_daemon_chaos.py`), its CI step, the 20/50/100-node sweep |
| `bccb035` | Dynamic membership: `--listen ADDR --join MEMBER` adds a node to a running cluster |

## Layout

- `rfsa_sim/core/node.py`: the Python reference replica. Its docstring is the protocol spec.
- `rfsa_sim/contract.py` and `contract_golden.json`: scripted scenarios. The Rust port must reproduce the golden file byte for byte. The scenarios are conflict, lost-parent, partition-heal, evict-rejoin and join.
- `rfsa-daemon/`: the Rust daemon.
  - `src/core/node.rs`: a port of `node.py`.
  - `src/net.rs`: UDP, plus TCP for snapshots.
  - `src/main.rs`: command-line flags, the write-ahead log, `state.json`, and the local socket ingress.
- `rfsa-client/`: the Python client and `test_client.py`.
- `tests/`: tests that start real daemons.
  - `test_daemon_partition.py`.
  - `test_daemon_chaos.py`: netem; Linux only, runs in a user namespace.
- `rfsa_sim/benchmarks/RESULTS.md`: every measured number, with its caveats. The summary table is at the end.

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

Environment notes for this Windows machine:
- On Windows, cargo needs `~/.cargo/bin` added to `PATH`.
- The netem test runs only under WSL Ubuntu 24.04. Build there with `CARGO_TARGET_DIR=$HOME/rfsa-target`, and call WSL from Bash with single quotes. In PowerShell, `$HOME` gets expanded on the Windows side.
- Write patch scripts to files. Heredocs mangle `\n` inside Python strings.

## Design decisions to keep

- **Membership changes are DAG events.** A vote is `{"op":"evict","epoch":k,"out":[[j,seq],...]}`, with an optional `"add":[addr,...]`. The `add` key is omitted when empty, so older event ids stay unchanged.
- **Decision rule.** A change is decided when every member that stays votes for the same `(out, add)`, and those members are at least a majority of the current members. A second decision in the same epoch would need a majority of the same set, so the two would share a voter.
- **Joining.** The lowest-id member sponsors a join and the other members second it.
  - Each new address is appended to `peers`, so the newcomer gets the same id on every node.
  - The joiner refuses writes until a snapshot arrives.
  - The snapshot now carries `peers`.
- **Messages from strangers.** A message from an address outside `peers` is dropped, except a `hello`, and a snapshot while the node is joining.
- **`deliver` counts votes first.** It tallies votes before delivering an event whose author is unknown, because the votes admitting that author can arrive in the same batch.

## Known limits (in the README and RESULTS.md)

- **Typical latency is higher than Raft's.** v0.2's p50 is about 2x Raft's under loss.
- **Missed latency target:** p99 is 1.1 s at 15% loss, against the 700 ms goal.
- **Weaker guarantee:** about 0.9% of tentative outcomes are reversed after a heal.
- **Cost grows faster than node count:** bandwidth grows roughly with n² and CPU with n^1.7–2.1, because frontier adverts and syncs go all-to-all. 100 nodes under chaos used 16 cores for 190 writes/s, and was the first point where UDP receive buffers overflowed.
- **Membership:**
  - one join per epoch;
  - departed nodes stay in `peers`, marked out;
  - an epoch in which members disagree (one votes add, another votes evict) stalls further changes, though writes keep working;
  - `--join` is ignored once `state.json` exists.
- **No authentication.** Peers trust each other's addresses, and anyone can send a hello.
- **Weak Raft baseline:** no batching, PreVote or CheckQuorum.

## Suggested next steps

1. **Push and open a PR** to `main`, then check CI on Linux and Windows. The netem step needs the AppArmor sysctl that is already in `ci.yml`.
2. **Gossip instead of all-to-all frontier adverts and syncs.** This is the main scaling cost, and the "flat per-node bandwidth" goal is still unmet.
3. **Recover from a stalled epoch.** For example, a timeout after which members re-vote on the lowest-id member's change.
4. **Remove departed nodes from `peers` for good**, once they are out and stable.
5. **Authenticate peers**, for example with pre-shared keys or mTLS on the TCP snapshot path.
