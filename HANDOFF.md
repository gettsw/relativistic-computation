# Handoff: RFSA v0.3 (branch `claude/handoff-md-9cbd12`)

## State

- This branch holds v0.2 (the five commits below, from `claude/partition-heal-test-daemon-0e4343`) plus v0.3, the pluggable state machine. **Not pushed**, no PR.
- v0.3: the engine is generic over `sm::StateMachine` (`rfsa-daemon/src/sm.rs`). The bank ledger moved to `src/apps/bank.rs`; `src/apps/kv.rs` is a second application, a key-value register. The daemon picks one with `--app bank|kv`. The Python simulator takes a `StateMachine` instance (`rfsa_sim/core/ledger.py`), and both golden contracts still match byte for byte.
- v0.3 breaks two interfaces: the `state` reply's `balances` key is now `state`, and old `state.json` files with unstable entries no longer load, because the entry format changed.
- Uncommitted on `claude/loving-agnesi-4c09da`:
  - the clock-fault benchmark (`clock_chaos.py`);
  - fixes for the two rejoin defects it found. A node rejoining with a checkpoint ahead of the snapshot keeps its checkpoint. Peers drop pending voided events once their author is back. Both are in Python and Rust, with a new contract scenario, `rejoin-ahead`.
  - The new `Ledger.folded` and `Snapshot.folded` fields are `serde(default)`, so older `state.json` files and peers still load.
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
- `rfsa_sim/contract.py` and `contract_golden.json`: scripted scenarios. The Rust port must reproduce the golden file byte for byte. The scenarios are conflict, lost-parent, partition-heal, evict-rejoin, rejoin-ahead and join.
- `rfsa-daemon/`: the Rust daemon.
  - `src/sm.rs`: the `StateMachine` trait, the interface an application implements.
  - `src/core/node.rs`: a port of `node.py`, generic over the state machine.
  - `src/core/ledger.rs`: the state machine's checkpoint plus the unstable operations, replayed in canonical order.
  - `src/apps/bank.rs`, `src/apps/kv.rs`: the two applications.
  - `src/net.rs`: UDP, plus TCP for snapshots.
  - `src/main.rs`: command-line flags (`--app` included), the write-ahead log, `state.json`, and the local socket ingress.
- `rfsa-client/`: the Python client and `test_client.py`.
- `tests/`: tests that start real daemons.
  - `test_daemon_partition.py`.
  - `test_daemon_chaos.py`: netem; Linux only, runs in a user namespace.
- `rfsa_sim/benchmarks/RESULTS.md`: every measured number, with its caveats. The summary table is at the end.
- `rfsa_sim/benchmarks/clock_chaos.py`: clock drift, frozen clocks, pauses and isolation, comparing lease-read Raft, ReadIndex Raft and v0.3 (RESULTS.md section 14). CI runs `--gate`.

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
- **Every peer message is sealed** (`net.rs`): a 32-byte HMAC-SHA256 tag under the cluster key (`--key-file`, required), over the sender's address, a newline, and the JSON. `decode` checks the tag before parsing, for UDP and the TCP snapshot path alike, so a member can't be impersonated by another key holder from a different address either. This is transport only: event ids, the core and the contract are untouched.
- **Messages from strangers.** A sealed message from an address outside `peers` is dropped, except a `hello`, and a snapshot while the node is joining.
- **`deliver` counts votes first.** It tallies votes before delivering an event whose author is unknown, because the votes admitting that author can arrive in the same batch.
- **Event payloads stay `serde_json::Value`.** An event id is the hash of its canonical JSON, so the payload is kept in the form that gets hashed. The typed `S::Operation` is parsed once on delivery (`Ledger::add`) and on decode. The client's write is parsed, checked against the checkpoint (`StateMachine::check`) and re-serialized before it is emitted, so every node parses exactly what was hashed.
- **`apply` returning Err is a no-op, not a failure.** Every replica gets the same Err, so the operation stays in the order with no effect. Peers' operations skip `check`, so `apply` has to reject anything it can't handle; the bank ledger runs `check` inside `apply`.
- **`"op": "evict"` is reserved** for votes. Ingress refuses an operation that serializes to it.
- **`wire_size` exists for the golden file.** The simulator charges 16 bytes per account for a snapshot's state, and the golden send log records that size.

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
- **Peer traffic is authenticated, not encrypted, and not replay-protected.** A single cluster-wide pre-shared key: whoever holds it is a member-to-be, and a key change means restarting every node. A captured message can be replayed from the same address; events are deduplicated, but an old frontier advert or hello is accepted again. Encryption is left to the network (WireGuard, IPsec).
- **Weak Raft baseline:** no batching, PreVote or CheckQuorum in `jitter_test.py`. The read baselines in `clock_chaos.py` add PreVote.
- **An evicted node that never returns** leaves its void gap open. Peers then keep fetching the parents of the few of its voided events they hold pending. Once a node votes back in, those events are dropped (RESULTS.md section 14).
- **Applications are compiled in.** The host loop lives in `main.rs`, which picks an application with `--app`. An out-of-tree application would need the host moved into the library.
- **Snapshot state is a JSON number array** on the wire, about 3.5 bytes per byte. That is fine for the two applications here; use hex or a binary frame once an application's state gets large.

## Suggested next steps

1. **Push and open a PR** to `main`, then check CI on Linux and Windows. The netem step needs the AppArmor sysctl that is already in `ci.yml`.
2. **Gossip instead of all-to-all frontier adverts and syncs.** This is the main scaling cost, and the "flat per-node bandwidth" goal is still unmet.
3. **Recover from a stalled epoch.** For example, a timeout after which members re-vote on the lowest-id member's change.
4. **Remove departed nodes from `peers` for good**, once they are out and stable. That step could also drop a departed node's pending voided events, which nothing else drops while its gap stays open.
5. **Harden peer security**: replay protection (a per-sender counter or timestamp inside the tag), encryption (an AEAD such as ChaCha20-Poly1305 in place of the HMAC), and per-node keys so one node's key can be revoked without rotating everyone's.
