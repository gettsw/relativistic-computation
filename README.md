# RFSA

RFSA keeps the same data on several computers at once, with no computer in charge. Each computer
accepts changes on its own, even while the network between them is broken. When the computers can
talk again, they swap what they missed and end up with identical data, in about 50 milliseconds on
one machine.

The engine is `rfsa-daemon`, written in Rust. Programs talk to it through `rfsa-client`, a small
Python library. What the data is depends on the application plugged into the engine: a bank-style
ledger of account balances by default, which makes it easy to check that every computer agrees, or
a key-value register. A new application is one Rust trait (see
[Plugging in your own application](#plugging-in-your-own-application)).

---

## The problem

Say three computers each keep a copy of the same bank balances. That's useful: if one computer
dies, the other two still have the data. But copies cause a new problem. When two computers accept
changes at the same moment, they have to agree on what happened, and in what order.

The usual fix is to pick a **leader**. Every change goes through the leader, and a change only
counts once a **majority** of computers have stored it. That's how [Raft](https://raft.github.io/),
the algorithm behind etcd and many databases, works. It keeps everyone in strict agreement, but it
has a cost:

- If the leader crashes, nothing can be written until a new leader is elected.
- If the network splits, the smaller side can't write at all. If it splits evenly, *neither* side
  has a majority, so nobody can write until the network is fixed.

RFSA takes the other side of that trade-off. There's no leader and no voting. Every computer
accepts writes immediately, and the computers sort out the order afterwards.

## How it works

### 1. Every change is an event that points to its parents

Each change, like "deposit 25 into Alice's account", is stored as an **event**. An event lists the
newest events its computer had seen when it was created: those are its **parents**. Following
parent links backwards gives the full history behind any event.

The events and their parent links form a **DAG** (directed acyclic graph). If you've used Git,
this is the same shape as a commit history: commits point to their parent commits.

### 2. Every event is named by its own hash

An event's id is the **SHA-256 hash** of its contents, parents included, again just like a Git
commit id. Two useful things follow:

- If anyone changes a single byte of an event, its hash no longer matches its id, so a computer can
  reject tampered or corrupted events on sight.
- An id pins down an event's entire history, because the parents' ids are part of what was hashed.

### 3. Computers trade notes every 50 ms

Every 50 ms, each computer tells the others the ids of its newest events (its **frontier**). If a
computer hears an id it doesn't recognise, it asks for everything it's missing. This is called
**anti-entropy**. It's also how a network split heals: the first exchange after the connection
comes back shows each side exactly what the other missed.

### 4. Everyone sorts events the same way

The parent links only order *some* events. If Alice's computer and Bob's computer each write
something at the same moment, neither event is the other's ancestor, so the graph alone can't say
which came first.

So every computer sorts all events by the same rule:

1. **height**: an event's height is one more than its highest parent's, so parents always come
   before their children;
2. then by **author**, the id number of the computer that wrote it;
3. then by **hash**, which is unique, so there are never ties.

Every computer applies the events to the balances in that sorted order. Same events, same order,
same starting balances, so every computer computes exactly the same result, without ever sending
a message about the order itself.

### 5. Finished events get filed away

Once a computer knows that *every* other computer has an event, nothing new can ever be sorted in
front of it. The event's effect is then permanent, so it's folded into a saved summary (a
**checkpoint**) and dropped from memory. That's what keeps memory from growing forever.

## Example: two withdrawals at once

Alice has 100. Two computers each receive "withdraw 80 **if** the money is there" (`withdraw_if`)
before they've heard from each other:

| Step | Computer A | Computer B |
|---|---|---|
| Each accepts its own withdrawal | "yes", sees 20 left | "yes", sees 20 left |
| They swap events (within about 50 ms) | sorts both: A's first, then B's | sorts both: A's first, then B's |
| Both replay in that order | A's succeeds; B's finds 20 and has no effect; balance 20 | same: balance 20 |

Nobody locked anything and nobody voted, yet both computers made the same decision, and Alice's
balance never went negative.

### The catch

Look at what B told its client in the first step: "yes". After the swap, that withdrawal turned out
to have no effect. **A quick "yes" means "recorded", not "final".** An answer becomes final once the
event is filed away (step 5), and the daemon reports both: `state` (everything seen so far) and
`checkpoint` (final). For one write, `status(id)` says whether it took effect so far, and
`await final(id)` waits until that answer can't change (usually about one note-trade later). Act
on the quick answer only if you can undo it; wait for `final` before anything you can't, like
money leaving the system:

```python
eid = await node0.write("withdraw_if", "alice", 80)
if await node0.final(eid):     # False if another computer's withdrawal got there first
    pay_out(80)                # raises rfsa_client.Voided if the write was cancelled by an eviction
```

This isn't a bug that better engineering could remove. When an operation depends on the current
state, like "withdraw only if the money is there", a system can give either an instant answer or a
guaranteed-final answer, but not both. Leader-based systems pick "final" and make you wait. RFSA
picks "instant" and settles the order afterwards. In simulation, during a 10-second network split,
0.9% of conditional withdrawals came out differently than first reported (details below). An application using RFSA has to be able to handle that.

## How it compares

These comparisons come from the research simulator in [`rfsa_sim/`](rfsa_sim): a Python program
that models 20–160 computers, network delay and packet loss, measured in simulated milliseconds.
The full write-up, with every setting, is in
[`rfsa_sim/benchmarks/RESULTS.md`](rfsa_sim/benchmarks/RESULTS.md). "RFSA" below means the current
design, called "DAG" there.

### Against Raft: a 10-second network split

20 computers, 300 writes per second, split into two equal halves for 10 seconds, then reconnected.

| | Raft | RFSA |
|---|---:|---:|
| writes accepted during the split | 0 of 3,034 | 3,034 of 3,034 (provisionally)\* |
| time after reconnecting until every write is safely stored on a majority | 1,005 ms | 188 ms |
| time until every write is on all 20 computers | — | 206 ms |
| leader elections needed | 2 | 0 |
| answers that changed after reconnecting | 0 | 0.9% of conditional withdrawals\* |

\* Measured with the earlier, vector-clock version of RFSA in the same experiment
(RESULTS.md section 2). The timing rows are the current design (section 7).

With an even split, Raft can't accept anything, because neither half has a majority. RFSA keeps
accepting writes on both sides and catches up about 5× faster afterwards. The price is the last row.

### Against vector clocks: same recovery, less traffic

A common way to track "what happened before what" is a **vector clock**: every message carries one
counter per computer. The simulator ran the same workloads with vector clocks and with RFSA's
parent hashes, using the same recovery methods.

| | Vector clocks | RFSA |
|---|---:|---:|
| network traffic, 20 computers, whole split-and-heal run | 123 MB | 28 MB |
| traffic per computer, 160 computers | 10.3 MB/s | 1.8 MB/s |
| time until a write is safely stored, 99th percentile, 160 computers | 344 ms | 144 ms |
| healing time after the split | 175 ms | 188 ms |

Healing time is about the same; it comes from the recovery method, not the event format. RFSA
sends 4–6× less data. Its faster tail comes from an extra repair path: a computer missing one
event can ask for that event by its hash.

### Where it doesn't win

- **One large cluster.** In a single cluster every computer trades notes with every other one, so
  the traffic *each* computer handles grows roughly with the square of the number of computers.
  It reaches 1.8 MB/s per computer at 160 computers. The fix is not to build one large cluster:
  split the data across many small ones (see [Scaling past one cluster](#scaling-past-one-cluster)).
- **Metadata size.** Systems like Amazon's Dynamo attach a small fixed-size version (about 48
  bytes) to each piece of data. RFSA's parent lists grow with the cluster, and at 1,000 computers
  are estimated at about 30× that.
- **Conflicts aren't free, they just don't cost CPU.** Every event is replayed the same way, so in
  simulation (earlier version, section 4) the processing cost per write stayed flat from no
  conflicts to heavy conflicts. The cost shows up instead as answers that change, like the 0.9%
  above.

## Scaling past one cluster

Instead of one cluster holding everything, each account lives in a small group of computers (3–9),
and every computer belongs to a few groups. Deposits and withdrawals on different accounts don't
affect each other, so groups never need to agree on an order between them. A transfer between
groups runs as two steps: the source group takes the money out, and once that is final it sends a
deposit to the destination group, retrying until it is acknowledged. A deposit can't fail, so the
groups never lock anything or vote together; the destination drops repeats by the transfer's id.

**Simulator, groups of 3 on a ring** (RESULTS.md section 10c; 10 writes/s per computer, 3 WAN
zones, 1% loss):

| Computers | Traffic per computer | Memory per computer | Write final at all 3 copies (median / 99th pct.) |
|---:|---:|---:|---:|
| 10 | 7.4 KB/s | 2 KB | 247 / 417 ms |
| 160 | 7.5 KB/s | 2 KB | 249 / 454 ms |
| 160, one cluster (for comparison) | 3,070 KB/s | 9.5 MB | — |

Cost per computer stays flat as the system grows; it depends only on the group size. Picking the
group size for a fixed failure risk (1% of computers down, at most one in a million chance of a
group losing its majority) gives groups of 9 up to 80 computers and 11 at 160. With transfers
between groups making up half the writes (section 10f), traffic stays flat at about 20 KB/s per
computer from 10 to 160 computers, a transfer is final at its destination in about 1.2 s (median),
and in 80 checked runs every transfer was credited exactly once and only if its debit went through.

**Real daemons.** The daemon now does transfers itself: a `withdraw` or `withdraw_if` with an
`"xshard": {"to": [peer addresses], "acct": NAME}` field. Once it's final, the computer that wrote
it sends the deposit to the other cluster over the same sealed channel, and writes the
acknowledgement to its log, so a crash before the acknowledgement just means a resend. The
destination drops repeats while it replays, not only when they arrive, which turned out to matter: with WAN delay and 5% loss,
retries reached two different computers of the destination cluster and credited 53 times instead
of 48 until that was fixed. In the paper draft's simulator runs (`experiments/sharding_experiment.py`,
clusters of 5, 10% transfers), traffic at 80 computers was 6.7 KB/s against 590.8 KB/s for one
cluster (88× less), and memory 8.6 KB against 2.4 MB (285× less), with total money conserved.

## Final right away: CALM keys

Some operations can't change anyone's answer whatever order they run in: a deposit always
succeeds. Under the CALM theorem ("consistency as logical monotonicity"), those need no waiting.
Start every computer with `--calm --mono-keys acct1,acct2` and those accounts accept only deposits
(anything else is refused at the door). A deposit to them is then final the moment it arrives,
and is filed away at once instead of waiting for every computer to report in.

On 5 real daemons split 3 against 2, with 10% packet loss (`rfsa-daemon/tests/calm_sharding_proof.rs`):

| | Deposits final during the split | Time to final (median / 99th pct.) | Events still waiting, peak |
|---|---:|---:|---:|
| normal | 0 of 50 | waits for the heal | 60 |
| `--calm --mono-keys` | 50 of 50 | 0.142 / 2.275 ms | 30 |

With `--calm` alone, deposits on ordinary accounts are reported final right away too (a deposit's
own outcome can't flip), but they still wait in line before being filed away, because a
withdrawal sorted before them can still change what *it* sees. Filing them early on a shared
account gives wrong answers, and the proofs include that counterexample (see [What's proved](#whats-proved)).

## Performance of the real engine

These numbers come from the Rust daemon itself, not the simulator: one release build, on one
desktop computer, with clients connecting over a local socket. Linux ran under WSL2 on the same
hardware.

| Clients at once | Writes per second (Windows / Linux) | Typical time per write (median) | Slow writes (99th percentile) |
|---:|---:|---:|---:|
| 1 | 26,815 / 12,241 | 0.028 / 0.049 ms | 0.088 / 0.162 ms |
| 10 | 58,838 / 48,373 | 0.133 / 0.129 ms | 0.273 / 0.412 ms |
| 50 | 63,666 / 64,663 | 0.640 / 0.477 ms | 7.9 / 13.0 ms |

Each write is handed to the operating system before it goes to the other computers (see
[Surviving crashes](#surviving-crashes)). That costs 14–26% of these numbers, against an earlier
build that didn't.

| Healing a split between 3 computers, 10 tries | fastest | median | slowest |
|---|---:|---:|---:|
| Windows | 47.6 ms | 48.2 ms | 52.0 ms |
| Linux | 45.7 ms | 47.1 ms | 61.1 ms |

- Each daemon handles commands on a **single thread**. Past about 10 clients, adding more mostly
  means more waiting in line: going from 10 to 50 clients adds 12–26% throughput but makes the
  median write about 4× slower.
- Healing takes about 48 ms because computers trade notes every 50 ms (`--hb`). A shorter
  interval heals faster but sends more messages.
- The "time per write" is how long until the daemon says "recorded", not until the write is final.
- Everything ran on one computer, so there was no real network delay. Across real networks the
  numbers will be slower.

**On a lossy LAN** (5 computers, 1 ms delay, simulated packet loss; RESULTS.md section 15), a write
is on a majority within 40 ms (99th percentile) at 5% loss, and final (`final()` returns) within
369 ms. At 10% and 15% loss, final takes up to 0.7 s and 1.5 s.

## Surviving crashes

Every event is also appended to a log file on disk. Before each 50 ms note-trade, the computer
makes sure the log has actually reached the disk, and only then tells the others which events it
has. Since others file an event away only after *every* computer has said it has it, a computer
that crashes will always find what it needs in its own log, or can get it back from the others.
Every 30 seconds it also saves a full checkpoint and starts the log fresh.

A write can only be lost if its computer crashes within about 50 ms of accepting it **and** no
other computer had received it yet.

## What's proved

[`lean/`](lean) holds machine-checked proofs, in [Lean 4](https://lean-lang.org), about a model of
the engine with a fixed set of honest computers and a network that can delay, drop or duplicate
messages:

| Theorem | Says |
|---|---|
| `converge` ([Order.lean](lean/RFSA/Order.lean)) | Two computers holding the same events compute the same state, whatever order the events arrived in. |
| `parent_before` ([Protocol.lean](lean/RFSA/Protocol.lean)) | A parent always sorts before its child. |
| `prefix_fixed` ([Protocol.lean](lean/RFSA/Protocol.lean)) | Once every computer is known to have an event, no event can ever be sorted in front of it, so a checkpoint never has to change. |
| `calm_early_fold_safe` ([CALM.lean](lean/RFSA/CALM.lean)) | Filing away operations that commute with everything as soon as they arrive, in any order, then replaying the rest in sorted order, gives the same state as replaying everything in sorted order. |
| `unsafe_early_fold_diverges` ([CALM.lean](lean/RFSA/CALM.lean)) | The counterexample: filing a deposit away early on an account that also takes `withdraw_if` gives 30 where the sorted replay gives 150. |
| `shard_projection_eq` ([Sharding.lean](lean/RFSA/Sharding.lean)) | Replaying each group's own accounts separately gives the same balances as one global replay, when groups share no accounts. |
| `xshard_receipt_irreversible` ([Sharding.lean](lean/RFSA/Sharding.lean)) | A transfer's debit can't be undone once it is final, so sending the credit then is safe. |
| `idempotent_credit_converges` ([Sharding.lean](lean/RFSA/Sharding.lean)) | Credits delivered more than once and in any order, with repeats dropped by transfer id, give the same balances, provided a transfer id always carries the same amount. |

These are proofs about the model, not about the Rust code. They assume SHA-256 has no collisions,
and that every event's height is above its parents' heights. The daemon enforces the second: it
drops an event whose height isn't above every parent's (counted as `bad_height`). The one gap is
a parent that has already been filed away: the daemon no longer holds it, so it takes that
parent's height from the reference, which the hash doesn't cover. The model leaves out eviction,
joining and crash recovery.

A computer hands each of its own writes to the operating system before sending it to the others,
so killing its process can't make it forget a write they have. A power cut or kernel crash can:
the last 50 ms of writes may have reached the others but not its disk. After one, wipe that
computer's `--data` folder and bring it back with `--join`, as a new computer.

If its disk fails (full, or an I/O error), a computer stops trading notes and filing events away
until a checkpoint succeeds again. If a write that a final answer or a received snapshot depends on
fails, it stops (exit status 1) before anyone hears that answer. Restart it once the disk is fixed.

## Current limitations

- **Final answers need every computer, unless you pass `--evict MS`.** Without it, if one
  computer is switched off, events stop becoming final and memory use grows until it comes back.
  `--max-unstable N` caps that: a computer holding N events that aren't final yet refuses new
  client writes ("busy", try again) instead of growing, while events and votes from the other
  computers still get in.
  With it, the others vote out a computer that has been silent that long, as long as more than
  half remain, and carry on without it. The price: writes it accepted after the others last
  heard from it are dropped. It rejoins by copying a full snapshot from a peer (over TCP when
  it is too big for one UDP packet, so `--evict` also needs the TCP port of each peer address).
- **Joining is one at a time, and not undone.** A new computer joins a running cluster with
  `--join` (see the quick start); the others vote it in, one per round, without restarting.
  A computer that leaves for good stays on everyone's list as voted out, unless you pass
  `--retire MS` (with `--evict`): the others then retire a computer that has been voted out that
  long. Its leftover writes are dropped everywhere, nothing more is sent to it, and its address is
  free again: the same machine, or another at that address, comes back with `--join` as a new
  computer. A computer that loses its `--data` folder must come back that way too. If members vote for different changes in the same
  round (one to add a computer while another removes a silent one), the round is abandoned once
  no change can win it, and they vote again, removals first. Computers lost together are voted
  out together: members wait until all of them are silent. One case still hangs: a computer
  dies after every other member has voted for a change that also needs its vote (it may have
  decided that change before dying). Membership changes then stop; writes keep working.
- **Computers prove membership with a shared key, but traffic is not encrypted.** Every message
  between computers carries an HMAC-SHA256 tag made with the cluster key (`--key-file`), and
  anything without a valid tag is dropped, so only computers holding the key can join or talk to
  the cluster. But anyone on the network can read the traffic, and can replay a message they
  captured. Replays can't change the data (events are named by their hash and deduplicated, old
  frontier notes only repeat what was true, and an old snapshot is refused or can't move a
  checkpoint back), but they can cost bandwidth (each replayed sync request is answered again) and
  a replayed join request can admit a computer that never shows up, until it is voted out.
  Anyone holding the key is a full member: keep it secret, and change it on every computer at once
  (a restart) if it leaks. For encryption, run the cluster over a VPN such as WireGuard
  ([Deploying on several computers](#deploying-on-several-computers)).
- **No rolling upgrades.** Each reference to an event now carries its author, sequence number and
  height beside its id, so computers on this version can't talk to earlier ones, and an earlier
  `state.json` won't load. Upgrade every computer at once, starting from empty `--data` folders.
- **Transfers between clusters are new and partly covered.** The destination keeps every transfer
  id it has credited, with no expiry yet. An operation that needs two clusters at once (a condition
  on accounts in both) needs real coordination and isn't built. A total read across clusters
  misses money still in flight. The real-daemon sharding runs went up to 18 computers, all on one
  machine.
- **Applications are compiled in.** The daemon runs the bank ledger or the key-value register
  (`--app`); adding one means implementing the trait in `rfsa-daemon/src/apps` and adding it to
  `--app`, not loading a plugin at run time.

## Quick start

You'll need [Rust](https://rustup.rs) and Python 3.10 or newer.

**1. Build the daemon.**

```bash
cd rfsa-daemon && cargo build --release
```

The program ends up at `rfsa-daemon/target/release/rfsa-daemon` (with `.exe` on Windows).

**2. Make a cluster key.** Every computer in a cluster needs the same secret, at least 16 bytes;
messages from anyone without it are ignored. Any random text works, for example:

```bash
python -c "import secrets; print(secrets.token_hex(32))" > cluster.key
```

**3. Start three computers on your own machine**, one per terminal. Each gets the same `--peers`
list and its own position in that list as `--id`, starting at 0. All of them must start with the
same `--accounts` and `--key-file`. `--data` is the folder each one saves to.

```bash
rfsa-daemon --id 0 --peers 127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002 --data node0 --key-file cluster.key --accounts alice=100,bob=100
```
```bash
rfsa-daemon --id 1 --peers 127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002 --data node1 --key-file cluster.key --accounts alice=100,bob=100
```
```bash
rfsa-daemon --id 2 --peers 127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002 --data node2 --key-file cluster.key --accounts alice=100,bob=100
```

**4. Write on one, read from another.**

```bash
pip install ./rfsa-client
```

```python
import asyncio
from rfsa_client import Client

# Linux/macOS: the socket file in each --data folder.
# Windows: named pipes r"\\.\pipe\rfsa-7000" and r"\\.\pipe\rfsa-7001" for these ports.
NODE0, NODE1 = "node0/rfsa.sock", "node1/rfsa.sock"

async def main():
    async with await Client.connect(NODE0) as node0, await Client.connect(NODE1) as node1:
        await node0.write("deposit", "alice", 25)       # accepted by computer 0 right away
        await asyncio.sleep(0.1)                        # give it a moment to reach the others
        print((await node1.state())["state"])           # computer 1: {'alice': 125, 'bob': 100}

asyncio.run(main())
```

**5. Add a fourth computer while the others run.** Give it its own address with `--listen` and
any running computer's address with `--join`, plus the same `--accounts` and `--key-file`:

```bash
rfsa-daemon --listen 127.0.0.1:7003 --join 127.0.0.1:7000 --data node3 --key-file cluster.key --accounts alice=100,bob=100
```

The others vote it in as computer 3 and send it a copy of their state; it refuses writes until
then (about one heartbeat). It remembers this in `node3`, so restart it with the same command.

`write(op, acct, amt)` takes `deposit`, `withdraw` or `withdraw_if`, and returns the write's id.
The client also has `status(id)` and `final(id)` (see [The catch](#the-catch)), `state()`,
`block(peers)` (pretends the network to those computers is cut, handy for experiments), and
`updates()`, a live feed of new events, final outcomes and changed tentative outcomes. Stop a daemon with Ctrl-C; it saves first and picks up
where it left off next time. Run `rfsa-daemon` with no arguments to see every option.

To run the key-value register instead, start every computer with `--app kv` (and no `--accounts`),
then send its operations with `write_op`:

```python
await node0.write_op({"op": "put", "key": "color", "val": "blue"})
await node0.write_op({"op": "cas", "key": "leader", "expect": None, "val": "node0"})  # only if absent
```

## Deploying on several computers

RFSA is built for a small cluster (3 to 7 computers) on a network you trust. The cluster key keeps
outsiders from talking to it, but traffic is readable, so put the computers on a private network:
a LAN or cloud VPC you control, or a WireGuard tunnel between them. WireGuard also hides replays
from anyone outside the tunnel.

**1. A WireGuard tunnel** (one interface per computer; repeat the `[Peer]` block for each other
computer). On computer 1:

```ini
# /etc/wireguard/wg0.conf
[Interface]
Address = 10.10.0.1/24
ListenPort = 51820
PrivateKey = <computer 1's private key>   # wg genkey | tee private.key | wg pubkey > public.key

[Peer]
PublicKey = <computer 2's public key>
Endpoint = 192.0.2.2:51820
AllowedIPs = 10.10.0.2/32
PersistentKeepalive = 25
```

```bash
sudo wg-quick up wg0
```

**2. Open the RFSA port on the tunnel only.** Each computer uses one port for UDP, and with
`--evict` or `--join` for TCP as well (big snapshots):

```bash
sudo ufw allow in on wg0 to any port 7000 proto udp && sudo ufw allow in on wg0 to any port 7000 proto tcp
```

**3. Start each computer on its tunnel address**, with the same key, peers and accounts everywhere.
`--evict` lets the others carry on without a computer that has gone silent, and `--retire` drops a
computer that stays gone, so it can be replaced:

```bash
rfsa-daemon --id 0 --peers 10.10.0.1:7000,10.10.0.2:7000,10.10.0.3:7000 --data /var/lib/rfsa   --key-file /etc/rfsa/cluster.key --accounts alice=100,bob=100 --evict 3000 --retire 600000
```

Copy the key file to each computer over a channel you trust (it is a full member's credential),
readable only by the account the daemon runs as. Clients talk to their own computer's daemon
through the local socket in `--data` (or the named pipe on Windows), never over the network.

**Replacing a computer.** If one dies for good, the others vote it out after `--evict` and retire
it after `--retire`. Start the new machine with `--listen` (any address, the old one included) and
`--join` pointing at a running computer, and an empty `--data`.

## Plugging in your own application

The engine orders operations, decides membership and moves snapshots; the application only says
what an operation does. It implements `StateMachine` from
[`rfsa-daemon/src/sm.rs`](rfsa-daemon/src/sm.rs):

```rust
pub trait StateMachine: Clone + Serialize + DeserializeOwned + 'static {
    type Operation: Clone + Serialize + DeserializeOwned; // a write, as JSON in an event
    type Error: std::error::Error + From<serde_json::Error>;

    fn apply(&mut self, op: &Self::Operation) -> Result<(), Self::Error>; // deterministic; Err = no-op
    fn check(&self, op: &Self::Operation) -> Result<(), Self::Error> { Ok(()) } // refuse a client write
    fn snapshot(&self) -> Result<Vec<u8>, Self::Error> { /* JSON by default */ }
    fn restore(&mut self, data: &[u8]) -> Result<(), Self::Error> { /* JSON by default */ }
    // optional, for --calm and transfers between clusters (see the bank ledger in src/apps/bank.rs):
    // is_monotonic, partition_key, xshard_target, dedup_id
}
```

[`src/apps/kv.rs`](rfsa-daemon/src/apps/kv.rs) is a complete example in about 30 lines. `apply`
must give the same result on every computer: no clocks, randomness or I/O. Operations must not use
`"op": "evict"`, which is reserved for membership votes. The Python simulator has the same
interface in [`rfsa_sim/core/ledger.py`](rfsa_sim/core/ledger.py).

## What's in this repository

| Folder | What it is |
|---|---|
| [`rfsa-daemon/`](rfsa-daemon) | The Rust daemon, its tests and benchmarks |
| [`rfsa-client/`](rfsa-client) | The Python client (no dependencies) |
| [`rfsa_sim/`](rfsa_sim) | The Python research simulator. The daemon is checked against it byte for byte |
| [`lean/`](lean) | Lean 4 proofs about a model of the engine (see [What's proved](#whats-proved)) |
| [`experiments/`](experiments) | The CALM and sharding simulator experiments behind the paper draft |
| [`paper/`](paper) | Paper draft (`draft_v1.md`, `main.tex`, `main.pdf`) |

`python -m rfsa_sim.dashboard` opens a live window running RFSA and Raft side by side, where you can
split the network and watch both recover.

## Checking it yourself

```bash
python -m rfsa_sim.contract                  # the simulator still reproduces its recorded results
cd rfsa-daemon && cargo test                 # daemon tests: simulator match, 3-computer cluster, crash recovery
cargo test --release --test benchmark_suite -- --ignored --nocapture --test-threads 1   # the engine numbers above
cargo test --release --test calm_sharding_proof -- --nocapture --test-threads 1   # the CALM and sharding numbers above
python -m rfsa_sim.benchmarks.regions        # the group scaling numbers (RESULTS.md section 10c)
cd lean && lake build                        # check the proofs (needs elan)
```
