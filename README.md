# RFSA

**A small, fast engine that keeps the same records on several computers at once, with no computer
in charge.** Each computer keeps accepting changes even when the network between them breaks, and
when the connection comes back they catch each other up on their own, typically in about 50
milliseconds.

The engine is `rfsa-daemon`, a program written in Rust. Python programs talk to it through
`rfsa-client`, a single file with no other requirements. Today it keeps a set of account
balances (deposits and withdrawals), which makes it easy to see whether every copy agrees.

---

## The problem

When the same data lives on several machines, they have to agree on what happened, and in what
order. Most systems handle this the way a committee does:

- **One machine is the leader.** Every change goes through it. If the leader crashes, everyone
  waits while a new one is chosen.
- **Changes need a majority to agree.** Systems built on well-known methods such as Raft and Paxos
  confirm each change with more than half the machines. If the network splits, the smaller side
  has to stop accepting changes until it can reach the others again.

That's the right trade for some jobs: it guarantees a single, agreed order at every moment. The
cost is waiting, for the leader, for the majority, or for the network to come back.

## The RFSA approach

RFSA has no leader and takes no votes. Every machine accepts changes on its own, straight away, and
the machines merge their records afterwards. Every machine merges the same way, so once they've
exchanged records they all end up with exactly the same result.

## How it works: a shared journal with a family tree

Picture each machine holding its own copy of a shared journal.

1. **Every note names its parents.** When a machine writes a note ("deposit 25 into Alice's
   account"), the note lists the latest notes that machine had already seen. Notes form a family
   tree, so you can always trace what was known when a note was written.

2. **Every note is named by its own contents.** A note's name is a fingerprint (a SHA-256 hash)
   of everything in it, parents included. Change a single character and the fingerprint no longer
   matches, so a machine can check every note it receives and throw away anything that doesn't
   match its name. Because parents are part of the contents, a note also vouches for the whole
   history behind it.

3. **Machines compare the tips of their trees.** Every 50 milliseconds, each machine tells the
   others the names of its newest notes. If a machine hears a name it doesn't know, it asks for
   whatever it's missing. That's how a network split heals: the first exchange after the
   connection returns shows each side what the other missed.

4. **Everyone reads the journal in the same order.** To work out balances, every machine sorts
   the notes the same way: first by generation in the family tree, then by author, then by name.
   Same notes, same order, same balances on every machine.

5. **Finished pages get filed away.** Once a machine knows that every other machine has a note,
   that note can never change the outcome again. It's folded into a running summary and its page
   is freed, so memory doesn't grow forever.

### The trade-off, in plain terms

Because nobody waits for permission, two machines can accept clashing changes at the same moment.
Say Alice has 100, and two machines each accept "withdraw 80 if the money is there" before they've
heard from each other. Each one says yes on its own. When their journals merge, only one
withdrawal fits. **Every machine picks the same winner**, and the other withdrawal has no effect.
So an immediate "yes" means "recorded", not "final". The final answer is the one every machine
agrees on after the merge, typically within tens of milliseconds while the network is healthy.

If your application can't accept that, for example if a "yes" must never be taken back, you want
a leader-based system instead.

## Performance

Measured with the benchmark suite in this repository, on one desktop machine, everything running
locally:

| What | Result |
|---|---|
| Writes accepted by one machine | about 80,000 per second with 50 clients connected at once |
| Time for one write, start to confirmation | half a millisecond typical (median) at that load; a few hundredths of a millisecond with a single client |
| Time to agree again after a network split heals | about 48 ms typical, longest seen about 61 ms |
| How quickly a new note is safe on disk | within 50 ms, before the machine tells anyone it holds it |

A few notes so the numbers aren't over-read:
- Each machine handles requests on a single thread, so adding more clients past a few dozen mostly
  adds waiting rather than speed.
- Healing time is set by the 50 ms "compare notes" interval. A shorter interval heals faster
  but sends more traffic.

### Surviving a crash

Every note a machine receives or writes is added to a log on disk. Before each "compare notes"
round, every 50 ms, the machine makes sure that log has reached the disk. Only then does it tell the
others which notes it holds. Every 30 seconds it also saves a full summary and starts the log fresh.
A summary is never left half-written: it goes to a new file that then replaces the old one in a
single step.

This order is what makes recovery work. The other machines only file a note away once every
machine has said it holds it, and a machine only says so once the note is on disk. So after a crash,
the restarted machine reads its summary, replays its log, and asks the others for anything newer.
Nothing it needs has been filed away.

## Quick start

You'll need [Rust](https://rustup.rs) to build the engine, and Python 3.10 or newer for the client.

**1. Build the engine.**

```bash
cd rfsa-daemon
cargo build --release
```

The program is now at `rfsa-daemon/target/release/rfsa-daemon` (with `.exe` on Windows).

**2. Start three machines on your own computer**, each in its own terminal. Every machine gets the
same list of addresses, `--peers`, and its own position in that list, `--id`, starting at 0. All
three must start with the same accounts.

```bash
rfsa-daemon --id 0 --peers 127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002 --data node0 --accounts alice=100,bob=100
```
```bash
rfsa-daemon --id 1 --peers 127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002 --data node1 --accounts alice=100,bob=100
```
```bash
rfsa-daemon --id 2 --peers 127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002 --data node2 --accounts alice=100,bob=100
```

`--data` is the folder where each machine saves its journal. Stop a machine with Ctrl-C; it saves
before exiting and picks up where it left off when started again. It also recovers from a crash
(see [Surviving a crash](#surviving-a-crash)).

**3. Talk to it from Python.**

```bash
pip install ./rfsa-client
```

```python
import asyncio
from rfsa_client import Client

# Linux and macOS: the socket file inside each machine's --data folder.
# Windows: a named pipe, r"\\.\pipe\rfsa-7000" and r"\\.\pipe\rfsa-7001" for these ports.
NODE0, NODE1 = "node0/rfsa.sock", "node1/rfsa.sock"

async def main():
    async with await Client.connect(NODE0) as node0, await Client.connect(NODE1) as node1:
        await node0.write("deposit", "alice", 25)       # recorded on machine 0 right away
        await asyncio.sleep(0.1)                        # give the note a moment to travel
        print((await node1.state())["balances"])        # machine 1: {'alice': 125, 'bob': 100}

asyncio.run(main())
```

The client can also `withdraw`, do a `withdraw_if` (only if the money is there), and follow
changes live with `updates()`. See [`rfsa-client/rfsa_client.py`](rfsa-client/rfsa_client.py).

Run `rfsa-daemon` with no arguments for the full list of options.

## What's in this repository

| Folder | What it is |
|---|---|
| [`rfsa-daemon/`](rfsa-daemon) | The engine (Rust), plus its tests and benchmarks |
| [`rfsa-client/`](rfsa-client) | The Python client |
| [`rfsa_sim/`](rfsa_sim) | The original research simulator (Python). The engine is checked against it byte for byte |

## Project status

Version 0.1. It works and is tested on Linux and Windows, but it's early. Know these limits
before relying on it:

- **The last few milliseconds before a crash can be lost.** A write is confirmed as soon as it's
  recorded in memory and sent to the others. It's only lost if the machine crashes before its next
  disk flush (at most 50 ms later) and none of the other machines received it in that time. If any
  other machine got it, the restarted machine gets it back.
- **Use it only on a network you trust.** Machines recognise each other by network address, and
  nothing is encrypted. Anyone who can send traffic to those addresses can pretend to be a member.
- **Records are account balances only** (deposit, withdraw, withdraw-if-funds). General-purpose
  data isn't supported yet.
- **The machine list is fixed at start-up.** Adding or removing a machine means restarting all of
  them with the new list.
- **Each save rewrites the whole journal summary**, which grows with the total number of notes
  ever written. Fine for now; very long-running systems will eventually want a different storage
  approach.

## Checking it yourself

```bash
python -m rfsa_sim.contract                 # the research simulator still matches its recorded results
cd rfsa-daemon && cargo test                # the engine: contract, 3-machine cluster, crash recovery
cargo test --release --test benchmark_suite -- --ignored --nocapture --test-threads 1   # the numbers above
```
