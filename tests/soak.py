"""Soak test: a real cluster for hours or days, under a schedule of faults (ROADMAP.md, item 4).

    python tests/soak.py --config hosts.json --hours 72 --out soak.jsonl      # 3-5 machines over SSH
    python tests/soak.py --local 3 --minutes 10 --out soak.jsonl              # dry run on one Linux box
    sbatch -N 3 tests/soak_slurm.sh 72                                        # on a SLURM cluster

hosts.json:
    {"key": "/etc/rfsa/cluster.key", "evict": 3000, "retire": 600000, "accounts": "d=0,a=1000,b=1000",
     "hosts": [{"ssh": "admin@192.0.2.1", "addr": "10.10.0.1:7000", "iface": "wg0",
                "data": "/var/lib/rfsa", "daemon": "/usr/local/bin/rfsa-daemon"}, ...]}

Each daemon runs on its host, started over SSH; the driver (this machine, outside the cluster)
reaches its socket through `ssh -L` and writes at --rate per second to random live nodes: deposits
to "d" (the checked account) and a mix of withdraw_if on "a" and "b". Every fault is applied, held,
reverted and followed by a calm period, each step logged with a timestamp. After each calm period:
  - every node's checkpoint is the same;
  - every acknowledged write is final or voided, none lost. The one allowed loss: a write a node
    acknowledged within LOSS_WINDOW_S before it was killed, not yet on its disk nor at a peer
    (README, "Surviving crashes"); those are counted as lost_at_crash;
  - "d"'s checkpoint equals the deposits that took effect, and never went down on any node
    (sampled every second throughout);
  - per node: RSS, open files, state.json size; and the time from write to final, from each
    daemon's own notice.
  - after a kill -9 and restart: the restarted node's checkpoint hasn't gone back, and the writes
    it last reported final still are.
Faults (remote): loss 1/5/10/15% (netem on each host's iface), one node partitioned and (5 nodes) a
2-3 split (iptables), kill -9 then restart (once quickly, so the node recovers from its own disk,
and once past --evict, so it rejoins by snapshot), SIGSTOP for 30-90 s, clock stepped +-30 s, the
data disk filled, a node replaced for good (killed, its data wiped, retired, a fresh one joins at
its address), and with --reboot a host rebooted. A fault that fails to apply is a failed check.
Hosts need passwordless sudo for tc, iptables and date. With "root": false in the config (no
sudo, as on a SLURM cluster), partitions use the daemons' block command and loss their loss
command, and clock, disk and reboot are skipped. --local does the same on one Linux machine, but
with netem on lo inside a private network namespace for loss. --slurm: one daemon per node of the
SLURM job, the driver on the first, no sudo, data in each node's /tmp (tests/soak_slurm.sh).
Keep "retire" well above the longest fault (90 s remote, 7.5 s local): a node cut off that long is
retired, and by design never rejoins under its old id. Exits 1 on any failed check.
"""
import argparse
import asyncio
import collections
import json
import os
import random
import secrets
import shlex
import shutil
import socket
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "rfsa-client"))
from rfsa_client import Client, RfsaError  # noqa: E402

CALM_S = 120.0       # after each fault: the cluster must settle within this
LOCAL_CALM_S = 10.0
LOSS_WINDOW_S = 0.5  # writes acknowledged this soon before a kill -9 may be lost
SSH = ["ssh", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=accept-new"]


class Host:
    """One machine: runs a command there (over SSH, or here for --local) and owns its daemon."""

    def __init__(self, k, spec, cfg, tmp):
        self.k, self.spec, self.cfg = k, spec, cfg
        self.shard = spec.get("shard", 0)
        self.shard_peers = spec.get("peers")
        self.ssh, self.addr = spec.get("ssh"), spec["addr"]
        self.data, self.daemon = spec["data"], spec["daemon"]
        self.sock = spec.get("socket") or os.path.join(self.data, "rfsa.sock")
        # the daemon's own command line, not the driver's or a shell's that merely mentions it, nor
        # another run's daemon sharing this machine (two SLURM jobs can share a node)
        self.pat = shlex.quote(f"^{self.daemon} --data {self.data} ")
        self.proc = self.tunnel = None
        self.args, self.killed = [], None  # how the daemon was last started; when it was last killed
        self.client, self.lport = None, None
        self.lock = None  # one request in flight per connection; made in the loop (Python 3.9 binds it)
        self.path = None
        self.log = open(os.path.join(tmp, f"host{k}.log"), "a")

    def sh(self, cmd, check=False):
        """Run `cmd` on the host; its output."""
        argv = [*SSH, self.ssh, cmd] if self.ssh else ["sh", "-c", cmd]
        r = subprocess.run(argv, capture_output=True, text=True, timeout=60)
        if check and r.returncode:
            raise RuntimeError(f"{self.addr}: {cmd}: {r.stderr.strip()}")
        return r.stdout

    def start(self, args=None):
        self.args = args if args is not None else self.args
        args = self.args
        argv = [self.daemon, "--data", self.data, "--socket", self.sock, "--key-file", self.cfg["key"],
                "--accounts", self.cfg["accounts"], "--evict", str(self.cfg["evict"]),
                "--retire", str(self.cfg["retire"]), *args]
        if self.cfg.get("calm"):
            argv.append("--calm")
            if self.cfg.get("mono_keys"):
                argv.extend(["--mono-keys", self.cfg["mono_keys"]])
        if self.ssh:
            line = " ".join(map(shlex.quote, argv))
            cmd = f"mkdir -p {shlex.quote(self.data)}; nohup {line} </dev/null >>{shlex.quote(self.data)}/daemon.log 2>&1 &"
            try:
                self.sh(cmd, check=True)
            except subprocess.TimeoutExpired:  # ssh to a JARVIS node hangs now and then: once more, unless it started
                if not self.running():
                    self.sh(cmd, check=True)
        else:
            self.proc = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stderr=self.log)

    def signal(self, sig):
        if self.ssh:
            self.sh(f"pkill -{sig} -f {self.pat}")
        elif self.proc and self.proc.poll() is None:
            os.kill(self.proc.pid, getattr(__import__("signal"), f"SIG{sig}"))
            if sig == "KILL":
                self.proc.wait()
        if sig == "KILL":
            self.killed = time.time()

    async def connect(self):
        # abort, never an awaited close: that can wait for good on a paused daemon, and cancelling
        # it (a timeout) cancels the connection's close future, so the next close raises CancelledError
        if self.client:
            self.client.abort()
        self.client = None
        self.path = path = self.sock
        if self.ssh:  # forward a local port to the daemon's socket
            if not self.tunnel or self.tunnel.poll() is not None:
                s = socket.socket()
                s.bind(("127.0.0.1", 0))
                self.lport = s.getsockname()[1]
                s.close()
                self.tunnel = subprocess.Popen([*SSH, "-N", "-L", f"127.0.0.1:{self.lport}:{self.sock}", self.ssh])
            self.path = path = f"tcp:127.0.0.1:{self.lport}"
        for _ in range(200):
            try:
                self.client = await Client.connect(path)
                # through ssh -L the local connect succeeds before the daemon listens: ask it something
                await asyncio.wait_for(self.client.state(), 2)
                return
            except (OSError, asyncio.TimeoutError):
                if self.client:
                    self.client.abort()
                    self.client = None
                await asyncio.sleep(0.05)
        log_tail = ""
        log_path = os.path.join(os.path.dirname(self.log.name), os.path.basename(self.log.name))
        if os.path.exists(log_path):
            self.log.flush()
            with open(log_path, errors="replace") as lf:
                log_tail = f" | log={lf.read()[-400:].strip()}"
        raise ConnectionError(f"{self.addr}: no daemon socket{log_tail}")

    async def call(self, fn, *a):
        """A client call, or None if the daemon is down or paused (it reconnects next time)."""
        if self.lock is None:
            self.lock = asyncio.Lock()
        async with self.lock:
            try:
                if not self.client:
                    await asyncio.wait_for(self.connect(), 5)
                return await asyncio.wait_for(getattr(self.client, fn)(*a), 2)
            except (OSError, asyncio.TimeoutError):  # down or paused; anything else is a harness bug
                if self.client:
                    self.client.abort()
                self.client = None
                return None

    def resources(self):
        """RSS (MB), open files, state.json size (KB) of the daemon, or None if it isn't running."""
        pid = f"$(pgrep -f {self.pat} | head -1)" if self.ssh else str(self.proc.pid if self.proc else 0)
        try:
            out = self.sh(f"p={pid}; [ -d /proc/$p ] && echo $(grep VmRSS /proc/$p/status | awk '{{print $2}}') "
                          f"$(ls /proc/$p/fd | wc -l) $(stat -c %s {shlex.quote(self.data)}/state.json 2>/dev/null || echo 0)")
        except subprocess.TimeoutExpired:  # only a measurement: don't fail a check over a slow ssh
            return None
        parts = out.split()
        return dict(rss_mb=int(parts[0]) / 1024, fds=int(parts[1]), state_kb=int(parts[2]) / 1024) if len(parts) == 3 else None

    def running(self):
        if self.ssh:
            return bool(self.sh(f"pgrep -f {self.pat}").strip())
        return bool(self.proc and self.proc.poll() is None)

    async def node_id(self):
        """Its id now: a replaced node rejoins under a new one."""
        s = await self.call("state")
        if not s or s.get("id") is None:
            raise RuntimeError(f"{self.addr}: no id (down or still joining)")
        return s["id"]


class Soak:
    def __init__(self, hosts, cfg, a, out):
        self.hosts, self.cfg, self.a, self.out = hosts, cfg, a, out
        shards = {}
        for h in hosts:
            shards.setdefault(h.shard, []).append(h)
        self.shards = [shards[k] for k in sorted(shards)]
        self.rng = random.Random(a.seed)
        self.writes = {}       # id -> [host, t, amount on d (0: not a d effect), stage]
        self.lost_at_crash = 0
        self.applied_d = 0     # deposits / xshard credits into d that took effect, as final
        self.in_doubt = []     # amounts of d-affecting ops sent whose reply never came: may have taken effect
        self.low = {}          # host -> highest d checkpoint seen (it must never go down)
        self.failures, self.final_lat = [], []
        self.down = set()      # hosts whose daemon is stopped or paused for a fault
        self.quiet = False     # no new writes while a settle check runs
        self.xshard_sent = 0
        self.finals = collections.defaultdict(lambda: collections.deque(maxlen=200))  # host -> its writes found final

    def log(self, **row):
        row["t"] = round(time.time(), 3)
        self.out.write(json.dumps(row) + "\n")
        self.out.flush()
        print(json.dumps(row), flush=True)

    def fail(self, what):
        self.failures.append(what)
        self.log(event="FAIL", what=what)
        if len(self.failures) <= 3:  # keep the nodes' state for a post-mortem: a replace wipes it later
            self.keep(f"fail{len(self.failures)}")

    def keep(self, tag):
        """Copy each node's data dir (and, local, its daemon's stderr) next to the output file.
        shortcut: copied while the cluster runs, so a file may be mid-write; pause the nodes first if that bites."""
        to = os.path.abspath(f"{self.out.name}.{tag}")
        for h in self.hosts:
            try:
                h.sh(f"mkdir -p {shlex.quote(to)} && cp -r {shlex.quote(h.data)} {shlex.quote(f'{to}/{h.k}')}")
            except subprocess.TimeoutExpired:
                pass
            if not h.ssh:
                h.log.flush()
                shutil.copy(h.log.name, os.path.join(to, f"host{h.k}.log"))

    # --- cluster
    def peers(self, shard=0):
        return ",".join(h.addr for h in self.shards[shard])

    async def boot(self):
        for sh_idx, hs in enumerate(self.shards):
            plist = self.peers(sh_idx)
            for k, h in enumerate(hs):
                h.start(["--id", str(k), "--peers", plist])
        for h in self.hosts:
            await h.connect()

    # --- load and checks, running throughout
    async def load(self, stop):
        while not stop.is_set():
            await asyncio.sleep(self.rng.expovariate(self.a.rate))
            live = [h for h in self.hosts if h not in self.down]
            if not live or self.quiet:
                continue
            h = self.rng.choice(live)
            t = time.time()
            try:
                if len(self.shards) > 1 and self.rng.random() < 0.25:
                    dst_idx = self.rng.choice([idx for idx in range(len(self.shards)) if idx != h.shard])
                    amt = self.rng.randint(1, 5)
                    payload = {
                        "op": "withdraw_if",
                        "acct": "a",
                        "amt": amt,
                        "xshard": {"to": [dst_h.addr for dst_h in self.shards[dst_idx]], "acct": "d"},
                    }
                    eid = await h.call("write_op", payload)
                    if eid:
                        self.xshard_sent += 1
                        self.writes[eid] = [h, t, amt, "tentative"]
                    else:
                        self.in_doubt.append(amt)
                else:
                    r = self.rng.random()
                    if r < 0.05:
                        op = ("deposit", self.rng.choice("ab"), self.rng.randint(100, 500))
                        eid = await h.call("write", *op)
                        if eid:
                            self.writes[eid] = [h, t, 0, "tentative"]
                    else:
                        d = r < 0.525
                        op = ("deposit", "d", self.rng.randint(1, 9)) if d else ("withdraw_if", self.rng.choice("ab"), self.rng.randint(1, 60))
                        eid = await h.call("write", *op)
                        if eid:
                            self.writes[eid] = [h, t, op[2] if d else 0, "tentative"]
                        elif d:
                            self.in_doubt.append(op[2])
            except RfsaError:  # evicted or joining: refused, not acknowledged
                continue

    async def watch(self, stop):
        """Every second: d's checkpoint never goes down; resolve writes that became final."""
        while not stop.is_set():
            await asyncio.sleep(1)
            for h in self.hosts:
                if h in self.down:
                    continue
                s = await h.call("state")
                if s and s.get("checkpoint"):
                    # Under eviction/rejoin (--calm), an evicted node temporarily restores quorum snapshot before reemit_mono lands.
                    if s.get("id") in s.get("out", []):
                        self.low.pop(h.k, None)
                        continue
                    d = s["checkpoint"].get("d", 0)
                    if d < self.low.get(h.k, 0):
                        view = {k: s.get(k) for k in ("id", "epoch", "out", "peers", "delivered")}  # stale reply, or a real regression?
                        self.fail(f"{h.addr}: checkpoint of d went back from {self.low[h.k]} to {d}: {json.dumps(view)}")
                    self.low[h.k] = max(self.low.get(h.k, 0), d)
            await self.resolve(limit=500)

    async def feed(self, h, stop):
        """Time to final, from the daemon's own notice for each write it took (resubscribes after
        a restart)."""
        while not stop.is_set():
            try:
                c = await Client.connect(h.path)
                async for u in await c.updates():
                    w = self.writes.get(u.get("final"))
                    if w and w[0] is h and len(w) == 4:
                        w.append(time.time() - w[1])
            except (OSError, ConnectionError, TypeError):
                pass
            await asyncio.sleep(1)

    async def resolve(self, limit=None):
        """Ask each open write's origin what became of it. One pass at a time: the watcher's and a
        check's used to overlap, and a write both found final counted twice."""
        async with self.resolving:
            open_ = [(e, w) for e, w in self.writes.items() if w[3] == "tentative" and w[0] not in self.down][:limit]
            mute = set()  # not answering this pass: a timeout per write would stall a check for hours
            for eid, w in open_:
                if w[0] in mute:
                    continue
                s = await w[0].call("status", eid)
                if s is None:
                    mute.add(w[0])
                    continue
                if s["stage"] == "unknown":  # its origin lost it, or was replaced: ask the shard
                    others = [await h.call("status", eid) for h in self.shards[w[0].shard] if h is not w[0] and h not in self.down | mute]
                    s = next((o for o in others if o and o["stage"] not in ("tentative", "unknown")), s)
                    k = w[0].killed
                    held = any(o and o["stage"] == "tentative" for o in others)  # not lost: still settling
                    if s["stage"] == "unknown" and not held and k and 0 <= k - w[1] <= LOSS_WINDOW_S:
                        w[3] = "lost_at_crash"
                        self.lost_at_crash += 1
                        continue
                if s["stage"] in ("tentative", "unknown"):
                    continue
                w[3] = s["stage"]
                if s["stage"] == "final":
                    self.finals[w[0].k].append(eid)
                    if len(w) == 5:  # its origin's notice gave the time; else it was polled
                        self.final_lat.append(w[4])
                    if s["applied"] and w[2]:
                        self.applied_d += w[2]

    async def settle(self, label):
        """After a fault: every node agrees, every write is final or voided, d adds up."""
        t0, calm = time.time(), LOCAL_CALM_S if self.a.local else CALM_S
        self.quiet = True  # a consistent cut: no write lands between resolving and comparing
        try:
            await self._settle(label, t0, calm)
        finally:
            self.quiet = False

    async def _settle(self, label, t0, calm):
        await asyncio.sleep(0.5)  # writes already sent get their replies
        while True:
            await self.resolve()
            by_shard = [[await h.call("state") for h in hs] for hs in self.shards]
            shard_cps = [
                [json.dumps(s["checkpoint"], sort_keys=True) for s in st if s and "checkpoint" in s]
                for st in by_shard
            ]
            states_all = [s for st in by_shard for s in st]
            outboxes = sum((s.get("outbox", 0) if s else 1) for s in states_all)
            pending = sum(w[3] == "tentative" for w in self.writes.values())
            all_synced = (
                all(len(cps) == len(hs) and len(set(cps)) == 1 for cps, hs in zip(shard_cps, self.shards))
                and outboxes == 0
                and not pending
            )
            if all_synced:
                break
            if time.time() - t0 > calm:
                views = [{k: s.get(k) for k in ("id", "epoch", "out", "peers", "delivered", "checkpoint", "outbox")} if s else None
                         for s in states_all]
                self.fail(f"after {label}: not settled in {calm:.0f} s (outboxes={outboxes}, "
                          f"pending={pending}): {json.dumps(views)}")
                return
        d = sum(json.loads(cps[0]).get("d", 0) for cps in shard_cps)
        gap, in_doubt = d - self.applied_d, len(self.in_doubt)
        if gap and not 0 < gap <= sum(self.in_doubt):  # which deposits does some node see otherwise than counted?
            odd = []
            for e, w in self.writes.items():
                if w[2] and w[3] in ("final", "lost_at_crash") and len(odd) < 10:
                    views = [await h.call("status", e) for h in self.hosts]
                    counted = w[3] == "final"  # a node that forgot it (replaced, or past its checkpoint) says unknown
                    if any(v and v["stage"] != "unknown" and bool(v["stage"] == "final" and v.get("applied")) != counted
                           for v in views):
                        odd.append([e, w[0].addr, w[2], w[3], views])
            self.fail(f"after {label}: d is {d}, but the deposits that took effect add to {self.applied_d} "
                      f"(+ up to {sum(self.in_doubt)} sent without a reply); deposits some node sees otherwise "
                      f"than counted: {json.dumps(odd)}")
        # settled, so every deposit sent is decided; a mismatch is reported once, not at every check after
        self.applied_d, self.in_doubt = d, []
        lat = sorted(self.final_lat)
        q = lambda p: round(lat[min(len(lat) - 1, int(p * len(lat)))] * 1e3) if lat else None  # noqa: E731
        res = {h.addr: h.resources() for h in self.hosts}
        voided = sum(w[3] == "voided" for w in self.writes.values())
        self.log(event="settled", after=label, settle_s=round(time.time() - t0, 2), writes=len(self.writes),
                 voided=voided, lost_at_crash=self.lost_at_crash, in_doubt=in_doubt, xshard_sent=self.xshard_sent,
                 d=d, final_p50_ms=q(0.5), final_p99_ms=q(0.99), resources=res)
        self.final_lat = []
        # forget resolved writes, so a multi-day run doesn't grow
        self.writes = {e: w for e, w in self.writes.items() if w[3] == "tentative"}

    # --- faults: (name, apply, revert); each is held for `hold` seconds
    def faults(self):
        hs = self.rng.choice(self.shards)
        n = len(hs)
        loc = self.a.local
        root = not loc and self.cfg.get("root", True)  # else no sudo: the daemons' own commands

        async def ask(h, fn, *a):  # a control call that must work, or the fault didn't happen
            if await h.call(fn, *a) is None:
                raise RuntimeError(f"{h.addr}: {fn} got no answer")

        async def every(xs, f):  # past one that fails too: a heal must still reach the rest
            errs = []
            for x in xs:
                try:
                    await f(x)
                except Exception as e:  # noqa: BLE001
                    errs.append(str(e))
            if errs:
                raise RuntimeError("; ".join(errs))

        def netem(spec, loss):
            async def f():
                if loc:
                    subprocess.run(["tc", "qdisc", "replace", "dev", "lo", "root", "netem", "limit", "1000000",
                                    *spec.split()], check=True)
                elif root:
                    await every(self.hosts, lambda h: self._sh(h, f"sudo tc qdisc replace dev {h.spec.get('iface', 'wg0')} root netem {spec}"))
                else:
                    await every(self.hosts, lambda h: ask(h, "loss", loss))
            return f

        def cut(group):
            rules = []  # (host, iptables rule) added, so revert deletes exactly those

            async def on():  # the cut-off side keeps taking writes: they become final or voided
                others = [o for o in hs if o not in group]
                if not root:  # by node id, which changes when a node is replaced
                    gid, oid = [await h.node_id() for h in group], [await o.node_id() for o in others]
                    await every(group, lambda h: ask(h, "block", oid))
                    await every(others, lambda o: ask(o, "block", gid))
                    return
                for h in group:
                    for o in others:
                        ip = o.addr.rsplit(":", 1)[0]
                        for rule in (f"INPUT -s {ip} -j DROP", f"OUTPUT -d {ip} -j DROP"):
                            h.sh(f"sudo iptables -I {rule}", check=True)
                            rules.append((h, rule))

            async def off():
                if not root:
                    return await every(hs, lambda h: ask(h, "block", []))
                added = rules[::-1]
                rules.clear()
                await every(added, lambda r: self._sh(r[0], f"sudo iptables -D {r[1]}"))
            return on, off

        async def noop():
            pass

        victim = lambda: self.rng.randrange(n)  # noqa: E731
        out = []
        for p in (1, 5, 10, 15):
            out.append((f"loss {p}%", netem(f"delay 2ms loss {p}%", p / 100), netem("delay 1ms", 0.0)))
        k = victim()
        out.append((f"partition {hs[k].addr}", *cut([hs[k]])))
        if n >= 5:
            out.append(("split 2-3", *cut(hs[:2])))

        async def crash():
            h = hs[k]
            self.down.add(h)
            h.signal("KILL")

        async def restart():
            h = hs[k]
            h.start()  # as it was started: state.json wins over --id, --peers and --join
            await h.connect()
            self.down.discard(h)

        async def recover():
            """Back before its peers voted it out: what it serves now comes from its own disk."""
            await restart()
            h = hs[k]
            s = await h.call("state")
            if not s or s.get("checkpoint") is None:
                raise RuntimeError(f"{h.addr}: no state after restart")
            d, low = s["checkpoint"].get("d", 0), self.low.get(h.k, 0)
            if d < low:
                self.fail(f"{h.addr}: restarted with d's checkpoint at {d}, below the {low} it had")
            for eid in list(self.finals[h.k]):
                st = await h.call("status", eid)
                if st and st["stage"] in ("tentative", "voided"):  # "unknown": history a snapshot didn't carry
                    self.fail(f"{h.addr}: write {eid} was final before the kill -9, now {st['stage']}")
        # quick: back within --evict, so it recovers from its own disk; then long: voted out first
        short = self.cfg["evict"] / 1000 * self.rng.uniform(0.2, 0.5)
        out.append((f"kill -9 {hs[k].addr}, back quickly", crash, recover, short))
        out.append((f"kill -9 {hs[k].addr}", crash, restart))

        async def pause():
            self.down.add(hs[k])
            hs[k].signal("STOP")

        async def resume():
            hs[k].signal("CONT")
            self.down.discard(hs[k])
        out.append((f"SIGSTOP {hs[k].addr}", pause, resume))

        async def replace():
            h = hs[k]
            self.down.add(h)
            h.signal("KILL")
            h.sh(f"rm -rf {shlex.quote(h.data)}")
            await asyncio.sleep(self.cfg["evict"] / 1000 + self.cfg["retire"] / 1000 + 5)  # voted out, then retired

        async def rejoin():
            h = hs[k]
            self.low.pop(h.k, None)  # a new node: its checkpoint starts from the snapshot it gets
            self.finals.pop(h.k, None)
            seed = next(o for o in hs if o is not h)
            h.start(["--listen", h.addr, "--join", seed.addr])
            await h.connect()
            self.down.discard(h)
        out.append((f"replace {hs[k].addr}", replace, rejoin))
        if root:
            out.append((f"clock +30 s on {hs[k].addr}", lambda: self._sh(hs[k], "sudo date -s '+30 seconds'"),
                        lambda: self._sh(hs[k], "sudo date -s '-30 seconds'")))

            async def unfill():  # a daemon that can't write its log stops: start it again
                await self._sh(hs[k], f"rm -f {shlex.quote(hs[k].data)}/fill")
                if not hs[k].running():
                    await restart()
            out.append((f"disk full on {hs[k].addr}",
                        lambda: self._sh(hs[k], f"fallocate -l $(df --output=avail -B1 {shlex.quote(hs[k].data)} | tail -1) {shlex.quote(hs[k].data)}/fill"),
                        unfill))
            if self.a.reboot:
                out.append((f"reboot {hs[k].addr}", lambda: self._sh(hs[k], "sudo reboot"), restart))
        return out

    async def _sh(self, h, cmd):
        h.sh(cmd, check=True)

    async def run(self):
        self.resolving = asyncio.Lock()  # made in the loop: Python 3.9 binds a lock to it
        await self.boot()
        stop = asyncio.Event()
        bg = [asyncio.create_task(self.load(stop)), asyncio.create_task(self.watch(stop))]
        bg += [asyncio.create_task(self.feed(h, stop)) for h in self.hosts]
        for t in bg:  # a load or check task that ends early would leave the rest passing on nothing
            t.add_done_callback(lambda t: stop.is_set() or self.fail(
                f"harness task stopped: {'cancelled' if t.cancelled() else repr(t.exception())}"))
        end = time.time() + self.a.hours * 3600 + self.a.minutes * 60
        hold = 5.0 if self.a.local else 60.0
        try:
            await asyncio.sleep(hold)
            await self.settle("start")
            while time.time() < end:
                for name, apply, revert, *held in self.faults():
                    if time.time() >= end:
                        break
                    if self.a.faults and not any(name.startswith(f) for f in self.a.faults):
                        continue
                    self.log(event="fault", name=name)
                    try:
                        await apply()
                    except Exception as e:  # noqa: BLE001 - any way it failed, the fault didn't happen
                        self.fail(f"{name}: not applied: {e}")
                    await asyncio.sleep(held[0] if held else self.rng.uniform(hold / 2, hold * 1.5))
                    try:
                        await revert()
                    except Exception as e:  # noqa: BLE001
                        self.fail(f"{name}: not reverted: {e}")
                    self.log(event="reverted", name=name)
                    try:
                        await self.settle(name)
                    except Exception as e:  # noqa: BLE001 - a check that crashes fails; the run goes on
                        self.fail(f"after {name}: the check crashed: {e!r}")
        finally:
            stop.set()
            for t in bg:
                t.cancel()
            for h in self.hosts:
                h.signal("CONT")
                h.signal("KILL")
                if h.tunnel:
                    h.tunnel.kill()
        self.log(event="done", failures=len(self.failures))
        return 1 if self.failures else 0


def local_hosts(n, tmp, daemon, shards=1, calm=False, mono_keys=None):
    if n < shards * 2 or n % shards != 0:
        raise SystemExit(f"--local {n} cannot split cleanly into --shards {shards} (need n >= 2*shards, n % shards == 0)")
    per = n // shards
    ports = []
    for _ in range(n):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.bind(("127.0.0.1", 0))
        ports.append(s.getsockname()[1])
        s.close()
    key = os.path.join(tmp, "cluster.key")
    with open(key, "w") as f:
        f.write(secrets.token_hex(32))
    cfg = dict(
        key=key,
        evict=1000,
        retire=30000,
        accounts="d=0,a=100000000,b=100000000",
        calm=calm,
        mono_keys=(mono_keys or ("d" if calm else None)),
    )
    return cfg, [
        dict(addr=f"127.0.0.1:{p}", data=os.path.join(tmp, f"n{k}"), daemon=daemon, shard=k // per)
        for k, p in enumerate(ports)
    ]


def slurm_hosts(daemon, shards=1, calm=False, mono_keys=None):
    """One daemon per node of this SLURM job, reached over ssh (the driver runs on the first)."""
    job = os.environ["SLURM_JOB_ID"]
    nodes = subprocess.run(["scontrol", "show", "hostnames", os.environ["SLURM_JOB_NODELIST"]],
                           capture_output=True, text=True, check=True).stdout.split()
    n = len(nodes)
    if n < shards * 2 or n % shards != 0:
        raise SystemExit(f"{n} SLURM nodes cannot split cleanly into --shards {shards}")
    per = n // shards
    key = os.path.abspath(f"cluster_{job}.key")  # in the run folder, which every node sees
    with open(os.open(key, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as f:
        f.write(secrets.token_hex(32))
    port = 20000 + int(job) % 10000  # another job's daemons may share a node
    cfg = dict(
        key=key,
        evict=3000,
        retire=600000,
        accounts="d=0,a=100000000,b=100000000",
        root=False,
        calm=calm,
        mono_keys=(mono_keys or ("d" if calm else None)),
    )
    return cfg, [
        dict(ssh=h, addr=f"{socket.gethostbyname(h)}:{port}", data=f"/tmp/rfsa-{job}", daemon=daemon, shard=k // per)
        for k, h in enumerate(nodes)
    ]


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--config")
    ap.add_argument("--local", type=int, metavar="N", help="N daemons on this machine instead")
    ap.add_argument("--slurm", action="store_true", help="one daemon per node of this SLURM job")
    ap.add_argument("--daemon", default="rfsa-daemon/target/release/rfsa-daemon", help="for --local and --slurm")
    ap.add_argument("--shards", type=int, default=1, help="partition hosts into S equal shards with cross-shard transfers")
    ap.add_argument("--calm", action="store_true", help="enable CALM fast-finality on --mono-keys")
    ap.add_argument("--mono-keys", default=None, help="comma-separated monotonic keys (default 'd' with --calm)")
    ap.add_argument("--hours", type=float, default=0)
    ap.add_argument("--minutes", type=float, default=0)
    ap.add_argument("--rate", type=float, default=100.0, help="writes per second")
    ap.add_argument("--reboot", action="store_true", help="include rebooting a host")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--faults", nargs="+", help="only faults whose names start with these, e.g. partition kill")
    ap.add_argument("--out", default="soak.jsonl")
    a = ap.parse_args()
    if [bool(a.config), bool(a.local), a.slurm].count(True) != 1:
        raise SystemExit("give one of --config, --local, --slurm")
    if a.local and sys.platform == "linux" and not os.environ.get("RFSA_NETNS") and os.geteuid() != 0:
        os.environ["RFSA_NETNS"] = "1"  # a private namespace, where netem on lo needs no root
        os.execvp("unshare", ["unshare", "-rn", "sh", "-c", 'ip link set lo up && exec "$@"', "sh",
                              sys.executable, *sys.argv])
    with tempfile.TemporaryDirectory(prefix="rfsa-soak-") as tmp, open(a.out, "a") as out:
        if a.local:
            cfg, specs = local_hosts(a.local, tmp, os.path.abspath(a.daemon), a.shards, a.calm, a.mono_keys)
        elif a.slurm:
            cfg, specs = slurm_hosts(os.path.abspath(a.daemon), a.shards, a.calm, a.mono_keys)
        else:
            with open(a.config) as f:
                cfg = json.load(f)
            if a.calm:
                cfg["calm"] = True
                cfg["mono_keys"] = a.mono_keys or cfg.get("mono_keys") or "d"
            specs = cfg["hosts"]
        hosts = [Host(k, s, cfg, tmp) for k, s in enumerate(specs)]
        rc = asyncio.run(Soak(hosts, cfg, a, out).run())
        if a.slurm:  # keep each daemon's log, and leave nothing in the nodes' /tmp
            job = os.environ["SLURM_JOB_ID"]
            for k, h in enumerate(hosts):
                h.sh(f"cp {shlex.quote(h.data)}/daemon.log {shlex.quote(os.path.abspath(f'daemon_{job}_{k}.log'))}; "
                     f"rm -rf {shlex.quote(h.data)}")
        raise SystemExit(rc)


if __name__ == "__main__":
    main()
