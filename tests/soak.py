"""Soak test: a real cluster for hours or days, under a schedule of faults (ROADMAP.md, item 4).

    python tests/soak.py --config hosts.json --hours 72 --out soak.jsonl      # 3-5 machines over SSH
    python tests/soak.py --local 3 --minutes 10 --out soak.jsonl              # dry run on one Linux box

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
Faults (remote): loss 1/5/10/15% (netem on each host's iface), one node partitioned and (5 nodes) a
2-3 split (iptables), kill -9 then restart, SIGSTOP for 5-60 s, clock stepped +-30 s, the data disk
filled, a node replaced for good (killed, its data wiped, retired, a fresh one joins at its
address), and with --reboot a host rebooted. --local: partitions use the daemon's block command,
loss uses netem on lo inside a private network namespace, and clock, disk and reboot are skipped.
Hosts need passwordless sudo for tc, iptables, date and fallocate. Keep "retire" well above the
longest fault (90 s remote, 7.5 s local): a node cut off that long is retired, and by design never
rejoins under its old id. Exits 1 on any failed check.
"""
import argparse
import asyncio
import json
import os
import random
import secrets
import shlex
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


class Host:
    """One machine: runs a command there (over SSH, or here for --local) and owns its daemon."""

    def __init__(self, k, spec, cfg, tmp):
        self.k, self.spec, self.cfg = k, spec, cfg
        self.ssh, self.addr = spec.get("ssh"), spec["addr"]
        self.data, self.daemon = spec["data"], spec["daemon"]
        self.sock = spec.get("socket") or os.path.join(self.data, "rfsa.sock")
        self.proc = self.tunnel = None
        self.args, self.killed = [], None  # how the daemon was last started; when it was last killed
        self.client, self.lport = None, None
        self.lock = asyncio.Lock()  # one request in flight per connection
        self.path = None
        self.log = open(os.path.join(tmp, f"host{k}.log"), "a")

    def sh(self, cmd, check=False):
        """Run `cmd` on the host; its output."""
        argv = ["ssh", "-o", "BatchMode=yes", self.ssh, cmd] if self.ssh else ["sh", "-c", cmd]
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
        if self.ssh:
            line = " ".join(map(shlex.quote, argv))
            self.sh(f"mkdir -p {shlex.quote(self.data)}; nohup {line} </dev/null >>{shlex.quote(self.data)}/daemon.log 2>&1 &",
                    check=True)
        else:
            self.proc = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stderr=self.log)

    def signal(self, sig):
        if self.ssh:
            self.sh(f"pkill -{sig} -f {shlex.quote(self.daemon)}")
        elif self.proc and self.proc.poll() is None:
            os.kill(self.proc.pid, getattr(__import__("signal"), f"SIG{sig}"))
            if sig == "KILL":
                self.proc.wait()
        if sig == "KILL":
            self.killed = time.time()

    async def connect(self):
        if self.client:
            await self.client.close()
        self.client = None
        self.path = path = self.sock
        if self.ssh:  # forward a local port to the daemon's socket
            if not self.tunnel or self.tunnel.poll() is not None:
                s = socket.socket()
                s.bind(("127.0.0.1", 0))
                self.lport = s.getsockname()[1]
                s.close()
                self.tunnel = subprocess.Popen(["ssh", "-o", "BatchMode=yes", "-N", "-L",
                                                f"127.0.0.1:{self.lport}:{self.sock}", self.ssh])
            self.path = path = f"tcp:127.0.0.1:{self.lport}"
        for _ in range(200):
            try:
                self.client = await Client.connect(path)
                return
            except OSError:
                await asyncio.sleep(0.05)
        raise RuntimeError(f"{self.addr}: no daemon socket")

    async def call(self, fn, *a):
        """A client call, or None if the daemon is down or paused (it reconnects next time)."""
        async with self.lock:
            try:
                if not self.client:
                    await asyncio.wait_for(self.connect(), 5)
                return await asyncio.wait_for(getattr(self.client, fn)(*a), 2)
            except (OSError, ConnectionError, asyncio.TimeoutError, RuntimeError):
                if self.client:
                    await self.client.close()
                self.client = None
                return None

    def resources(self):
        """RSS (MB), open files, state.json size (KB) of the daemon, or None if it isn't running."""
        pid = "$(pgrep -f " + shlex.quote(self.daemon) + " | head -1)" if self.ssh else str(self.proc.pid if self.proc else 0)
        out = self.sh(f"p={pid}; [ -d /proc/$p ] && echo $(grep VmRSS /proc/$p/status | awk '{{print $2}}') "
                      f"$(ls /proc/$p/fd | wc -l) $(stat -c %s {shlex.quote(self.data)}/state.json 2>/dev/null || echo 0)")
        parts = out.split()
        return dict(rss_mb=int(parts[0]) / 1024, fds=int(parts[1]), state_kb=int(parts[2]) / 1024) if len(parts) == 3 else None


class Soak:
    def __init__(self, hosts, cfg, a, out):
        self.hosts, self.cfg, self.a, self.out = hosts, cfg, a, out
        self.rng = random.Random(a.seed)
        self.writes = {}       # id -> [host, t, amount on d (0: not a d deposit), stage]
        self.lost_at_crash = 0
        self.applied_d = 0     # deposits on d that took effect, as final
        self.low = {}          # host -> highest d checkpoint seen (it must never go down)
        self.failures, self.final_lat = [], []
        self.down = set()      # hosts whose daemon is stopped or paused for a fault
        self.quiet = False     # no new writes while a settle check runs

    def log(self, **row):
        row["t"] = round(time.time(), 3)
        self.out.write(json.dumps(row) + "\n")
        self.out.flush()
        print(json.dumps(row), flush=True)

    def fail(self, what):
        self.failures.append(what)
        self.log(event="FAIL", what=what)

    # --- cluster
    def peers(self):
        return ",".join(h.addr for h in self.hosts)

    async def boot(self):
        for k, h in enumerate(self.hosts):
            h.start(["--id", str(k), "--peers", self.peers()])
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
            d = self.rng.random() < 0.5
            op = ("deposit", "d", self.rng.randint(1, 9)) if d else ("withdraw_if", self.rng.choice("ab"), self.rng.randint(1, 60))
            t = time.time()
            try:
                eid = await h.call("write", *op)
            except RfsaError:  # evicted or joining: refused, not acknowledged
                continue
            if eid:
                self.writes[eid] = [h, t, op[2] if d else 0, "tentative"]

    async def watch(self, stop):
        """Every second: d's checkpoint never goes down; resolve writes that became final."""
        while not stop.is_set():
            await asyncio.sleep(1)
            for h in self.hosts:
                s = await h.call("state")
                if s and s.get("checkpoint"):
                    d = s["checkpoint"].get("d", 0)
                    if d < self.low.get(h.k, 0):
                        self.fail(f"{h.addr}: checkpoint of d went back from {self.low[h.k]} to {d}")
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
        """Ask each open write's origin what became of it."""
        open_ = [(e, w) for e, w in self.writes.items() if w[3] == "tentative"][:limit]
        for eid, w in open_:
            s = await w[0].call("status", eid)
            if s and s["stage"] == "unknown":  # its origin lost it, or was replaced: ask the others
                others = [await h.call("status", eid) for h in self.hosts if h is not w[0]]
                s = next((o for o in others if o and o["stage"] not in ("tentative", "unknown")), s)
                k = w[0].killed
                if s["stage"] == "unknown" and k and 0 <= k - w[1] <= LOSS_WINDOW_S:
                    w[3] = "lost_at_crash"
                    self.lost_at_crash += 1
                    continue
            if not s or s["stage"] in ("tentative", "unknown"):
                continue
            w[3] = s["stage"]
            if s["stage"] == "final":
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
            states = [await h.call("state") for h in self.hosts]
            cps = [json.dumps(s["checkpoint"], sort_keys=True) for s in states if s and "checkpoint" in s]
            pending = sum(w[3] == "tentative" for w in self.writes.values())
            if len(cps) == len(self.hosts) and len(set(cps)) == 1 and not pending:
                break
            if time.time() - t0 > calm:
                views = [{k: s.get(k) for k in ("id", "epoch", "out", "peers", "delivered", "checkpoint")} if s else None
                         for s in states]
                self.fail(f"after {label}: not settled in {calm:.0f} s ({len(set(cps))} checkpoints, "
                          f"{len(cps)}/{len(self.hosts)} answering, {pending} writes not final): {json.dumps(views)}")
                return
        d = json.loads(cps[0]).get("d", 0)
        if d != self.applied_d:
            self.fail(f"after {label}: d is {d}, but the deposits that took effect add to {self.applied_d}")
        lat = sorted(self.final_lat)
        q = lambda p: round(lat[min(len(lat) - 1, int(p * len(lat)))] * 1e3) if lat else None  # noqa: E731
        res = {h.addr: h.resources() for h in self.hosts}
        voided = sum(w[3] == "voided" for w in self.writes.values())
        self.log(event="settled", after=label, settle_s=round(time.time() - t0, 2), writes=len(self.writes),
                 voided=voided, lost_at_crash=self.lost_at_crash, d=d, final_p50_ms=q(0.5), final_p99_ms=q(0.99), resources=res)
        self.final_lat = []
        # forget resolved writes, so a multi-day run doesn't grow
        self.writes = {e: w for e, w in self.writes.items() if w[3] == "tentative"}

    # --- faults: (name, apply, revert); each is held for `hold` seconds
    def faults(self):
        hs, loc = self.hosts, self.a.local
        n = len(hs)

        def netem(spec):
            async def f():
                if loc:
                    subprocess.run(["tc", "qdisc", "replace", "dev", "lo", "root", "netem", "limit", "1000000",
                                    *spec.split()], check=True)
                else:
                    for h in hs:
                        h.sh(f"sudo tc qdisc replace dev {h.spec.get('iface', 'wg0')} root netem {spec}", check=True)
            return f

        def cut(group):
            async def on():  # the cut-off side keeps taking writes: they become final or voided
                for h in group:
                    others = [o for o in hs if o not in group]
                    if loc:
                        await h.call("block", [hs.index(o) for o in others])
                        for o in others:
                            await o.call("block", [hs.index(g) for g in group])
                    else:
                        for o in others:
                            ip = o.addr.rsplit(":", 1)[0]
                            h.sh(f"sudo iptables -I INPUT -s {ip} -j DROP; sudo iptables -I OUTPUT -d {ip} -j DROP", check=True)

            async def off():
                for h in hs:
                    if loc:
                        await h.call("block", [])
                    else:
                        h.sh("for c in INPUT OUTPUT; do while sudo iptables -D $c 1 2>/dev/null; do :; done; done")
            return on, off

        async def noop():
            pass

        victim = lambda: self.rng.randrange(n)  # noqa: E731
        out = []
        for p in (1, 5, 10, 15):
            out.append((f"loss {p}%", netem(f"delay 2ms loss {p}%"), netem("delay 1ms")))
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
            seed = next(o for o in hs if o is not h)
            h.start(["--listen", h.addr, "--join", seed.addr])
            await h.connect()
            self.down.discard(h)
        out.append((f"replace {hs[k].addr}", replace, rejoin))
        if not loc:
            out.append((f"clock +30 s on {hs[k].addr}", lambda: self._sh(hs[k], "sudo date -s '+30 seconds'"),
                        lambda: self._sh(hs[k], "sudo date -s '-30 seconds'")))
            out.append((f"disk full on {hs[k].addr}",
                        lambda: self._sh(hs[k], f"fallocate -l $(df --output=avail -B1 {shlex.quote(hs[k].data)} | tail -1) {shlex.quote(hs[k].data)}/fill"),
                        lambda: self._sh(hs[k], f"rm -f {shlex.quote(hs[k].data)}/fill")))
            if self.a.reboot:
                out.append((f"reboot {hs[k].addr}", lambda: self._sh(hs[k], "sudo reboot"), restart))
        return out

    async def _sh(self, h, cmd):
        h.sh(cmd)

    async def run(self):
        await self.boot()
        stop = asyncio.Event()
        bg = [asyncio.create_task(self.load(stop)), asyncio.create_task(self.watch(stop))]
        bg += [asyncio.create_task(self.feed(h, stop)) for h in self.hosts]
        end = time.time() + self.a.hours * 3600 + self.a.minutes * 60
        hold = 5.0 if self.a.local else 60.0
        try:
            await asyncio.sleep(hold)
            await self.settle("start")
            while time.time() < end:
                for name, apply, revert in self.faults():
                    if time.time() >= end:
                        break
                    if self.a.faults and not any(name.startswith(f) for f in self.a.faults):
                        continue
                    self.log(event="fault", name=name)
                    await apply()
                    await asyncio.sleep(self.rng.uniform(hold / 2, hold * 1.5))
                    await revert()
                    self.log(event="reverted", name=name)
                    await self.settle(name)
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


def local_hosts(n, tmp, daemon):
    ports = []
    for _ in range(n):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.bind(("127.0.0.1", 0))
        ports.append(s.getsockname()[1])
        s.close()
    key = os.path.join(tmp, "cluster.key")
    with open(key, "w") as f:
        f.write(secrets.token_hex(32))
    cfg = dict(key=key, evict=1000, retire=30000, accounts="d=0,a=1000,b=1000")
    return cfg, [dict(addr=f"127.0.0.1:{p}", data=os.path.join(tmp, f"n{k}"), daemon=daemon) for k, p in enumerate(ports)]


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--config")
    ap.add_argument("--local", type=int, metavar="N", help="N daemons on this machine instead")
    ap.add_argument("--daemon", default="rfsa-daemon/target/release/rfsa-daemon", help="for --local")
    ap.add_argument("--hours", type=float, default=0)
    ap.add_argument("--minutes", type=float, default=0)
    ap.add_argument("--rate", type=float, default=100.0, help="writes per second")
    ap.add_argument("--reboot", action="store_true", help="include rebooting a host")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--faults", nargs="+", help="only faults whose names start with these, e.g. partition kill")
    ap.add_argument("--out", default="soak.jsonl")
    a = ap.parse_args()
    if bool(a.config) == bool(a.local):
        raise SystemExit("give --config or --local")
    if a.local and sys.platform == "linux" and not os.environ.get("RFSA_NETNS") and os.geteuid() != 0:
        os.environ["RFSA_NETNS"] = "1"  # a private namespace, where netem on lo needs no root
        os.execvp("unshare", ["unshare", "-rn", "sh", "-c", 'ip link set lo up && exec "$@"', "sh",
                              sys.executable, *sys.argv])
    with tempfile.TemporaryDirectory(prefix="rfsa-soak-") as tmp, open(a.out, "a") as out:
        if a.local:
            cfg, specs = local_hosts(a.local, tmp, os.path.abspath(a.daemon))
        else:
            with open(a.config) as f:
                cfg = json.load(f)
            specs = cfg["hosts"]
        hosts = [Host(k, s, cfg, tmp) for k, s in enumerate(specs)]
        raise SystemExit(asyncio.run(Soak(hosts, cfg, a, out).run()))


if __name__ == "__main__":
    main()
