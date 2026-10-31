"""Real daemons under real packet loss (Linux):  python tests/test_daemon_chaos.py [path/to/rfsa-daemon]

Re-runs itself in a fresh network namespace (`unshare -rn`: no root needed), where `tc netem` on
the namespace's own loopback delays, reorders and drops every UDP/TCP packet between daemons; the
client talks over Unix sockets, which netem doesn't touch. For each profile: a fresh 5-node cluster,
Poisson writes at random nodes, then netem off and every node must hold every write with identical
balances. Durable = delivered on a majority, timed from the write call via each node's subscription.

    --profiles calm chaos severe [lan1 lan5 lan10 lan15]   --nodes 5 [20 50 ...]   --rate 200 (writes/s)
    --secs 5
Over the load window it also reports CPU used by all daemons (in cores), loopback bytes delivered
per node per second, and the namespace's UDP error counters: RcvbufErrors are datagrams dropped
because a daemon's receive buffer was full, on top of netem's deliberate loss.
Exits 1 if a write is lost or the nodes disagree.
"""
import argparse
import asyncio
import os
import random
import secrets
import subprocess
import sys
import tempfile
import time

import test_daemon_partition as part

# netem jitter is normal, not exponential like the simulator's; loss is independent per packet
PROFILES = {
    "calm": "delay 5ms",
    "chaos": "delay 100ms 50ms loss 10%",
    "severe": "delay 200ms 100ms loss 15%",
    # a LAN or a WireGuard tunnel inside one site, losing packets (ROADMAP.md item 5)
    "lan1": "delay 1ms loss 1%",
    "lan5": "delay 1ms loss 5%",
    "lan10": "delay 1ms loss 10%",
    "lan15": "delay 1ms loss 15%",
}
DEFAULT = ["calm", "chaos", "severe"]


def netem(spec):
    # one qdisc carries every daemon's traffic, so its default 1,000-packet queue would cap the whole
    # cluster at 1,000 packets in flight (10k/s at 100 ms) and fail sends: real links queue per link
    subprocess.run(["tc", "qdisc", "replace", "dev", "lo", "root", "netem", "limit", "1000000", *spec.split()],
                   check=True)


def pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(p / 100 * len(xs)))] if xs else float("nan")


def cpu_s(pid):
    with open(f"/proc/{pid}/stat") as f:
        fields = f.read().rsplit(")", 1)[1].split()  # after the command name, which may hold spaces
    return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")  # utime + stime


def udp_errors():
    with open("/proc/net/snmp") as f:
        head, vals = [line.split()[1:] for line in f if line.startswith("Udp:")]
    c = dict(zip(head, map(int, vals)))
    return {k: c[k] for k in ("InErrors", "RcvbufErrors", "SndbufErrors")}


def lo_bytes():
    with open("/proc/net/dev") as f:
        return next(int(line.split(":")[1].split()[0]) for line in f if line.strip().startswith("lo:"))


def peak_rss_kb(pid):
    with open(f"/proc/{pid}/status") as f:
        return next(int(line.split()[1]) for line in f if line.startswith("VmHWM"))


async def run(exe, profile, n, rate, secs, tmp):
    ports = part.free_udp_ports(n)
    peers = ",".join(f"127.0.0.1:{p}" for p in ports)
    procs, clients, logs, subs = [], [], [], []
    seen, sent = {}, {}  # event id -> [delivery times]; event id -> write call time
    origin, finals = {}, {}  # event id -> node written to; (node, event id) -> when it folded there
    key = os.path.join(tmp, "cluster.key")
    with open(key, "w") as f:
        f.write(secrets.token_hex(32))
    try:
        netem(PROFILES["calm"])
        for i in range(n):
            path = os.path.join(tmp, f"{n}{profile}{i}.sock")
            args = ["--id", str(i), "--peers", peers, "--data", os.path.join(tmp, f"{n}{profile}{i}"),
                    "--key-file", key, "--accounts", "a=0,b=0", "--socket", path, "--hb", "50"]
            logs.append(open(os.path.join(tmp, f"{n}{profile}{i}.log"), "w"))
            procs.append(subprocess.Popen([exe, *args], stdin=subprocess.DEVNULL, stderr=logs[-1]))
            clients.append(await part.connect(path))

        async def watch(i, c):
            async for u in await c.updates():
                if "event" in u:
                    seen.setdefault(u["event"]["id"], []).append(time.perf_counter())
                elif "final" in u:
                    finals[i, u["final"]] = time.perf_counter()
        subs = [asyncio.create_task(watch(i, c)) for i, c in enumerate(clients)]
        await asyncio.sleep(0.2)  # subscriptions are in place before any write

        netem(PROFILES[profile])
        cpu0, udp0, b0, t0 = sum(cpu_s(p.pid) for p in procs), udp_errors(), lo_bytes(), time.perf_counter()
        client0 = cpu_s(os.getpid())
        locks = [asyncio.Lock() for _ in clients]  # one request in flight per connection
        acks, rng = [], random.Random(1)

        async def write(i, op, acct, amt):
            async with locks[i]:
                t = time.perf_counter()
                eid = await clients[i].write(op, acct, amt)
                sent[eid], origin[eid] = t, i
                acks.append(time.perf_counter() - t)

        tasks, end = [], time.perf_counter() + secs
        while time.perf_counter() < end:
            await asyncio.sleep(rng.expovariate(rate))
            op = rng.choice(["deposit", "deposit", "withdraw", "withdraw_if"])
            tasks.append(asyncio.create_task(write(rng.randrange(n), op, rng.choice("ab"), rng.randint(1, 60))))
        await asyncio.gather(*tasks)
        wall = time.perf_counter() - t0
        cores = (sum(cpu_s(p.pid) for p in procs) - cpu0) / wall
        client = (cpu_s(os.getpid()) - client0) / wall  # near 1.0: the test client is the bottleneck
        udp = {k: v - udp0[k] for k, v in udp_errors().items()}
        kb_node_s = (lo_bytes() - b0) / 1024 / n / wall

        netem(PROFILES["calm"])  # heal, then every write must reach every node
        t_heal = time.perf_counter()
        while time.perf_counter() - t_heal < 15:
            ss = [await c.state() for c in clients]
            if all(s["delivered"] == len(sent) and s["state"] == ss[0]["state"] for s in ss):
                break
            await asyncio.sleep(0.01)
        settle = time.perf_counter() - t_heal
        # the slowest writes fold last: wait for every final notice, or the percentile leaves them out
        while time.perf_counter() - t_heal < 25 and any((origin[e], e) not in finals for e in sent):
            await asyncio.sleep(0.01)
        q = n // 2 + 1
        durable = [sorted(seen[e])[q - 1] - t for e, t in sent.items() if len(seen.get(e, ())) >= q]
        final = [finals[origin[e], e] - t for e, t in sent.items() if (origin[e], e) in finals]  # at the node written to
        no_final = len(sent) - len(final)  # notices never seen (a lagging subscriber drops some)
        return dict(profile=profile, nodes=n, cores=cores, client=client, kb_node_s=kb_node_s, udp=udp, writes=len(sent), durable_per_s=len(durable) / secs,
                    ack_p99=pct(acks, 99) * 1e3, p50=pct(durable, 50) * 1e3, p95=pct(durable, 95) * 1e3,
                    p99=pct(durable, 99) * 1e3, final50=pct(final, 50) * 1e3, final99=pct(final, 99) * 1e3, no_final=no_final, lost=len(sent) - sum(len(seen.get(e, ())) == n for e in sent),
                    converged=all(s["delivered"] == len(sent) and s["state"] == ss[0]["state"] for s in ss),
                    settle_ms=settle * 1e3, rss_mb=max(peak_rss_kb(p.pid) for p in procs) / 1024)
    finally:
        for t in subs:
            t.cancel()
        for c in clients:
            await c.close()
        for p in procs:
            p.kill()
            p.wait()
        for f in logs:
            f.close()


async def main(a):
    rows = []
    print("| nodes | profile | writes | durable/s | local ack p99 ms | durable p50 / p95 / p99 ms | final p50 / p99 ms "
          "| lost | converged | settle ms | peak RSS MB | CPU cores (client) | KB/node/s | UDP rcvbuf / sndbuf / in errors |"
          "\n|---:|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|")
    with tempfile.TemporaryDirectory(prefix="rfsa-chaos-") as tmp:
        for n in a.nodes:
            for profile in a.profiles:
                r = await run(a.daemon, profile, n, a.rate, a.secs, tmp)
                rows.append(r)
                u = r["udp"]
                unseen = f" ({r['no_final']} unseen)" if r["no_final"] else ""
                print(f"| {n} | {profile} | {r['writes']} | {r['durable_per_s']:.0f} | {r['ack_p99']:.1f} "
                      f"| {r['p50']:.0f} / {r['p95']:.0f} / {r['p99']:.0f} | {r['final50']:.0f} / {r['final99']:.0f}{unseen} "
                      f"| {r['lost']} | {r['converged']} "
                      f"| {r['settle_ms']:.0f} | {r['rss_mb']:.1f} | {r['cores']:.2f} ({r['client']:.2f}) | {r['kb_node_s']:.0f} "
                      f"| {u['RcvbufErrors']} / {u['SndbufErrors']} / {u['InErrors']} |", flush=True)
    bad = [f"{r['nodes']} nodes {r['profile']}" for r in rows if r["lost"] or not r["converged"]]
    if bad:
        print("FAIL: lost writes or divergence under", ", ".join(bad), file=sys.stderr)
    return 1 if bad else 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("daemon", nargs="?")
    ap.add_argument("--profiles", nargs="+", default=DEFAULT, choices=PROFILES)
    ap.add_argument("--nodes", type=int, nargs="+", default=[5])
    ap.add_argument("--rate", type=float, default=200.0)
    ap.add_argument("--secs", type=float, default=5.0)
    a = ap.parse_args()
    if sys.platform != "linux":
        raise SystemExit("needs Linux (tc netem, network namespaces)")
    if not os.environ.get("RFSA_NETNS"):  # into a private namespace, then set up its loopback
        os.environ["RFSA_NETNS"] = "1"
        os.execvp("unshare", ["unshare", "-rn", "sh", "-c", 'ip link set lo up && exec "$@"', "sh",
                              sys.executable, *sys.argv])
    os.environ.pop("RFSA_NETNS")
    sys.argv[1:] = [a.daemon] if a.daemon else []  # find_daemon reads argv
    a.daemon = part.find_daemon()
    raise SystemExit(asyncio.run(main(a)))
