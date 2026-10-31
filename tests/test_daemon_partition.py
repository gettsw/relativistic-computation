"""3-daemon partition/heal check:  python tests/test_daemon_partition.py [path/to/rfsa-daemon]

Partitions {0,1} | {2}, lands a conflicting withdraw_if on each side, heals, and times how long
the replicas take to agree. Only one withdrawal may survive the merge.
"""
import asyncio
import os
import pathlib
import secrets
import socket
import subprocess
import sys
import tempfile
import time

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "rfsa-client"))
from rfsa_client import Client  # noqa: E402

EXE = "rfsa-daemon.exe" if os.name == "nt" else "rfsa-daemon"


def find_daemon():
    if len(sys.argv) > 1:
        return os.path.abspath(sys.argv[1])
    for profile in ("release", "debug"):
        p = ROOT / "rfsa-daemon" / "target" / profile / EXE
        if p.exists():
            return str(p)
    raise SystemExit("rfsa-daemon not found; build it: cd rfsa-daemon && cargo build --release")


def free_udp_ports(n):
    socks = [socket.socket(socket.AF_INET, socket.SOCK_DGRAM) for _ in range(n)]
    for s in socks:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in socks]
    for s in socks:
        s.close()
    return ports


async def connect(path):
    for _ in range(100):
        try:
            return await Client.connect(path)
        except OSError:
            await asyncio.sleep(0.05)
    raise SystemExit(f"daemon socket {path} never appeared")


def view(s):
    return s["state"], s["delivered"]


async def states(clients):
    return [await c.state() for c in clients]


async def main(exe):
    ports = free_udp_ports(3)
    peers = ",".join(f"127.0.0.1:{p}" for p in ports)
    with tempfile.TemporaryDirectory(prefix="rfsa-partition-") as tmp:
        procs, clients, logs = [], [], []
        key = os.path.join(tmp, "cluster.key")
        with open(key, "w") as f:
            f.write(secrets.token_hex(32))
        try:
            for i, port in enumerate(ports):
                data = os.path.join(tmp, f"n{i}")
                path = rf"\\.\pipe\rfsa-part-{port}" if os.name == "nt" else os.path.join(tmp, f"n{i}.sock")
                args = ["--id", str(i), "--peers", peers, "--data", data, "--key-file", key,
                        "--accounts", "Alice=0", "--socket", path, "--hb", "50"]
                logs.append(open(os.path.join(tmp, f"n{i}.log"), "w"))
                procs.append(subprocess.Popen([exe, *args], stdin=subprocess.DEVNULL, stderr=logs[-1]))
                clients.append(await connect(path))
            c0, c1, c2 = clients

            print("[+] Cluster online. Setting initial state...")
            await c0.write("deposit", "Alice", 100)
            for _ in range(500):
                if all(s["state"] == {"Alice": 100} for s in await states(clients)):
                    break
                await asyncio.sleep(0.01)
            else:
                raise AssertionError("initial deposit never reached every node")

            print("[+] Partitioning {0,1} | {2}, withdrawing 80 on each side...")
            await c0.block([2])
            await c1.block([2])
            await c2.block([0, 1])
            await asyncio.gather(c0.write("withdraw_if", "Alice", 80), c2.write("withdraw_if", "Alice", 80))
            await asyncio.sleep(0.3)
            s0, s2 = await c0.state(), await c2.state()
            # each side saw only its own withdrawal, so both read 20 but hold different histories
            assert (s0["delivered"], s2["delivered"]) == (2, 2), f"partition leaked: {s0} {s2}"

            print("[+] Healing partition...")
            for c in clients:
                await c.block([])
            start = time.perf_counter()
            for _ in range(2000):  # poll every ~1 ms, give up after a few seconds
                ss = await states(clients)
                if view(ss[0]) == view(ss[1]) == view(ss[2]) and ss[0]["delivered"] == 3:
                    break
                await asyncio.sleep(0.001)
            else:
                raise AssertionError(f"no convergence after heal: {[view(s) for s in ss]}")
            elapsed_ms = (time.perf_counter() - start) * 1000
            print(f"[SUCCESS] Cluster converged identically in {elapsed_ms:.2f} ms (hb 50 ms)")

            assert ss[0]["state"] == {"Alice": 20}, ss[0]["state"]
            print("[SUCCESS] Deterministic conflict resolution verified (balance = 20).")
            for c in clients:
                await c.shutdown()
            for p in procs:
                assert p.wait(5) == 0
        finally:
            for c in clients:
                await c.close()
            for p in procs:
                p.kill()
                p.wait()
            for f in logs:
                f.close()


if __name__ == "__main__":
    asyncio.run(main(find_daemon()))
