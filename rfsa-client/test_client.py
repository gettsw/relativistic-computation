"""End-to-end check against a real daemon:  python rfsa-client/test_client.py path/to/rfsa-daemon"""
import asyncio
import os
import secrets
import socket
import subprocess
import sys
import tempfile

from rfsa_client import Client, RfsaError


async def main(exe):
    data = tempfile.mkdtemp(prefix="rfsa-client-")
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    path = rf"\\.\pipe\rfsa-test-{port}" if os.name == "nt" else os.path.join(data, "rfsa.sock")
    key = os.path.join(data, "cluster.key")
    with open(key, "w") as f:
        f.write(secrets.token_hex(32))
    args = ["--id", "0", "--peers", f"127.0.0.1:{port}", "--data", data, "--key-file", key,
            "--accounts", "a=100", "--socket", path]
    proc = subprocess.Popen([exe, *args], stdin=subprocess.DEVNULL)  # no stdin: socket ingress only
    try:
        for _ in range(100):
            try:
                c = await Client.connect(path)
                break
            except OSError:
                await asyncio.sleep(0.05)
        else:
            raise SystemExit("daemon socket never appeared")
        async with c:
            feed = await c.updates()
            eid = await c.write("deposit", "a", 5)
            assert len(eid) == 32, eid
            msg = await asyncio.wait_for(anext(feed), 2)
            assert msg["event"]["id"] == eid and msg["event"]["payload"]["amt"] == 5, msg
            assert (await c.state())["state"] == {"a": 105}
            assert await c.final(eid) is True  # a cluster of one: final at the next compaction
            no = await c.write("withdraw_if", "a", 1000)
            assert (await c.status(no))["applied"] is False and await c.final(no) is False
            assert (await c.status("0" * 32))["stage"] == "unknown"
            try:
                await c.write("deposit", "nope", 1)
                raise AssertionError("unknown account accepted")
            except RfsaError:
                pass
            await c.shutdown()
        await feed.aclose()
        assert proc.wait(5) == 0
        assert os.path.exists(os.path.join(data, "state.json"))
        print("rfsa-client OK")
    finally:
        proc.kill()


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def pipe(port, data):
    return rf"\\.\pipe\rfsa-test-{port}" if os.name == "nt" else os.path.join(data, "rfsa.sock")


async def connect(path):
    for _ in range(100):
        try:
            return await Client.connect(path)
        except OSError:
            await asyncio.sleep(0.05)
    raise SystemExit("daemon socket never appeared")


async def backpressure(exe):
    """--max-unstable over the socket: node 0 starts before its peer exists, so nothing it writes
    can become final; a burst of retries past the cap is refused with "busy". Once node 1 starts
    (the partition heals) the backlog folds and the same client's writes go through again."""
    ports, cap = [free_port(), free_port()], 5
    peers = ",".join(f"127.0.0.1:{p}" for p in ports)
    datas = [tempfile.mkdtemp(prefix=f"rfsa-bp{i}-") for i in range(2)]
    paths = [pipe(p, d) for p, d in zip(ports, datas)]
    key = os.path.join(datas[0], "cluster.key")  # both nodes need the same one
    with open(key, "w") as f:
        f.write(secrets.token_hex(32))

    def spawn(i):
        args = ["--id", str(i), "--peers", peers, "--data", datas[i], "--key-file", key, "--accounts", "a=0",
                "--socket", paths[i], "--max-unstable", str(cap)]
        return subprocess.Popen([exe, *args], stdin=subprocess.DEVNULL)

    procs = [spawn(0)]
    try:
        async with await connect(paths[0]) as c:
            busy = 0
            for k in range(50):  # a client retrying flat out
                try:
                    await c.write("deposit", "a", 1)
                    assert k < cap, f"write {k} accepted past --max-unstable {cap}"
                except RfsaError as e:
                    assert str(e).startswith("busy"), e
                    busy += 1
            assert busy == 50 - cap, busy
            s = await c.state()
            assert s["state"] == {"a": cap} and s["checkpoint"] == {"a": 0}, s  # rejected writes left no trace

            procs.append(spawn(1))  # the peer appears: node 0's backlog can become final
            for _ in range(100):
                if (await c.state())["checkpoint"] == {"a": cap}:
                    break
                await asyncio.sleep(0.05)
            else:
                raise AssertionError(f"backlog never drained: {await c.state()}")
            await c.write("deposit", "a", 1)  # same process, same connection: accepted again
            await c.shutdown()
        assert procs[0].wait(5) == 0
        print("rfsa-client backpressure OK")
    finally:
        for p in procs:
            p.kill()


if __name__ == "__main__":
    # absolute: newer Pythons on Windows won't launch a bare relative path like a/b/daemon.exe
    exe = os.path.abspath(sys.argv[1])
    asyncio.run(main(exe))
    asyncio.run(backpressure(exe))
