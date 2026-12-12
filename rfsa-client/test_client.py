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


if __name__ == "__main__":
    # absolute: newer Pythons on Windows won't launch a bare relative path like a/b/daemon.exe
    asyncio.run(main(os.path.abspath(sys.argv[1])))
