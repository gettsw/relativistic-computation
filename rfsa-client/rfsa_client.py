r"""Async client for rfsa-daemon's local socket (JSON lines, one reply per command).

    async with await Client.connect("/path/to/data/rfsa.sock") as c:   # or r"\\.\pipe\rfsa-7000"
        eid = await c.write("deposit", "a", 5)
        print((await c.state())["state"])
        async for msg in await c.updates():   # {"event": {...}} per delivery, {"lagged": n} if behind
            ...
"""
import asyncio
import json


class RfsaError(Exception):
    """The daemon rejected a command."""


async def _open(path):
    if path.startswith("\\\\.\\pipe\\"):  # Windows named pipe: needs the default Proactor loop
        loop = asyncio.get_running_loop()
        reader = asyncio.StreamReader(limit=2**20)
        proto = asyncio.StreamReaderProtocol(reader)
        transport, _ = await loop.create_pipe_connection(lambda: proto, path)
        return reader, asyncio.StreamWriter(transport, proto, reader, loop)
    return await asyncio.open_unix_connection(path, limit=2**20)


class Client:
    def __init__(self, path, reader, writer):
        self.path, self._r, self._w = path, reader, writer

    @classmethod
    async def connect(cls, path):
        return cls(path, *await _open(path))

    async def _call(self, **cmd):
        self._w.write(json.dumps(cmd).encode() + b"\n")
        await self._w.drain()
        line = await self._r.readline()
        if not line:
            raise ConnectionError("rfsa-daemon closed the connection")
        reply = json.loads(line)
        if "error" in reply:
            raise RfsaError(reply["error"])
        return reply

    async def write(self, op, acct, amt):
        """Bank ledger write (op: deposit | withdraw | withdraw_if); returns the event id."""
        return await self.write_op({"op": op, "acct": acct, "amt": amt})

    async def write_op(self, payload):
        """Any operation of the daemon's application (--app), as a dict; returns the event id."""
        return (await self._call(cmd="write", payload=payload))["id"]

    async def state(self):
        return await self._call(cmd="state")

    async def block(self, peers):
        """Partition this node from `peers` (node ids); [] heals."""
        await self._call(cmd="block", peers=list(peers))

    async def updates(self):
        """Subscribe on a dedicated connection; returns an async iterator of update dicts.
        Subscribed before this returns, so no delivery after it is missed."""
        sub = await Client.connect(self.path)
        await sub._call(cmd="subscribe")

        async def feed():
            async with sub:
                while line := await sub._r.readline():
                    yield json.loads(line)
        return feed()

    async def shutdown(self):
        """Ask the daemon to flush its state and exit; returns once it has closed the connection."""
        self._w.write(b'{"cmd": "shutdown"}\n')
        await self._w.drain()
        await self._r.read()

    async def close(self):
        self._w.close()
        try:
            await self._w.wait_closed()
        except (ConnectionError, OSError):
            pass

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        await self.close()
