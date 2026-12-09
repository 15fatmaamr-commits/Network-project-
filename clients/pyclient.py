"""Reference clients for all three protocols, sharing one tiny API. Used by tests and benchmarks.

    c = make_client("ws" | "tcp" | "sse", host, http_port, tcp_port)
    await c.connect(); await c.auth("alice", "secret")
    ack = await c.send_msg("bob", "hi")            # waits for the server's ack
    msg = await c.next_msg(timeout=5)              # next pushed chat message
"""
import asyncio
import base64
import json
import os
import struct
import uuid

from server import msgp
from server.http_ws import unmask


class ClientError(Exception):
    pass


class BaseClient:
    proto = "?"

    def __init__(self, host, port):
        self.host, self.port = host, port
        self.inbox = asyncio.Queue()    # pushed `msg` frames
        self.waiters = {}               # rid -> Future for request/response correlation
        self.user = self.token = None
        self.reader_task = None
        self.alive = False

    # ---- shared logic ---------------------------------------------------------------------
    def _dispatch(self, f):
        rid = f.get("rid")
        fut = self.waiters.pop(rid, None) if rid else None
        if fut is not None:
            if not fut.done():
                fut.set_result(f)
        elif f.get("op") == "msg":
            self.inbox.put_nowait(f)

    async def request(self, frame, timeout=10):
        rid = frame.setdefault("rid", uuid.uuid4().hex[:12])
        fut = asyncio.get_running_loop().create_future()
        self.waiters[rid] = fut
        try:
            await self.send_frame(frame)
            return await asyncio.wait_for(fut, timeout)
        finally:
            self.waiters.pop(rid, None)

    async def auth(self, user, pw):
        """Register, or log in if the name already exists."""
        r = await self.request({"op": "register", "user": user, "pass": pw})
        if r.get("op") == "err":
            if "taken" not in r.get("error", ""):
                raise ClientError(r["error"])
            r = await self.request({"op": "login", "user": user, "pass": pw})
            if r.get("op") == "err":
                raise ClientError(r["error"])
        self.user, self.token = user, r["token"]
        return r

    async def auth_token(self, token):
        r = await self.request({"op": "login", "token": token})
        if r.get("op") == "err":
            raise ClientError(r["error"])
        self.user, self.token = r["user"], token
        return r

    async def send_msg(self, to, body, kind="dm", msg_id=None):
        mid = msg_id or uuid.uuid4().hex
        r = await self.request({"op": "send", "id": mid, "kind": kind, "to": to,
                                "body": body, "rid": mid})
        if r.get("op") == "err":
            raise ClientError(r["error"])
        return r

    async def sync(self, since=0):
        """Fetch every message visible to this user after `since` (follows paging)."""
        out = []
        while True:
            r = await self.request({"op": "sync", "since": since})
            out += r["msgs"]
            since = r["upto"]
            if not r["more"]:
                return out

    async def next_msg(self, timeout=5):
        return await asyncio.wait_for(self.inbox.get(), timeout)

    async def wait_msg(self, body, timeout=5):
        """Wait for a pushed message with this exact body (skips unrelated/echoed messages)."""
        while True:
            m = await self.next_msg(timeout)
            if m["body"] == body:
                return m

    def drain(self):
        while not self.inbox.empty():
            self.inbox.get_nowait()


class WSClient(BaseClient):
    proto = "ws"

    async def connect(self):
        self.r, self.w = await asyncio.open_connection(self.host, self.port)
        key = base64.b64encode(os.urandom(16)).decode()
        self.w.write((f"GET /ws HTTP/1.1\r\nHost: {self.host}:{self.port}\r\nUpgrade: websocket\r\n"
                      f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\n"
                      f"Sec-WebSocket-Version: 13\r\n\r\n").encode())
        await self.w.drain()
        head = await self.r.readuntil(b"\r\n\r\n")
        if b" 101 " not in head.split(b"\r\n")[0]:
            raise ClientError("websocket upgrade refused")
        self.alive = True
        self.reader_task = asyncio.create_task(self._read())

    async def _read(self):
        try:
            while True:
                b1, b2 = await self.r.readexactly(2)
                op, n = b1 & 15, b2 & 0x7F
                if n == 126:
                    (n,) = struct.unpack("!H", await self.r.readexactly(2))
                elif n == 127:
                    (n,) = struct.unpack("!Q", await self.r.readexactly(8))
                data = await self.r.readexactly(n) if n else b""
                if op == 1:
                    self._dispatch(json.loads(data))
                elif op == 9:
                    self._write(10, data)
                elif op == 8:
                    break
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            self.alive = False

    def _write(self, op, payload=b""):
        mask, n = os.urandom(4), len(payload)
        head = bytes([0x80 | op])
        if n < 126:
            head += bytes([0x80 | n])
        elif n < 65536:
            head += bytes([0x80 | 126]) + struct.pack("!H", n)
        else:
            head += bytes([0x80 | 127]) + struct.pack("!Q", n)
        self.w.write(head + mask + (unmask(payload, mask) if n else b""))

    async def send_frame(self, f):
        self._write(1, json.dumps(f).encode())
        await self.w.drain()

    async def close(self, abrupt=False):
        if abrupt:
            self.w.transport.abort()
        else:
            self._write(8)
            self.w.close()
        if self.reader_task:
            self.reader_task.cancel()


class TCPClient(BaseClient):
    proto = "tcp"

    async def connect(self):
        self.r, self.w = await asyncio.open_connection(self.host, self.port)
        self.alive = True
        self.reader_task = asyncio.create_task(self._read())

    async def _read(self):
        try:
            while True:
                t, payload = await msgp.read_frame(self.r)
                if t == msgp.T_DATA:
                    self._dispatch(json.loads(payload))
                elif t == msgp.T_PING:
                    self.w.write(msgp.encode(msgp.T_PONG))
                elif t == msgp.T_CLOSE:
                    break
        except (asyncio.IncompleteReadError, ConnectionError, msgp.ProtocolError):
            pass
        finally:
            self.alive = False

    async def send_frame(self, f):
        self.w.write(msgp.encode(msgp.T_DATA, json.dumps(f).encode()))
        await self.w.drain()

    async def close(self, abrupt=False):
        if abrupt:
            self.w.transport.abort()
        else:
            self.w.write(msgp.encode(msgp.T_CLOSE))
            self.w.close()
        if self.reader_task:
            self.reader_task.cancel()


class SSEClient(BaseClient):
    """Pushes arrive on a long-lived GET /api/stream; requests are POSTs on a keep-alive socket."""
    proto = "sse"

    async def connect(self):
        self.hr, self.hw = await asyncio.open_connection(self.host, self.port)
        self.lock = asyncio.Lock()
        self.alive = True

    async def _http(self, method, path, body=None):
        async with self.lock:
            payload = json.dumps(body).encode() if body is not None else b""
            self.hw.write((f"{method} {path} HTTP/1.1\r\nHost: {self.host}\r\n"
                           f"Content-Type: application/json\r\nContent-Length: {len(payload)}\r\n\r\n"
                           ).encode() + payload)
            await self.hw.drain()
            head = await self.hr.readuntil(b"\r\n\r\n")
            status = int(head.split(b" ", 2)[1])
            length = 0
            for line in head.split(b"\r\n")[1:]:
                if line.lower().startswith(b"content-length:"):
                    length = int(line.split(b":")[1])
            data = await self.hr.readexactly(length) if length else b""
            return status, (json.loads(data) if data else {})

    async def auth(self, user, pw):
        st, r = await self._http("POST", "/api/register", {"user": user, "pass": pw})
        if st == 409:
            st, r = await self._http("POST", "/api/login", {"user": user, "pass": pw})
        if st != 200:
            raise ClientError(r.get("error", f"http {st}"))
        self.user, self.token = user, r["token"]
        await self._open_stream()
        return r

    async def auth_token(self, token):
        self.token = token
        await self._open_stream()
        st, r = await self._http("POST", f"/api/rpc?token={token}", {"op": "users"})
        if st != 200:
            raise ClientError(r.get("error", "invalid token"))
        return r

    async def _open_stream(self):
        self.sr, self.sw = await asyncio.open_connection(self.host, self.port)
        self.sw.write((f"GET /api/stream?token={self.token} HTTP/1.1\r\nHost: {self.host}\r\n"
                       f"Accept: text/event-stream\r\n\r\n").encode())
        await self.sw.drain()
        head = await self.sr.readuntil(b"\r\n\r\n")
        if b" 200 " not in head.split(b"\r\n")[0]:
            raise ClientError("stream refused")
        self._ready = asyncio.get_running_loop().create_future()
        self.reader_task = asyncio.create_task(self._read_stream())
        await asyncio.wait_for(self._ready, 5)

    async def _read_stream(self):
        try:
            while True:
                line = await self.sr.readline()
                if not line:
                    break
                if line.startswith(b"data: "):
                    f = json.loads(line[6:])
                    self._dispatch(f)
                    if f.get("op") == "ok" and not self._ready.done():
                        self._ready.set_result(True)
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            self.alive = False

    async def send_frame(self, f):
        st, r = await self._http("POST", f"/api/rpc?token={self.token}", f)
        if r:
            self._dispatch(r)

    async def close(self, abrupt=False):
        for w in (getattr(self, "sw", None), self.hw):
            if w is not None:
                w.transport.abort() if abrupt else w.close()
        if self.reader_task:
            self.reader_task.cancel()


def make_client(proto, host, http_port, tcp_port):
    if proto == "tcp":
        return TCPClient(host, tcp_port)
    return {"ws": WSClient, "sse": SSEClient}[proto](host, http_port)
