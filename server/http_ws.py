"""HTTP server + two browser-friendly chat protocols, all on one TCP port.

  GET  /              the mobile web client            GET /stats    live metrics dashboard
  GET  /metrics       metrics as JSON
  GET  /ws            WebSocket (RFC 6455) upgrade  -> protocol 1: full-duplex JSON frames
  GET  /api/stream    Server-Sent Events stream     \\
  POST /api/rpc       client requests (JSON)         > protocol 2: "SSE + HTTP" (one-way push
  POST /api/register|login                          /   channel + request/response POSTs)

Implemented directly on asyncio streams (standard library only) so the protocol mechanics
(HTTP parsing, the WebSocket handshake and framing, SSE) are visible and explainable.
"""
import asyncio
import base64
import hashlib
import json
import struct
import urllib.parse
from pathlib import Path

from .hub import HubError, Session, heartbeat

WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
WEB_DIR = Path(__file__).resolve().parent.parent / "web"
MAX_BODY = 1 << 20
MAX_WS_MSG = 1 << 20
LOGIN_TIMEOUT = 30
STATUS = {200: "OK", 204: "No Content", 400: "Bad Request", 401: "Unauthorized", 404: "Not Found",
          405: "Method Not Allowed", 409: "Conflict", 413: "Payload Too Large"}


def jdump(o):
    return json.dumps(o, separators=(",", ":"), ensure_ascii=False)


# --------------------------------------------------------------------------------------------
# HTTP plumbing
# --------------------------------------------------------------------------------------------
class BadRequest(Exception):
    pass


class Request:
    def __init__(self, method, target, headers, body, size):
        self.method, self.headers, self.body, self.size = method, headers, body, size
        parts = urllib.parse.urlsplit(target)
        self.path = parts.path
        self.query = {k: v[0] for k, v in urllib.parse.parse_qs(parts.query).items()}


async def read_request(reader):
    """Parse one HTTP/1.1 request. Returns None on a clean EOF."""
    try:
        line = await reader.readline()
        if not line:
            return None
        size = len(line)
        parts = line.decode("latin1").split()
        if len(parts) != 3:
            raise BadRequest("malformed request line")
        headers = {}
        while True:
            h = await reader.readline()
            size += len(h)
            if h in (b"\r\n", b"\n", b""):
                break
            k, _, v = h.decode("latin1").partition(":")
            headers[k.strip().lower()] = v.strip()
            if len(headers) > 100:
                raise BadRequest("too many headers")
        n = int(headers.get("content-length", "0") or 0)
        if n < 0 or n > MAX_BODY:
            raise BadRequest("body too large")
        body = await reader.readexactly(n) if n else b""
        return Request(parts[0], parts[1], headers, body, size + n)
    except (ValueError, asyncio.LimitOverrunError):
        raise BadRequest("malformed request")


def response(status, body=b"", ctype="text/plain; charset=utf-8", headers=None, keep=True):
    h = [f"HTTP/1.1 {status} {STATUS.get(status, '')}", f"Content-Type: {ctype}",
         f"Content-Length: {len(body)}", "Cache-Control: no-store",
         f"Connection: {'keep-alive' if keep else 'close'}"]
    h += [f"{k}: {v}" for k, v in (headers or {}).items()]
    return ("\r\n".join(h) + "\r\n\r\n").encode() + body


def json_response(status, obj, **kw):
    return response(status, jdump(obj).encode(), "application/json; charset=utf-8", **kw)


# --------------------------------------------------------------------------------------------
# WebSocket framing (RFC 6455)
# --------------------------------------------------------------------------------------------
class WSProtocolError(Exception):
    pass


def ws_encode(opcode, payload=b""):
    """Server -> client frames are never masked."""
    n = len(payload)
    head = bytes([0x80 | opcode])
    if n < 126:
        head += bytes([n])
    elif n < 65536:
        head += bytes([126]) + struct.pack("!H", n)
    else:
        head += bytes([127]) + struct.pack("!Q", n)
    return head + payload


def unmask(data, mask):
    n = len(data)
    m = (mask * (n // 4 + 1))[:n]
    return (int.from_bytes(data, "big") ^ int.from_bytes(m, "big")).to_bytes(n, "big")


async def ws_read_message(reader, s):
    """Reads one complete (possibly fragmented) text/binary message. None => peer sent Close."""
    buf, started = bytearray(), False
    while True:
        b1, b2 = await reader.readexactly(2)
        fin, op, masked, n = b1 & 0x80, b1 & 0x0F, b2 & 0x80, b2 & 0x7F
        if n == 126:
            (n,) = struct.unpack("!H", await reader.readexactly(2))
        elif n == 127:
            (n,) = struct.unpack("!Q", await reader.readexactly(8))
        if n > MAX_WS_MSG or not masked:       # RFC: client frames MUST be masked
            raise WSProtocolError("bad frame")
        mask = await reader.readexactly(4)
        data = unmask(await reader.readexactly(n), mask) if n else b""
        s.hub.m.add(bi=n + 6)
        if op >= 8:                            # control frames
            if not fin or n > 125:
                raise WSProtocolError("bad control frame")
            if op == 8:
                return None
            if op == 9:
                s.push({"op": "__pong__", "d": data})
            continue
        if op != 0:
            buf, started = bytearray(), True
        elif not started:
            raise WSProtocolError("unexpected continuation")
        buf += data
        if len(buf) > MAX_WS_MSG:
            raise WSProtocolError("message too large")
        if fin:
            return bytes(buf).decode("utf-8")


# --------------------------------------------------------------------------------------------
# Server
# --------------------------------------------------------------------------------------------
class HttpServer:
    def __init__(self, hub):
        self.hub = hub

    async def handle(self, reader, writer):
        """One TCP connection; loops for HTTP keep-alive until it upgrades or closes."""
        m = self.hub.m
        peer = writer.get_extra_info("peername")
        try:
            while True:
                try:
                    req = await asyncio.wait_for(read_request(reader), 120)
                except BadRequest as e:
                    writer.write(response(400, str(e).encode(), keep=False))
                    await writer.drain()
                    return
                if req is None:
                    return
                m.add(bi=req.size)
                if req.path == "/ws" and req.headers.get("upgrade", "").lower() == "websocket":
                    return await self.serve_ws(req, reader, writer, peer)
                if req.path == "/api/stream":
                    return await self.serve_sse(req, reader, writer, peer)
                out = await self.route(req)
                writer.write(out)
                m.add(bo=len(out))
                await writer.drain()
                if req.headers.get("connection", "").lower() == "close":
                    return
        except (asyncio.TimeoutError, ConnectionError, asyncio.IncompleteReadError):
            pass
        except Exception as e:  # pragma: no cover - last-resort isolation
            m.errors += 1
            print("http connection error:", repr(e))
        finally:
            writer.close()

    # ---- plain HTTP routes ----------------------------------------------------------------
    def static(self, name):
        try:
            return response(200, (WEB_DIR / name).read_bytes(), "text/html; charset=utf-8")
        except OSError:
            return response(404, b"missing web file")

    @staticmethod
    def json_body(req):
        try:
            f = json.loads(req.body or b"{}")
        except ValueError:
            raise HubError("invalid json")
        if not isinstance(f, dict):
            raise HubError("body must be a JSON object")
        return f

    async def route(self, req):
        hub, p = self.hub, req.path
        try:
            if req.method == "GET":
                if p == "/":
                    return self.static("index.html")
                if p == "/stats":
                    return self.static("stats.html")
                if p == "/metrics":
                    return json_response(200, hub.snapshot(), headers={"Access-Control-Allow-Origin": "*"})
                if p == "/favicon.ico":
                    return response(204)
                return response(404, b"not found")
            if req.method == "POST":
                if p in ("/api/register", "/api/login"):
                    f = self.json_body(req)
                    f["op"] = p.rsplit("/", 1)[1]
                    user, tok = await hub.authenticate(f)
                    return json_response(200, hub.ok_frame(user, tok, "http"))
                if p == "/api/rpc":
                    user = hub.db.user_for_token(req.query.get("token", ""))
                    if not user:
                        return json_response(401, {"op": "err", "error": "invalid token"})
                    return json_response(200, hub.handle(user, self.json_body(req)) or {})
            return response(405, b"method not allowed")
        except HubError as e:
            hub.m.errors += 1
            return json_response(e.status, {"op": "err", "error": str(e)})

    # ---- protocol 1: WebSocket ------------------------------------------------------------
    async def serve_ws(self, req, reader, writer, peer):
        hub, m = self.hub, self.hub.m
        key = req.headers.get("sec-websocket-key")
        if not key:
            writer.write(response(400, b"missing Sec-WebSocket-Key", keep=False))
            await writer.drain()
            return
        accept = base64.b64encode(hashlib.sha1((key + WS_GUID).encode()).digest()).decode()
        writer.write(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
                      "Connection: Upgrade\r\nSec-WebSocket-Accept: " + accept + "\r\n\r\n").encode())
        await writer.drain()

        s = Session(hub, "ws", peer)
        s.abort = writer.close
        m.conns["ws"] += 1
        m.total_connections += 1
        pump = asyncio.create_task(self._ws_pump(s, writer))
        beat = asyncio.create_task(heartbeat(s, 25))
        abrupt = got_close = False
        try:
            while True:
                try:
                    text = await asyncio.wait_for(ws_read_message(reader, s),
                                                  None if s.user else LOGIN_TIMEOUT)
                except asyncio.TimeoutError:
                    break
                if text is None:
                    got_close = True
                    break
                try:
                    frame = json.loads(text)
                except ValueError:
                    m.errors += 1
                    s.push({"op": "err", "error": "invalid json"})
                    continue
                await hub.on_frame(s, frame)
        except (ConnectionError, asyncio.IncompleteReadError):
            abrupt = True
        except (WSProtocolError, ValueError):
            m.errors += 1
        except Exception as e:  # pragma: no cover
            m.errors += 1
            print("ws connection error:", repr(e))
        finally:
            if abrupt:
                m.abrupt += 1
            if got_close:
                try:
                    writer.write(ws_encode(8))
                except Exception:
                    pass
            m.conns["ws"] -= 1
            s.closed = True
            hub.detach(s)
            for t in (pump, beat):
                t.cancel()
            writer.close()

    async def _ws_pump(self, s, writer):
        m = self.hub.m
        while True:
            f = await s.q.get()
            op = f.get("op")
            if op == "__ping__":
                out = ws_encode(9)
            elif op == "__pong__":
                out = ws_encode(10, f["d"])
            else:
                out = ws_encode(1, jdump(f).encode())
            writer.write(out)
            await writer.drain()
            m.add(bo=len(out))

    # ---- protocol 2: Server-Sent Events (+ POST /api/rpc for requests) --------------------
    async def serve_sse(self, req, reader, writer, peer):
        hub, m = self.hub, self.hub.m
        token = req.query.get("token", "")
        user = hub.db.user_for_token(token)
        if not user:
            writer.write(json_response(401, {"op": "err", "error": "invalid token"}, keep=False))
            await writer.drain()
            return
        s = Session(hub, "sse", peer)
        s.user = user
        s.abort = writer.close
        writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-store\r\n"
                     b"Connection: keep-alive\r\nX-Accel-Buffering: no\r\n\r\nretry: 2000\r\n\r\n")
        await writer.drain()
        m.conns["sse"] += 1
        m.total_connections += 1
        hub.attach(s)
        s.push(hub.ok_frame(user, token, "sse"))
        pump = asyncio.create_task(self._sse_pump(s, writer))
        beat = asyncio.create_task(heartbeat(s, 15))
        eof = asyncio.create_task(reader.read(1))      # completes when the client goes away
        try:
            done, _ = await asyncio.wait({pump, eof}, return_when=asyncio.FIRST_COMPLETED)
            if pump in done and not pump.cancelled() and isinstance(pump.exception(), ConnectionError):
                m.abrupt += 1
        except Exception as e:  # pragma: no cover
            m.errors += 1
            print("sse connection error:", repr(e))
        finally:
            m.conns["sse"] -= 1
            s.closed = True
            hub.detach(s)
            for t in (pump, beat, eof):
                t.cancel()
            writer.close()

    async def _sse_pump(self, s, writer):
        m = self.hub.m
        while True:
            f = await s.q.get()
            data = b": hb\n\n" if f.get("op") == "__ping__" else b"data: " + jdump(f).encode() + b"\n\n"
            writer.write(data)
            await writer.drain()
            m.add(bo=len(data))
