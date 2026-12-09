"""MSGP - a small custom application-layer protocol over a raw TCP socket.

Wire format (every frame, both directions):

     0      2      3      4              8
     +------+------+------+--------------+----------------+
     | 'MG' | ver  | type |  length (BE) |  payload bytes |
     +------+------+------+--------------+----------------+
       2 B    1 B    1 B       4 B           `length` B

  magic   : b"MG"  - lets the server reject garbage / wrong-protocol clients immediately
  ver     : 1
  type    : 1 DATA (payload = UTF-8 JSON frame, see hub.py)   2 PING   3 PONG   4 CLOSE
  length  : payload size, big-endian unsigned; frames over MAX_PAYLOAD are rejected

TCP is a byte stream with no message boundaries, so the fixed 8-byte header + explicit length
is what lets the receiver re-assemble exactly one message per frame ("message encapsulation").
Compared with WebSocket there is no HTTP upgrade handshake and no per-frame masking, so the
framing overhead is 8 bytes (vs 6-14) and connection setup costs one fewer round trip - but a
browser cannot open a raw TCP socket, so this protocol is used by native/CLI clients.
"""
import asyncio
import json
import struct

from .hub import Session, heartbeat

MAGIC = b"MG"
VERSION = 1
T_DATA, T_PING, T_PONG, T_CLOSE = 1, 2, 3, 4
HEADER = struct.Struct("!2sBBI")
MAX_PAYLOAD = 1 << 20
LOGIN_TIMEOUT = 30
HEARTBEAT = 25


class ProtocolError(Exception):
    pass


def encode(ftype, payload=b""):
    return HEADER.pack(MAGIC, VERSION, ftype, len(payload)) + payload


async def read_frame(reader):
    """Returns (type, payload). Raises IncompleteReadError on EOF, ProtocolError on bad data."""
    magic, ver, ftype, n = HEADER.unpack(await reader.readexactly(HEADER.size))
    if magic != MAGIC or ver != VERSION or ftype not in (1, 2, 3, 4) or n > MAX_PAYLOAD:
        raise ProtocolError("bad header")
    return ftype, (await reader.readexactly(n) if n else b"")


async def _pump(s, writer, m):
    while True:
        f = await s.q.get()
        op = f.get("op")
        if op == "__ping__":
            out = encode(T_PING)
        elif op == "__pong__":
            out = encode(T_PONG)
        else:
            out = encode(T_DATA, json.dumps(f, separators=(",", ":"), ensure_ascii=False).encode())
        writer.write(out)
        await writer.drain()
        m.add(bo=len(out))


async def serve_tcp(hub, reader, writer):
    """Handles one TCP client for its whole lifetime. Isolated: nothing here can affect others."""
    m = hub.m
    s = Session(hub, "tcp", writer.get_extra_info("peername"))
    s.abort = writer.close
    m.conns["tcp"] += 1
    m.total_connections += 1
    pump = asyncio.create_task(_pump(s, writer, m))
    beat = asyncio.create_task(heartbeat(s, HEARTBEAT))
    abrupt = False
    try:
        while True:
            try:
                ftype, payload = await asyncio.wait_for(
                    read_frame(reader), None if s.user else LOGIN_TIMEOUT)
            except asyncio.TimeoutError:
                break
            m.add(bi=HEADER.size + len(payload))
            if ftype == T_CLOSE:
                break
            if ftype == T_PING:
                s.push({"op": "__pong__"})
            elif ftype == T_DATA:
                try:
                    frame = json.loads(payload)
                except ValueError:
                    m.errors += 1
                    s.push({"op": "err", "error": "invalid json"})
                    continue
                await hub.on_frame(s, frame)
    except (ConnectionError, asyncio.IncompleteReadError):
        abrupt = True          # peer vanished without sending CLOSE
    except ProtocolError:
        m.errors += 1
    except Exception as e:     # pragma: no cover - last-resort isolation
        m.errors += 1
        print("tcp connection error:", repr(e))
    finally:
        if abrupt:
            m.abrupt += 1
        m.conns["tcp"] -= 1
        s.closed = True
        hub.detach(s)
        for t in (pump, beat):
            t.cancel()
        writer.close()
