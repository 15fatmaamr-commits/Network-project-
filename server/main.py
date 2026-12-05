"""Run the server:  python -m server.main [--http-port 8080] [--tcp-port 9000] [--db chat.db]"""
import argparse
import asyncio
import socket

from .db import DB
from .http_ws import HttpServer
from .hub import Hub
from .msgp import serve_tcp


async def start_servers(host="0.0.0.0", http_port=8080, tcp_port=9000, db_path=":memory:"):
    """Starts both listeners and returns (hub, http_server, tcp_server). Port 0 = pick a free port."""
    hub = Hub(DB(db_path))
    http = HttpServer(hub)
    http_srv = await asyncio.start_server(http.handle, host, http_port, limit=1 << 16)
    tcp_srv = await asyncio.start_server(lambda r, w: serve_tcp(hub, r, w), host, tcp_port)
    return hub, http_srv, tcp_srv


def lan_ip():
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("10.255.255.255", 1))   # no packet is sent; just selects the outbound interface
        return s.getsockname()[0]
    except OSError:
        return "127.0.0.1"
    finally:
        s.close()


async def stats_printer(hub, every=5):
    while True:
        await asyncio.sleep(every)
        d = hub.snapshot()
        c = d["connections"]
        print(f"[stats] conns={c['total']} (ws={c['ws']} sse={c['sse']} tcp={c['tcp']}) "
              f"in={d['messages_received']} out={d['messages_delivered']} "
              f"{d['msgs_in_per_s']}/s in, {d['msgs_out_per_s']}/s out, "
              f"errors={d['errors']} abrupt={d['abrupt_disconnects']}")


async def main():
    ap = argparse.ArgumentParser(description="Real-time messaging server")
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--http-port", type=int, default=8080, help="web client + WebSocket + SSE")
    ap.add_argument("--tcp-port", type=int, default=9000, help="custom MSGP protocol")
    ap.add_argument("--db", default="chat.db", help="SQLite file (use :memory: for a throwaway run)")
    a = ap.parse_args()
    hub, http_srv, tcp_srv = await start_servers(a.host, a.http_port, a.tcp_port, a.db)
    ip = lan_ip()
    print(f"Open on your phone (same Wi-Fi):  http://{ip}:{a.http_port}/")
    print(f"Live metrics dashboard:           http://{ip}:{a.http_port}/stats")
    print(f"Custom TCP protocol (MSGP):       {ip}:{a.tcp_port}")
    asyncio.create_task(stats_printer(hub))
    async with http_srv, tcp_srv:
        await asyncio.gather(http_srv.serve_forever(), tcp_srv.serve_forever())


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nbye")
