"""Performance evaluation.  Start the server first, then e.g.:

    python -m bench.bench latency --host 127.0.0.1            # 1:1 latency, all 3 protocols
    python -m bench.bench scale   --host 127.0.0.1            # fan-out latency vs. group size
    python -m bench.bench all     --host <laptop-ip>          # everything, results -> bench/results.json

* latency : one sender, one receiver; the sender's clock stamps each message and the receiver
            computes (arrival - stamp). Both ends run in this process, so clocks agree exactly.
            Also reports the sender's request->ack round trip.
* scale   : N clients join one group; one sender posts M messages; every delivery's latency is
            recorded. Shows how latency and throughput degrade as active connections grow, and
            doubles as the group-chat (1:N fan-out) vs 1:1 comparison.
* burst   : the sender fires messages without waiting for acks -> sustained throughput.
"""
import argparse
import asyncio
import json
import statistics
import time

from clients.pyclient import make_client

PROTOS = ["ws", "sse", "tcp"]
PASSWORD = "bench-pass"


def stats(xs):
    xs = sorted(xs)
    return {"n": len(xs), "mean": statistics.fmean(xs), "median": xs[len(xs) // 2],
            "p95": xs[min(len(xs) - 1, int(len(xs) * 0.95))], "min": xs[0], "max": xs[-1]}


async def new_client(a, proto, user):
    c = make_client(proto, a.host, a.http_port, a.tcp_port)
    await c.connect()
    await c.auth(user, PASSWORD)
    return c


async def bench_latency(a, proto):
    tag = f"{proto}{int(time.time()) % 100000}"
    snd, rcv = await new_client(a, proto, f"lat_s_{tag}"), await new_client(a, proto, f"lat_r_{tag}")
    lat, rtt = [], []
    for _ in range(a.count + 10):
        t0 = time.perf_counter()
        ack = await snd.send_msg(rcv.user, repr(t0))
        t1 = time.perf_counter()
        m = await rcv.wait_msg(repr(t0))
        lat.append((time.perf_counter() - t0) * 1000)
        rtt.append((t1 - t0) * 1000)
    await snd.close(); await rcv.close()
    return {"proto": proto, "one_way_ms": stats(lat[10:]), "ack_rtt_ms": stats(rtt[10:])}   # drop warm-up


async def bench_scale(a, proto, n):
    tag = f"{proto}{n}x{int(time.time()) % 100000}"
    clients = []
    # connect in modest batches so the (deliberately slow) password hashing doesn't dominate
    for i in range(0, n, 20):
        clients += await asyncio.gather(*[new_client(a, proto, f"sc_{tag}_{j}") for j in range(i, min(n, i + 20))])
    sender = clients[0]
    gname = f"bench-{tag}"
    r = await sender.request({"op": "group_create", "name": gname, "members": [c.user for c in clients]})
    assert r["op"] == "users", r
    lat = []
    done = asyncio.Event()
    expected = a.msgs * (n - 1)

    async def listen(c):
        while True:
            m = await c.next_msg(timeout=30)
            if m["from"] == c.user or not m["body"].startswith("t="):
                continue
            lat.append((time.perf_counter() - float(m["body"][2:])) * 1000)
            if len(lat) >= expected:
                done.set()

    tasks = [asyncio.create_task(listen(c)) for c in clients[1:]] if n > 1 else []
    t_start = time.perf_counter()
    for _ in range(a.msgs):
        await sender.send_msg(gname, f"t={time.perf_counter()!r}", kind="group")
        if not a.burst:
            await asyncio.sleep(0.02)
    try:
        await asyncio.wait_for(done.wait(), 30)
    except asyncio.TimeoutError:
        pass
    elapsed = time.perf_counter() - t_start
    for t in tasks:
        t.cancel()
    lost = expected - len(lat)
    for c in clients:
        await c.close()
    return {"proto": proto, "clients": n, "deliveries": len(lat), "lost": lost,
            "latency_ms": stats(lat) if lat else None,
            "deliveries_per_s": len(lat) / elapsed if elapsed else 0}


def md_table(headers, rows):
    out = ["| " + " | ".join(headers) + " |", "|" + "|".join("---" for _ in headers) + "|"]
    out += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(out)


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["latency", "scale", "all"])
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--http-port", type=int, default=8080)
    ap.add_argument("--tcp-port", type=int, default=9000)
    ap.add_argument("--count", type=int, default=200, help="messages per latency run")
    ap.add_argument("--sizes", default="2,10,25,50,100", help="client counts for the scale test")
    ap.add_argument("--msgs", type=int, default=30, help="group messages per scale run")
    ap.add_argument("--burst", action="store_true", help="scale test without pacing (throughput)")
    ap.add_argument("--protos", default=",".join(PROTOS))
    a = ap.parse_args()
    protos = a.protos.split(",")
    results = {}
    if a.mode in ("latency", "all"):
        res = [await bench_latency(a, p) for p in protos]
        results["latency"] = res
        print("\n### 1:1 message latency (ms), %d messages\n" % a.count)
        print(md_table(["protocol", "mean", "median", "p95", "max", "send->ack mean"],
                       [[r["proto"], *(f"{r['one_way_ms'][k]:.2f}" for k in ("mean", "median", "p95", "max")),
                         f"{r['ack_rtt_ms']['mean']:.2f}"] for r in res]))
    if a.mode in ("scale", "all"):
        res = []
        for p in protos:
            for n in [int(x) for x in a.sizes.split(",")]:
                res.append(await bench_scale(a, p, n))
        results["scale"] = res
        print("\n### Group fan-out vs. number of active connections%s\n" % (" (burst)" if a.burst else ""))
        print(md_table(["protocol", "clients", "mean ms", "p95 ms", "deliveries/s", "lost"],
                       [[r["proto"], r["clients"], f"{r['latency_ms']['mean']:.2f}" if r["latency_ms"] else "-",
                         f"{r['latency_ms']['p95']:.2f}" if r["latency_ms"] else "-",
                         f"{r['deliveries_per_s']:.0f}", r["lost"]] for r in res]))
    with open("bench/results.json", "w") as f:
        json.dump(results, f, indent=2)
    print("\nraw results written to bench/results.json")


if __name__ == "__main__":
    asyncio.run(main())
