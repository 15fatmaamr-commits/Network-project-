"""End-to-end checks mapped to the grading checklist.  Run:  python -m tests.test_smoke"""
import asyncio
import os
import tempfile

os.environ.setdefault("PBKDF2_ITERS", "1000")   # fast hashing for tests

from clients.pyclient import ClientError, make_client      # noqa: E402
from server.main import start_servers                      # noqa: E402

PASSED = []


def check(name, cond):
    assert cond, f"FAILED: {name}"
    PASSED.append(name)
    print("  ok  ", name)


async def main():
    tmp = tempfile.mkdtemp()
    hub, http_srv, tcp_srv = await start_servers("127.0.0.1", 0, 0, os.path.join(tmp, "t.db"))
    hp = http_srv.sockets[0].getsockname()[1]
    tp = tcp_srv.sockets[0].getsockname()[1]

    async def client(proto, user):
        c = make_client(proto, "127.0.0.1", hp, tp)
        await c.connect()
        await c.auth(user, "pw1234")
        return c

    # --- multiple simultaneous clients, three different protocols --------------------------
    alice = await client("ws", "alice")
    bob = await client("tcp", "bob")
    carol = await client("sse", "carol")
    check("3 clients on 3 protocols connected", hub.m.conns == {"ws": 1, "tcp": 1, "sse": 1})

    # --- bi-directional exchange, cross-protocol --------------------------------------------
    await alice.send_msg("bob", "hi bob")
    m = await bob.wait_msg("hi bob")
    check("ws -> tcp delivery", m["body"] == "hi bob" and m["from"] == "alice")
    await bob.send_msg("carol", "hi carol")
    m = await carol.wait_msg("hi carol")
    check("tcp -> sse delivery", m["body"] == "hi carol")
    await carol.send_msg("alice", "hi alice")
    m = await alice.wait_msg("hi alice")
    check("sse -> ws delivery", m["body"] == "hi alice")

    # --- distinct chat logs: carol must not see the alice<->bob DM --------------------------
    carol_hist = await carol.sync(0)
    check("DMs are private to their two users",
          [x["body"] for x in carol_hist] == ["hi carol", "hi alice"])

    # --- offline sync: bob disconnects, messages pile up, reconnect pulls them --------------
    bob_token = bob.token
    last = (await bob.sync(0))[-1]["seq"]
    await bob.close()
    await asyncio.sleep(0.1)
    for i in range(3):
        await alice.send_msg("bob", f"offline {i}")
    bob2 = make_client("ws", "127.0.0.1", hp, tp)       # reconnect over a *different* protocol
    await bob2.connect()
    await bob2.auth_token(bob_token)
    missed = await bob2.sync(last)
    check("offline messages synced on reconnect, in order",
          [x["body"] for x in missed] == ["offline 0", "offline 1", "offline 2"])

    # --- no duplication: retrying the same msg id is idempotent -----------------------------
    r1 = await alice.send_msg("bob", "once", msg_id="dedupe-test-0001")
    r2 = await alice.send_msg("bob", "once", msg_id="dedupe-test-0001")
    full = await bob2.sync(0)
    check("retried id acked twice, stored once",
          r1["seq"] == r2["seq"] and r2["dup"] and sum(x["body"] == "once" for x in full) == 1)
    await asyncio.sleep(0.1)
    got = []
    while not bob2.inbox.empty():
        got.append(bob2.inbox.get_nowait()["body"])
    check("retried id delivered live only once", got.count("once") == 1)

    # --- group chat + membership enforcement ------------------------------------------------
    dave = await client("tcp", "dave")
    r = await alice.request({"op": "group_create", "name": "study", "members": ["bob", "carol"]})
    check("group created", r["op"] == "users" and any(g["name"] == "study" for g in r["groups"]))
    alice.drain(); bob2.drain(); carol.drain(); dave.drain()
    await alice.send_msg("study", "hello group", kind="group")
    a, b, c = (await alice.wait_msg("hello group"), await bob2.wait_msg("hello group"),
               await carol.wait_msg("hello group"))
    check("group message reaches all members", a["body"] == b["body"] == c["body"] == "hello group")
    try:
        await dave.send_msg("study", "sneaky", kind="group")
        check("non-member blocked", False)
    except ClientError:
        check("non-member cannot post to group", True)
    check("non-member cannot read group history", all(x["kind"] != "group" for x in await dave.sync(0)))

    # --- graceful handling of an abruptly closed socket -------------------------------------
    before = hub.m.abrupt
    await carol.close(abrupt=True)
    await asyncio.sleep(0.2)
    await alice.send_msg("bob", "still works")
    m = await bob2.wait_msg("still works")
    check("server survives an abruptly closed client", m["body"] == "still works")
    check("online users updated after abort", "carol" not in hub.by_user)
    dave_abort = await client("ws", "erin")
    await dave_abort.close(abrupt=True)
    await asyncio.sleep(0.2)
    check("abrupt disconnect counted in metrics", hub.m.abrupt > before)

    # --- auth failures and garbage input don't crash anything -------------------------------
    bad = make_client("ws", "127.0.0.1", hp, tp)
    await bad.connect()
    try:
        await bad.auth("alice", "wrong-password")
        check("wrong password rejected", False)
    except ClientError:
        check("wrong password rejected", True)
    await bad.close()
    r_, w_ = await asyncio.open_connection("127.0.0.1", tp)
    w_.write(b"GET / HTTP/1.1\r\n\r\n")                 # HTTP spoken to the MSGP port
    await w_.drain()
    check("MSGP port rejects non-MSGP traffic", await r_.read(10) == b"")
    w_.close()
    check("server still serving after bad clients", (await bob2.request({"op": "ping", "t": 1}))["op"] == "pong")

    # --- metrics endpoint -------------------------------------------------------------------
    rr, ww = await asyncio.open_connection("127.0.0.1", hp)
    ww.write(b"GET /metrics HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
    await ww.drain()
    raw = await rr.read()
    check("/metrics served", b"messages_received" in raw and b"connections" in raw)

    # --- persistence survives a restart (message history across devices) --------------------
    n_before = len(await bob2.sync(0))
    for c_ in (alice, bob2, dave):
        await c_.close()
    http_srv.close(); tcp_srv.close()
    hub2, http2, tcp2 = await start_servers("127.0.0.1", 0, 0, os.path.join(tmp, "t.db"))
    hp2 = http2.sockets[0].getsockname()[1]
    again = make_client("ws", "127.0.0.1", hp2, 0)
    await again.connect()
    await again.auth_token(bob_token)
    check("history + token survive server restart", len(await again.sync(0)) == n_before)
    await again.close()

    print(f"\nAll {len(PASSED)} checks passed.")


if __name__ == "__main__":
    asyncio.run(main())
