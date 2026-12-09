# LAN Chat — Real-Time Client–Server Messaging (CSEN 503)

One laptop runs the server; each teammate's phone opens the web client over the same Wi-Fi.
Pure Python 3.10+ standard library on the server (no `pip install`), plain HTML/JS on the client.

## Run it (demo checklist)

1. `python -m server.main` — prints the phone URL, e.g. `http://192.168.1.23:8080/`
2. Phones join the **same Wi-Fi** and open that URL. Create an account, pick a chat, type.
3. `http://<laptop-ip>:8080/stats` — live metrics dashboard for the TA.
4. If a phone can't connect: allow Python through the laptop firewall (Windows: _Allow an app_, private network), and make sure the router has **client/AP isolation off** (phone hotspots work well).
5. Tests: `python -m tests.test_smoke` (20 end-to-end checks). Benchmarks: `python -m bench.bench all`.

## Architecture (bullets per IP-stack layer)

**Network / Link layer**

- Laptop and phones sit on one Wi-Fi LAN (same subnet, IPv4). Link layer is 802.11; frames reach the laptop by its MAC after ARP resolves its IP.
- Discovery: the server binds `0.0.0.0` (all interfaces), picks its LAN address with a UDP "connect" trick (no packet sent), and prints it. Clients are configured by typing that URL.
- Two listening ports: `8080` (HTTP, WebSocket, SSE) and `9000` (custom TCP protocol).

**Transport layer (TCP)**

- Every connection is a TCP stream via `asyncio` streams; one event loop serves all clients concurrently (simultaneous connections).
- Bi-directional exchange: any client can message any user/group; pushes go out the recipient's open connection(s).
- **No loss:** a message is committed to SQLite _before_ the sender is acked. Clients keep unacked messages (also in `localStorage`) and re-send after reconnect.
- **No duplication:** each message carries a client-generated `id` (UNIQUE in the DB). A retry is acked again but stored and delivered once; clients also key their log by `id`.
- **Offline sync:** every stored message has a global `seq`. A client remembers the highest `seq` it saw and on (re)connect sends `sync{since}`; the server returns everything newer that the user may see (paged, 500/frame). No manual refresh; works across protocols and devices.
- **Graceful failure:** each connection is its own task with its own `Session`; errors, resets or garbage input end only that connection (`finally` removes it, presence is updated). A client whose outbound queue exceeds 2000 frames is dropped, so it can't stall others.

**Application layer — three interchangeable protocols** (all carry the same JSON frames, handled by one protocol-agnostic `Hub`, so behaviour is identical)

| Protocol                                                       | Transport usage                                                                                                                                                                      | Used by                                                |
| -------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------ |
| **WebSocket** (RFC 6455, hand-implemented handshake + framing) | one full-duplex connection after an HTTP `Upgrade`; masked client frames, 2–14 B header                                                                                              | phone browser (default)                                |
| **SSE + HTTP**                                                 | `GET /api/stream` = one-way server push (`text/event-stream`); `POST /api/rpc` = each client request; token auth                                                                     | phone browser (toggle in UI)                           |
| **MSGP** (custom, `server/msgp.py`)                            | raw TCP; 8-byte header `magic "MG"`, version, type (DATA/PING/PONG/CLOSE), 4-byte length, then JSON payload — length-prefix framing re-creates message boundaries on the byte stream | native/CLI clients (`clients/pyclient.py`), benchmarks |

- Message encapsulation: JSON frames `send{id,kind,to,body}` → `ack{id,seq,dup}`; pushes `msg{seq,id,from,to,kind,body,ts}`; `sync/history`, `users`, `presence`, `ping/pong`. Requests carry a `rid` that replies echo. Malformed input returns `err` and never crashes the server.
- Heartbeats: server pings every 15–25 s; the web client pings every 5 s, measures RTT, and force-reconnects if no pong for 15 s (detects half-open Wi-Fi drops). Reconnect uses exponential backoff (1→8 s).
- UI: mobile-first; separate chat logs per person/group, unread badges, presence dots, a status line showing transport + live RTT, dashed bubbles for queued/unsent messages, cached history rendered instantly.
- Server metrics (`/metrics`, `/stats`, console every 5 s): active connections per protocol, users online, messages received/delivered, msgs/s and bytes/s in/out, errors, abrupt disconnects, slow clients dropped.

## Additional functionality (2 features)

1. **User registration + persistent storage.** Accounts with PBKDF2-SHA256 (salted, 100k iterations, hashed in a worker thread so the loop never blocks) and long-lived tokens; all users, groups and messages in SQLite (WAL). Log in from any device or protocol and `sync(0)` returns the full history; history survives server restarts (tested).
2. **Group chat.** Create a group with selected members or join by name; messages fan out to every member's sessions; membership is enforced on send _and_ on history reads (non-members can't read group traffic).

## Performance evaluation

Method: `bench/bench.py` runs real protocol clients against the live server; sender timestamps each message, receiver computes arrival − stamp (same process ⇒ same clock). First 10 messages are warm-up.
**The numbers below were measured on laptop loopback; re-run on your Wi-Fi with `--host <laptop-ip>` (and from a phone for the proximity test) and replace them before submitting.**

**1. Latency, 1:1 (ms, 200 messages)**

| protocol   | mean | median | p95  | max  |
| ---------- | ---- | ------ | ---- | ---- |
| WebSocket  | 0.39 | 0.32   | 0.51 | 8.98 |
| SSE + HTTP | 0.43 | 0.37   | 0.55 | 7.73 |
| MSGP (TCP) | 0.32 | 0.28   | 0.40 | 7.18 |

**2. Protocol comparison / 3. Scalability — group fan-out latency (ms) and deliveries/s, paced sender, 30 msgs**

| clients | WS mean / p95 | SSE mean / p95 | MSGP mean / p95 | WS deliveries/s |
| ------- | ------------- | -------------- | --------------- | --------------- |
| 2       | 0.65 / 0.97   | 1.12 / 1.58    | 0.79 / 1.05     | 47              |
| 10      | 1.09 / 1.58   | 1.37 / 1.94    | 1.21 / 1.70     | 417             |
| 25      | 2.31 / 3.06   | 2.22 / 2.82    | 1.93 / 2.42     | 1047            |
| 50      | 3.47 / 4.91   | 3.60 / 7.96    | 3.42 / 4.85     | 2021            |
| 100     | 6.25 / 8.27   | 6.97 / 12.47   | 5.83 / 8.22     | 3712            |

- Zero lost messages in every run (the `lost` column in the benchmark output).
- Burst mode (no pacing, 50 clients): ~14k–18k deliveries/s with zero loss.
- Takeaways: latency grows ~linearly with group size (the server serialises N writes per message in one Python thread); SSE's p95 is worst because each request is a full HTTP round trip with headers, while WS/MSGP reuse a framed stream. On loopback the gaps are small; Wi-Fi RTT (typically 2–20 ms) will dominate, so measure there.
- **Network conditions (do on the day):** read the RTT in the web client's status line standing next to vs. far from the router (e.g. 2 m vs. through two walls) and note the numbers here. The same procedure applies to a protocol comparison from a phone (toggle WebSocket ↔ SSE).
- Additional-feature comparison: 1:1 vs. group fan-out is the first table vs. the scalability table (a 2-client group ≈ 1:1 cost; 100 members ≈ 10× the per-message latency).

## Repository layout

```
server/hub.py       protocol-agnostic core: sessions, auth, routing, sync, de-dup, groups
server/http_ws.py   HTTP parser, WebSocket handshake+framing, SSE, metrics routes
server/msgp.py      custom TCP protocol (codec + server)
server/db.py        SQLite schema and queries     server/metrics.py   counters + rates
server/main.py      entry point (two listeners, LAN IP discovery)
web/index.html      mobile web client             web/stats.html      live metrics page
clients/pyclient.py reference clients for all 3 protocols
tests/test_smoke.py end-to-end checks            bench/bench.py      performance evaluation
```

## Design decisions & trade-offs

- **One `Hub`, many transports:** protocols differ only in framing, so semantics (auth, ordering, de-dup) can't diverge between them; adding a 4th protocol means writing a codec + pump.
- **Standard library only:** easy to run on any laptop; the WebSocket/HTTP code is small enough to explain line by line in the oral defense. Trade-off: single Python thread, no TLS (fine for a LAN demo).
- **Echo to sender's sessions:** the sender's own devices receive the message via the normal push path, which keeps multi-device logs identical and doubles as an ack.
- **Per-connection outbound queue + pump task:** a slow phone can't block the event loop or other clients.
- **Known limits:** no end-to-end encryption, no read receipts, tokens never expire, messages capped at 4000 chars.
