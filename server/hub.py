"""The protocol-agnostic core of the chat server.

Every transport (WebSocket, SSE+HTTP, custom TCP "MSGP") turns its wire format into plain
dict "frames" and hands them to the Hub. The Hub never knows which protocol it is talking to,
so all three protocols share identical semantics (auth, routing, sync, de-duplication).

Frames client -> server               Frames server -> client
  register/login {user,pass|token}      ok {user,token,head}      err {error}
  send {id,kind,to,body}                ack {id,seq,dup}          msg {seq,id,from,to,kind,body,ts}
  sync {since}                          history {msgs,more,upto}  presence {user,online}
  users {}                              users {users,groups}      roster {}  (hint: re-fetch users)
  group_create {name,members}           pong {t}
  group_join {name}
  ping {t}
Any request may carry a `rid`; the reply echoes it.
"""
import asyncio
import hashlib
import hmac
import os
import re
import time
from collections import defaultdict

from .metrics import Metrics

USER_RE = re.compile(r"^[A-Za-z0-9_.-]{2,24}$")
GROUP_RE = re.compile(r"^[A-Za-z0-9_. -]{2,32}$")
PBKDF2_ITERS = int(os.environ.get("PBKDF2_ITERS", "100000"))
MAX_BODY = 4000          # max characters per message
MAX_QUEUE = 2000         # per-connection outbound backlog before we drop a slow client
HISTORY_PAGE = 500       # messages per history frame


class HubError(Exception):
    def __init__(self, msg, status=400):
        super().__init__(msg)
        self.status = status


def hash_pw(pw, salt):
    return hashlib.pbkdf2_hmac("sha256", pw.encode(), salt, PBKDF2_ITERS)


class Session:
    """One live connection. Outbound frames go through `q`; the transport's pump drains it."""

    def __init__(self, hub, proto, peer):
        self.hub, self.proto, self.peer = hub, proto, peer
        self.user = None
        self.q = asyncio.Queue()
        self.closed = False
        self.abort = lambda: None   # set by the transport: forcibly closes the socket

    def push(self, frame):
        if self.closed:
            return False
        if self.q.qsize() >= MAX_QUEUE:      # slow consumer: cut it loose, it can resync later
            self.closed = True
            self.hub.m.slow_dropped += 1
            self.abort()
            return False
        self.q.put_nowait(frame)
        return True


async def heartbeat(session, every):
    """Periodically asks the transport pump to emit a protocol-level ping."""
    while True:
        await asyncio.sleep(every)
        session.push({"op": "__ping__"})


class Hub:
    def __init__(self, db):
        self.db = db
        self.m = Metrics()
        self.by_user = defaultdict(set)   # username -> set of live Sessions

    # ---- presence / session registry ------------------------------------------------------
    def attach(self, s):
        first = not self.by_user[s.user]
        self.by_user[s.user].add(s)
        if first:
            self.broadcast({"op": "presence", "user": s.user, "online": True})

    def detach(self, s):
        if s.user is None or s not in self.by_user.get(s.user, ()):
            return
        self.by_user[s.user].discard(s)
        if not self.by_user[s.user]:
            del self.by_user[s.user]
            self.broadcast({"op": "presence", "user": s.user, "online": False})

    def broadcast(self, frame):
        for sessions in list(self.by_user.values()):
            for s in list(sessions):
                s.push(frame)

    def snapshot(self):
        d = self.m.snapshot()
        d["users_online"] = len(self.by_user)
        d["users_registered"] = self.db.count_users()
        d["db_head_seq"] = self.db.head_seq()
        return d

    # ---- authentication -------------------------------------------------------------------
    async def authenticate(self, f):
        """Returns (username, token) or raises HubError."""
        op, tok = f.get("op"), f.get("token")
        if op == "login" and isinstance(tok, str) and tok:
            user = self.db.user_for_token(tok)
            if not user:
                raise HubError("invalid token", 401)
            return user, tok
        if op not in ("register", "login"):
            raise HubError("login required", 401)
        user, pw = f.get("user"), f.get("pass")
        if not isinstance(user, str) or not isinstance(pw, str):
            raise HubError("user and pass are required")
        if op == "register":
            if not USER_RE.match(user):
                raise HubError("username must be 2-24 letters, digits, _ . -")
            if len(pw) < 4:
                raise HubError("password must be at least 4 characters")
            salt = os.urandom(16)
            h = await asyncio.to_thread(hash_pw, pw, salt)   # keep the event loop responsive
            if not self.db.create_user(user, salt, h):
                raise HubError("username taken", 409)
            self.broadcast({"op": "roster"})
        else:
            row = self.db.get_user(user)
            h = await asyncio.to_thread(hash_pw, pw, row[0] if row else bytes(16))
            if not row or not hmac.compare_digest(h, row[1]):
                raise HubError("wrong username or password", 401)
        return user, self.db.token_for(user)

    def ok_frame(self, user, token, proto, rid=None):
        f = {"op": "ok", "user": user, "token": token, "proto": proto, "head": self.db.head_seq()}
        if rid is not None:
            f["rid"] = rid
        return f

    # ---- frame dispatch -------------------------------------------------------------------
    async def on_frame(self, s, f):
        """Entry point for stream transports (WS, TCP): handles login then normal requests."""
        if not isinstance(f, dict):
            self.m.errors += 1
            s.push({"op": "err", "error": "frame must be a JSON object"})
            return
        if s.user is None:
            try:
                user, tok = await self.authenticate(f)
            except HubError as e:
                self.m.errors += 1
                s.push({"op": "err", "error": str(e), "rid": f.get("rid")})
                return
            s.user = user
            self.attach(s)
            s.push(self.ok_frame(user, tok, s.proto, f.get("rid")))
            return
        reply = self.handle(s.user, f)
        if reply is not None:
            s.push(reply)

    def handle(self, user, f):
        """Process one authenticated request; returns the reply frame (or None)."""
        rid = f.get("rid") if isinstance(f, dict) else None
        try:
            if not isinstance(f, dict):
                raise HubError("frame must be a JSON object")
            fn = getattr(self, "op_" + str(f.get("op")), None)
            if fn is None:
                raise HubError("unknown op")
            reply = fn(user, f)
        except HubError as e:
            self.m.errors += 1
            reply = {"op": "err", "error": str(e), "id": f.get("id") if isinstance(f, dict) else None}
        except Exception as e:  # never let a bad frame take the server down
            self.m.errors += 1
            print("internal error handling frame:", repr(e))
            reply = {"op": "err", "error": "internal error"}
        if reply is not None and rid is not None:
            reply["rid"] = rid
        return reply

    # ---- operations -----------------------------------------------------------------------
    def op_ping(self, user, f):
        return {"op": "pong", "t": f.get("t")}

    def op_send(self, user, f):
        mid, kind, to, body = f.get("id"), f.get("kind"), f.get("to"), f.get("body")
        if not isinstance(mid, str) or not 8 <= len(mid) <= 64:
            raise HubError("id must be a unique string (8-64 chars)")
        if not isinstance(body, str) or not body.strip():
            raise HubError("empty message")
        if len(body) > MAX_BODY:
            raise HubError("message too long")
        if kind == "dm":
            if not isinstance(to, str) or not self.db.user_exists(to):
                raise HubError("no such user")
            targets = {user, to}
        elif kind == "group":
            if not isinstance(to, str) or not self.db.is_member(to, user):
                raise HubError("not a member of that group")
            targets = set(self.db.members(to))
        else:
            raise HubError("kind must be 'dm' or 'group'")
        ts = time.time()
        seq, inserted = self.db.insert_message(mid, user, to, kind, body, ts)
        if inserted:   # a retried id is acknowledged again but never re-delivered
            msg = {"op": "msg", "seq": seq, "id": mid, "from": user, "to": to,
                   "kind": kind, "body": body, "ts": ts}
            out = 0
            for u in targets:
                for sess in list(self.by_user.get(u, ())):
                    if sess.push(msg):
                        out += 1
            self.m.add(mi=1, mo=out)
        return {"op": "ack", "id": mid, "seq": seq, "dup": not inserted}

    def op_sync(self, user, f):
        since = f.get("since", 0)
        if not isinstance(since, int) or since < 0:
            raise HubError("since must be a non-negative integer")
        rows = self.db.history(user, since, HISTORY_PAGE + 1)
        more = len(rows) > HISTORY_PAGE
        rows = rows[:HISTORY_PAGE]
        return {"op": "history", "msgs": rows, "more": more,
                "upto": rows[-1]["seq"] if rows else since, "head": self.db.head_seq()}

    def op_users(self, user, f):
        users = [{"name": n, "online": n in self.by_user} for n in self.db.list_users()]
        return {"op": "users", "users": users, "groups": self.db.groups_of(user)}

    def op_group_create(self, user, f):
        name, members = f.get("name"), f.get("members", [])
        if not isinstance(name, str) or not GROUP_RE.match(name):
            raise HubError("group name must be 2-32 letters, digits, spaces, _ . -")
        if not isinstance(members, list):
            raise HubError("members must be a list")
        members = [m for m in members if isinstance(m, str) and self.db.user_exists(m)]
        if not self.db.create_group(name, user, members):
            raise HubError("group name taken", 409)
        self.broadcast({"op": "roster"})
        return self.op_users(user, f)

    def op_group_join(self, user, f):
        name = f.get("name")
        if not isinstance(name, str) or not self.db.group_exists(name):
            raise HubError("no such group")
        self.db.add_member(name, user)
        self.broadcast({"op": "roster"})
        return self.op_users(user, f)
