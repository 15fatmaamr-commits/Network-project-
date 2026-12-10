"""SQLite persistence: users, auth tokens, groups, and the append-only message log.

Design notes
------------
* Every message gets a monotonically increasing `seq` (AUTOINCREMENT). Clients remember the
  highest `seq` they have seen and ask for "everything after seq N" when they reconnect.
  That single mechanism gives us offline sync with no loss.
* `msg_id` is a client-generated unique id with a UNIQUE constraint. If a client retries a
  send (e.g. the ack was lost), INSERT OR IGNORE makes the retry a no-op -> no duplication.
* The connection runs in autocommit mode (each statement is its own transaction) with WAL,
  so a message is durable before the sender is acknowledged.
"""
import secrets
import sqlite3
import time

SCHEMA = """
CREATE TABLE IF NOT EXISTS users(
    name TEXT PRIMARY KEY, salt BLOB NOT NULL, pw_hash BLOB NOT NULL, created REAL NOT NULL);
CREATE TABLE IF NOT EXISTS tokens(
    token TEXT PRIMARY KEY, user TEXT NOT NULL REFERENCES users(name));
CREATE TABLE IF NOT EXISTS groups(
    name TEXT PRIMARY KEY, owner TEXT NOT NULL, created REAL NOT NULL);
CREATE TABLE IF NOT EXISTS group_members(
    grp TEXT NOT NULL REFERENCES groups(name), user TEXT NOT NULL REFERENCES users(name),
    PRIMARY KEY(grp, user));
CREATE TABLE IF NOT EXISTS messages(
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    msg_id TEXT NOT NULL UNIQUE,
    sender TEXT NOT NULL,
    recipient TEXT NOT NULL,              -- a username (dm) or a group name (group)
    kind TEXT NOT NULL CHECK(kind IN ('dm','group')),
    body TEXT NOT NULL,
    ts REAL NOT NULL);
CREATE INDEX IF NOT EXISTS idx_msg_recipient ON messages(recipient, seq);
CREATE INDEX IF NOT EXISTS idx_msg_sender ON messages(sender, seq);
"""

# Everything a given user is allowed to see after `seq > ?`:
#   direct messages they sent or received + messages of groups they belong to.
HISTORY_SQL = """
SELECT seq, msg_id, sender, recipient, kind, body, ts FROM messages
WHERE seq > ? AND (
      (kind = 'dm' AND (sender = ? OR recipient = ?))
   OR (kind = 'group' AND recipient IN (SELECT grp FROM group_members WHERE user = ?)))
ORDER BY seq LIMIT ?
"""


class DB:
    def __init__(self, path=":memory:"):
        self.c = sqlite3.connect(path, isolation_level=None, check_same_thread=False)
        self.c.execute("PRAGMA journal_mode=WAL")
        self.c.execute("PRAGMA synchronous=NORMAL")
        self.c.execute("PRAGMA foreign_keys=ON")
        self.c.executescript(SCHEMA)

    # ---- users / auth -------------------------------------------------------------------
    def create_user(self, name, salt, pw_hash):
        try:
            self.c.execute("INSERT INTO users VALUES(?,?,?,?)", (name, salt, pw_hash, time.time()))
            return True
        except sqlite3.IntegrityError:
            return False

    def get_user(self, name):
        return self.c.execute("SELECT salt, pw_hash FROM users WHERE name=?", (name,)).fetchone()

    def user_exists(self, name):
        return self.c.execute("SELECT 1 FROM users WHERE name=?", (name,)).fetchone() is not None

    def token_for(self, user):
        row = self.c.execute("SELECT token FROM tokens WHERE user=?", (user,)).fetchone()
        if row:
            return row[0]
        tok = secrets.token_urlsafe(24)
        self.c.execute("INSERT INTO tokens VALUES(?,?)", (tok, user))
        return tok

    def user_for_token(self, token):
        row = self.c.execute("SELECT user FROM tokens WHERE token=?", (token,)).fetchone()
        return row[0] if row else None

    def list_users(self):
        return [r[0] for r in self.c.execute("SELECT name FROM users ORDER BY name")]

    def count_users(self):
        return self.c.execute("SELECT COUNT(*) FROM users").fetchone()[0]

    # ---- groups -------------------------------------------------------------------------
    def create_group(self, name, owner, members):
        try:
            self.c.execute("INSERT INTO groups VALUES(?,?,?)", (name, owner, time.time()))
        except sqlite3.IntegrityError:
            return False
        for u in set(members) | {owner}:
            self.add_member(name, u)
        return True

    def group_exists(self, name):
        return self.c.execute("SELECT 1 FROM groups WHERE name=?", (name,)).fetchone() is not None

    def add_member(self, grp, user):
        self.c.execute("INSERT OR IGNORE INTO group_members VALUES(?,?)", (grp, user))

    def members(self, grp):
        return [r[0] for r in self.c.execute("SELECT user FROM group_members WHERE grp=?", (grp,))]

    def is_member(self, grp, user):
        return self.c.execute("SELECT 1 FROM group_members WHERE grp=? AND user=?",
                              (grp, user)).fetchone() is not None

    def groups_of(self, user):
        return [{"name": g, "members": self.members(g)} for (g,) in self.c.execute(
            "SELECT grp FROM group_members WHERE user=? ORDER BY grp", (user,))]

    # ---- messages -----------------------------------------------------------------------
    def insert_message(self, msg_id, sender, recipient, kind, body, ts):
        """Returns (seq, inserted). inserted=False means this msg_id was already stored."""
        cur = self.c.execute(
            "INSERT OR IGNORE INTO messages(msg_id,sender,recipient,kind,body,ts) VALUES(?,?,?,?,?,?)",
            (msg_id, sender, recipient, kind, body, ts))
        if cur.rowcount == 1:
            return cur.lastrowid, True
        row = self.c.execute("SELECT seq FROM messages WHERE msg_id=?", (msg_id,)).fetchone()
        return row[0], False

    def history(self, user, since, limit):
        rows = self.c.execute(HISTORY_SQL, (since, user, user, user, limit)).fetchall()
        return [{"seq": r[0], "id": r[1], "from": r[2], "to": r[3], "kind": r[4],
                 "body": r[5], "ts": r[6]} for r in rows]

    def head_seq(self):
        row = self.c.execute("SELECT MAX(seq) FROM messages").fetchone()
        return row[0] or 0
