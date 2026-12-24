"""Save MongoDB progress and pending spreadsheet rows in the same transaction."""
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
import logging
import sqlite3
import threading
import time
import uuid

from bson import BSON

from settings import ConfigError

log = logging.getLogger("queue209")


IST = ZoneInfo("Asia/Kolkata")


def event_date(timestamp=None):
    """Return the start date of the 22:00–07:00 IST shift, or None during the day."""
    local = datetime.fromtimestamp(timestamp if timestamp is not None else time.time(), IST)
    if 7 <= local.hour < 22:
        return None
    start = local.date()
    if local.hour < 7:
        start -= timedelta(days=1)
    return start.isoformat()


def queue_key(doc):
    fields = [doc.get(k) for k in ("queueid", "username", "websitecode")]
    if any(v is None or not str(v).strip() for v in fields):
        return None
    return tuple(str(v).strip() for v in fields)


def doc_id(value):
    return BSON.encode({"_id": value})


@dataclass(frozen=True)
class Change:
    doc: bytes
    entered: bool
    key: tuple | None = None
    explicit: bool = False
    occurred: float | None = None


class Journal:
    def __init__(self, path, group_seconds=0.8):
        self.group_seconds = group_seconds
        self.lock = threading.Lock()
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.executescript("""
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS progress(
                server INTEGER PRIMARY KEY, source TEXT NOT NULL, token BLOB);
            CREATE TABLE IF NOT EXISTS poll_shift(
                server INTEGER PRIMARY KEY, shift TEXT);
            CREATE TABLE IF NOT EXISTS active(
                server INTEGER, doc BLOB, queueid TEXT, site TEXT, seed INTEGER,
                PRIMARY KEY(server, doc));
            CREATE TABLE IF NOT EXISTS tally(
                server INTEGER, queueid TEXT, site TEXT, last_seen REAL, n INTEGER,
                PRIMARY KEY(server, queueid, site));
            CREATE TABLE IF NOT EXISTS pending(
                id INTEGER PRIMARY KEY, server INTEGER, queueid TEXT, site TEXT,
                username TEXT, n INTEGER, started REAL, ready REAL, batch TEXT);
        """)
        # Migrate undelivered legacy rows without discarding resume tokens or receipts.
        with self.db:
            if "day" not in {r[1] for r in self.db.execute("PRAGMA table_info(pending)")}:
                self.db.execute("ALTER TABLE pending ADD COLUMN day TEXT")
                self.db.execute("DROP INDEX IF EXISTS open_group")
                self.db.create_function("event_date", 1, lambda ts:
                                        event_date(ts) or datetime.fromtimestamp(ts, IST).date().isoformat())
                self.db.execute("UPDATE pending SET day=event_date(started)")
            self.db.execute("""CREATE UNIQUE INDEX IF NOT EXISTS daily_group
                               ON pending(day,server,queueid,site) WHERE batch IS NULL""")

    def day_for(self, ticket):
        with self.transaction() as execute:
            return execute("SELECT day FROM pending WHERE batch=? LIMIT 1", (ticket,)).fetchone()[0]

    def close(self):
        self.db.close()

    @contextmanager
    def transaction(self):
        with self.lock, self.db:
            yield self.db.execute

    def checkpoint(self, server):
        with self.transaction() as execute:
            row = execute("SELECT source, token FROM progress WHERE server=?",
                          (server.number,)).fetchone()
            if row is None:
                return False, None
            if row[0] != server.identity:
                raise ConfigError(f"{server.name} changed endpoint or namespace. "
                                  "Check its settings and previous state before restarting.")
            return True, BSON(row[1]).decode() if row[1] else None

    @staticmethod
    def _save(execute, server, token):
        execute("INSERT OR REPLACE INTO progress VALUES(?,?,?)",
                (server.number, server.identity, BSON.encode(token) if token else None))

    def _enter(self, execute, number, change, now, seed=False):
        queueid, username, site = change.key or (None, None, None)
        execute("INSERT OR REPLACE INTO active VALUES(?,?,?,?,?)",
                (number, change.doc, queueid, site, seed))
        if seed:
            return
        if not change.key:
            log.warning("SERVER%d missing queueid, username or websitecode. Entry skipped.", number)
            return
        # Count the burst by event time, independently of network and Sheets latency.
        when = change.occurred if change.occurred is not None else now
        day = event_date(when)
        if day is None:
            # Keep membership and the stream checkpoint up to date while off shift.
            return
        group = (number, queueid, site)
        previous = execute("SELECT last_seen,n FROM tally WHERE server=? AND queueid=? AND site=?",
                           group).fetchone()
        n = 1
        if previous and 0 <= when - previous[0] <= self.group_seconds and event_date(previous[0]) == day:
            n += previous[1]
        execute("INSERT OR REPLACE INTO tally VALUES (?,?,?,?,?)", (*group, when, n))
        # A long-running burst can publish intermediate counts. Keep an in-flight
        # batch immutable during retries, and queue the latest value behind it.
        execute("""INSERT INTO pending(server,queueid,site,username,n,started,ready,day)
                   VALUES(?,?,?,?,?,?,?,?)
                   ON CONFLICT(day,server,queueid,site) WHERE batch IS NULL
                   DO UPDATE SET username=excluded.username,n=excluded.n,
                                 ready=min(started+0.25, excluded.ready)""",
                (*group, username, n, now, now + min(0.09, self.group_seconds), day))

    @staticmethod
    def _leave(execute, number, doc):
        identity = (number, doc)
        key = execute("SELECT queueid,site FROM active WHERE server=? AND doc=?", identity).fetchone()
        if key:
            # Even a rapid exit and return starts a fresh count.
            execute("DELETE FROM tally WHERE server=? AND queueid=? AND site=?", (number, *key))
            execute("DELETE FROM active WHERE server=? AND doc=?", identity)

    def snapshot(self, server, records, token=None):
        """Compare complete snapshots only. A failed query must never look like an exit."""
        known, _ = self.checkpoint(server)
        now = time.time()
        with self.transaction() as execute:
            if token is None:
                shift = event_date(now)
                last = execute("SELECT shift FROM poll_shift WHERE server=?", (server.number,)).fetchone()
                if last != (shift,):
                    # A fresh overnight baseline excludes entries that arrived during the day.
                    known = False
                    execute("DELETE FROM active WHERE server=?", (server.number,))
                    execute("DELETE FROM tally WHERE server=?", (server.number,))
                    execute("INSERT OR REPLACE INTO poll_shift VALUES(?,?)", (server.number, shift))
            old = {r[0] for r in execute("SELECT doc FROM active WHERE server=?", (server.number,))}
            for doc in old - records.keys():
                self._leave(execute, server.number, doc)
            for doc in records.keys() - old:
                self._enter(execute, server.number, Change(doc, True, records[doc]), now, seed=not known)
            self._save(execute, server, token)

    def changes(self, server, events, token):
        now = time.time()
        with self.transaction() as execute:
            for change in events:
                if not change.entered:
                    self._leave(execute, server.number, change.doc)
                    continue
                # Only the first baseline can contain unreported inserts/updates
                # already waiting on the stream. A recovery scan reports them itself.
                existing = execute("SELECT seed FROM active WHERE server=? AND doc=?",
                                   (server.number, change.doc)).fetchone()
                if existing and not (existing[0] and change.explicit):
                    continue
                self._enter(execute, server.number, change, now)
            self._save(execute, server, token)

    def batch(self, now=None):
        """Return the same immutable batch after a timeout or a process restart."""
        now = time.time() if now is None else now
        with self.transaction() as execute:
            prior = execute("SELECT batch FROM pending WHERE batch IS NOT NULL LIMIT 1").fetchone()
            if prior:
                ticket = prior[0]
            else:
                ticket = uuid.uuid4().hex
                size = execute("""UPDATE pending SET batch=? WHERE id IN
                                  (SELECT id FROM pending WHERE ready<=? AND day=(
                                      SELECT day FROM pending WHERE ready<=? ORDER BY id LIMIT 1)
                                   ORDER BY id LIMIT 500)""",
                               (ticket, now, now)).rowcount
                if not size:
                    return None
            rows = [list(row) for row in execute(
                "SELECT queueid,username,site,n,server FROM pending WHERE batch=? ORDER BY id", (ticket,))]
            return ticket, rows

    def acknowledge(self, ticket):
        with self.transaction() as execute:
            execute("DELETE FROM pending WHERE batch=?", (ticket,))
