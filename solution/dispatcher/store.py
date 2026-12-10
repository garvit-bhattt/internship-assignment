"""SQLite persistence: the single source of truth that makes a `kill -9` survivable.

Two tables carry the design:

  leads  one row per (campaign, lead). `state` is the lifecycle position:
           pending      waiting to be dialled (see klass / due_at)
           active       has a call in `intent` or `accepted`
           completed | exhausted | dnd_blocked      final (R9)
  calls  one row per dial attempt, created as an `intent` BEFORE we talk to the provider.
           intent    "we are about to POST"; outcome at the provider unknown
           accepted  provider accepted it (201/200), result not yet known
           ended     result received (webhook or poll)

A call in `intent` or `accepted` holds a tenant concurrency slot and its phone's lock. The
database itself refuses a second such call for the same phone, and a second call for the same
(lead, attempt number): the invariants don't rely on application code being bug-free.

All writes happen inside `txn()` (BEGIN IMMEDIATE), so they are atomic and, when several
processes share the file, serialised. Methods are synchronous and contain no `await`, so inside
one asyncio process they can never interleave.
"""
from __future__ import annotations

import sqlite3
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Collection, Iterable, Iterator, Optional

from .config import LeadRow

OPEN_CALL_STATES = "('intent','accepted')"

SCHEMA = f"""
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);

CREATE TABLE IF NOT EXISTS leads (
    campaign_id TEXT NOT NULL,
    lead_id     TEXT NOT NULL,
    tenant_id   TEXT NOT NULL,
    phone       TEXT NOT NULL,
    seq         INTEGER NOT NULL,
    state       TEXT NOT NULL DEFAULT 'pending'
                CHECK (state IN ('pending','active','completed','exhausted','dnd_blocked')),
    klass       INTEGER NOT NULL DEFAULT 2,      -- 0 callback, 1 retry, 2 fresh
    due_at      REAL NOT NULL DEFAULT 0,         -- earliest sim time we may dial (window-adjusted)
    attempts    INTEGER NOT NULL DEFAULT 0,      -- calls the provider accepted
    last_status TEXT NOT NULL DEFAULT '',
    last_disposition TEXT NOT NULL DEFAULT '',
    last_ended_at REAL,
    PRIMARY KEY (campaign_id, lead_id)
);
CREATE INDEX IF NOT EXISTS leads_queue ON leads (state, klass, due_at, seq);
CREATE INDEX IF NOT EXISTS leads_phone ON leads (phone);

CREATE TABLE IF NOT EXISTS calls (
    request_id  TEXT PRIMARY KEY,
    campaign_id TEXT NOT NULL,
    lead_id     TEXT NOT NULL,
    tenant_id   TEXT NOT NULL,
    phone       TEXT NOT NULL,
    attempt_no  INTEGER NOT NULL,
    state       TEXT NOT NULL CHECK (state IN ('intent','accepted','ended')),
    owner       TEXT,                            -- worker that wrote the intent (see workers)
    call_sid    TEXT,
    created_ts  REAL NOT NULL,                   -- sim time the intent was recorded
    status      TEXT,
    disposition TEXT,
    callback_at REAL,
    ended_at    REAL,
    duration_sec INTEGER,
    FOREIGN KEY (campaign_id, lead_id) REFERENCES leads (campaign_id, lead_id),
    UNIQUE (campaign_id, lead_id, attempt_no)    -- a lead is never dialled twice for one attempt
);
-- R3 enforced by the database: at most one unresolved call per phone, across all campaigns.
CREATE UNIQUE INDEX IF NOT EXISTS one_open_call_per_phone
    ON calls (phone) WHERE state IN {OPEN_CALL_STATES};
CREATE INDEX IF NOT EXISTS calls_open ON calls (state);

CREATE TABLE IF NOT EXISTS dnd_phones (phone TEXT PRIMARY KEY, since REAL NOT NULL);

-- Liveness of dispatcher processes sharing this database (real wall-clock seconds).
CREATE TABLE IF NOT EXISTS workers (worker_id TEXT PRIMARY KEY, last_seen REAL NOT NULL);
"""


@dataclass(frozen=True)
class Reservation:
    request_id: str
    campaign_id: str
    lead_id: str
    tenant_id: str
    phone: str
    attempt_no: int


def make_request_id(campaign_id: str, lead_id: str, attempt_no: int) -> str:
    """Deterministic idempotency key: after a crash we can recompute it and ask the provider
    whether that exact attempt happened."""
    return f"{campaign_id}:{lead_id}:{attempt_no}"


class Store:
    """`worker_id` names this process. Several processes may share one database file: their dial
    decisions are serialised by BEGIN IMMEDIATE, and an unresolved intent may only be forgotten
    by its owner, or by anyone once the owner has stopped heart-beating for `stale_after_s`."""

    def __init__(self, path: str, worker_id: str = "solo", stale_after_s: float = 5.0,
                 real_clock=time.time):
        self.path = path
        self.worker_id = worker_id
        self.stale_after_s = stale_after_s
        self._real_now = real_clock
        self._lock = threading.RLock()
        self.conn = sqlite3.connect(path, isolation_level=None, check_same_thread=False, timeout=10)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=FULL")
        self.conn.execute("PRAGMA busy_timeout=10000")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self.conn.executescript(SCHEMA)
        if "owner" not in {r["name"] for r in self.conn.execute("PRAGMA table_info(calls)")}:
            self.conn.execute("ALTER TABLE calls ADD COLUMN owner TEXT")   # database from an older version

    def close(self) -> None:
        self.conn.close()

    @contextmanager
    def txn(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                yield self.conn
            except BaseException:
                self.conn.execute("ROLLBACK")
                raise
            self.conn.execute("COMMIT")

    # ----------------------------------------------------------------- meta / seeding
    def get_meta(self, key: str) -> Optional[str]:
        with self._lock:
            row = self.conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return row["value"] if row else None

    def set_meta(self, key: str, value: str) -> None:
        with self.txn() as c:
            c.execute("INSERT INTO meta (key, value) VALUES (?, ?) "
                      "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, value))

    def seed_leads(self, leads: Iterable[LeadRow]) -> int:
        """Insert leads that are not there yet. Never touches existing rows, so a restart can't
        reset progress."""
        with self.txn() as c:
            before = c.execute("SELECT COUNT(*) FROM leads").fetchone()[0]
            c.executemany(
                "INSERT OR IGNORE INTO leads (campaign_id, lead_id, tenant_id, phone, seq) "
                "VALUES (?, ?, ?, ?, ?)",
                [(l.campaign_id, l.lead_id, l.tenant_id, l.phone, l.seq) for l in leads])
            return c.execute("SELECT COUNT(*) FROM leads").fetchone()[0] - before

    # ----------------------------------------------------------------- the dial decision
    def reserve(self, now_ts: float, open_campaigns: Collection[str], limits: dict[str, int],
                max_attempts: dict[str, int], skip: Collection[tuple[str, str]] = ()
                ) -> list[Reservation]:
        """Atomically choose leads to dial now and record an `intent` for each.

        This is the only place a dial is decided. Inside one exclusive transaction it checks R2
        (tenant concurrency, shared by all of a tenant's campaigns), R3 (phone not busy), R4
        (attempts left), R8 (phone not DND) and takes candidates in R6 priority order. The
        calling window (R1) is the caller's job: it passes only campaigns that are open now.
        """
        if not open_campaigns:
            return []
        out: list[Reservation] = []
        with self.txn() as c:
            used = {r[0]: r[1] for r in c.execute(
                f"SELECT tenant_id, COUNT(*) FROM calls WHERE state IN {OPEN_CALL_STATES} "
                "GROUP BY tenant_id")}
            free = {t: limits[t] - used.get(t, 0) for t in limits}
            if all(v <= 0 for v in free.values()):
                return []
            busy_phones = {r[0] for r in c.execute(
                f"SELECT phone FROM calls WHERE state IN {OPEN_CALL_STATES}")}
            dnd = {r[0] for r in c.execute("SELECT phone FROM dnd_phones")}
            marks = ",".join("?" * len(open_campaigns))
            rows = c.execute(
                "SELECT campaign_id, lead_id, tenant_id, phone, attempts FROM leads "
                f"WHERE state='pending' AND due_at <= ? AND campaign_id IN ({marks}) "
                "ORDER BY klass, due_at, seq, campaign_id, lead_id",
                (now_ts, *open_campaigns)).fetchall()
            for r in rows:
                cid, lid, tenant, phone, attempts = (r["campaign_id"], r["lead_id"], r["tenant_id"],
                                                     r["phone"], r["attempts"])
                if (cid, lid) in skip:
                    continue
                # Defensive: these states are normally reached through apply_result, never here.
                if attempts >= max_attempts[cid]:
                    c.execute("UPDATE leads SET state='exhausted' WHERE campaign_id=? AND lead_id=?",
                              (cid, lid))
                    continue
                if phone in dnd:
                    c.execute("UPDATE leads SET state='dnd_blocked' WHERE campaign_id=? AND lead_id=?",
                              (cid, lid))
                    continue
                if free.get(tenant, 0) <= 0 or phone in busy_phones:
                    continue
                attempt_no = attempts + 1
                rid = make_request_id(cid, lid, attempt_no)
                c.execute("INSERT INTO calls (request_id, campaign_id, lead_id, tenant_id, phone, "
                          "attempt_no, state, owner, created_ts) VALUES (?,?,?,?,?,?, 'intent', ?, ?)",
                          (rid, cid, lid, tenant, phone, attempt_no, self.worker_id, now_ts))
                c.execute("UPDATE leads SET state='active' WHERE campaign_id=? AND lead_id=?",
                          (cid, lid))
                free[tenant] -= 1
                busy_phones.add(phone)
                out.append(Reservation(rid, cid, lid, tenant, phone, attempt_no))
        return out

    # ----------------------------------------------------------------- call state changes
    def mark_accepted(self, request_id: str, call_sid: Optional[str]) -> bool:
        """intent -> accepted. A no-op if a webhook already moved the call on (never regresses)."""
        with self.txn() as c:
            cur = c.execute("UPDATE calls SET state='accepted', call_sid=COALESCE(?, call_sid) "
                            "WHERE request_id=? AND state='intent'", (call_sid, request_id))
            if cur.rowcount:
                self._recount_attempts(c, request_id)
            return bool(cur.rowcount)

    def void_intent(self, request_id: str) -> bool:
        """The provider did not place this call: forget the intent, the lead is pending again.

        Only ever touches `intent` rows, never an accepted/ended call. And never another live
        worker's intent: that worker may be mid-POST, and voiding it would leave a call at the
        provider that nobody is accounting for. Returns False if refused."""
        with self.txn() as c:
            row = c.execute("SELECT campaign_id, lead_id, owner FROM calls "
                            "WHERE request_id=? AND state='intent'", (request_id,)).fetchone()
            if not row:
                return False
            if row["owner"] not in (None, self.worker_id) and self._owner_alive(c, row["owner"]):
                return False
            c.execute("DELETE FROM calls WHERE request_id=?", (request_id,))
            c.execute("UPDATE leads SET state='pending' WHERE campaign_id=? AND lead_id=? "
                      "AND state='active'", (row["campaign_id"], row["lead_id"]))
            return True

    def _owner_alive(self, c: sqlite3.Connection, owner: str) -> bool:
        r = c.execute("SELECT last_seen FROM workers WHERE worker_id=?", (owner,)).fetchone()
        return bool(r) and r["last_seen"] > self._real_now() - self.stale_after_s

    def call_state(self, request_id: str) -> Optional[str]:
        with self._lock:
            row = self.conn.execute("SELECT state FROM calls WHERE request_id=?", (request_id,)).fetchone()
        return row["state"] if row else None

    def heartbeat(self) -> None:
        with self.txn() as c:
            c.execute("INSERT INTO workers (worker_id, last_seen) VALUES (?, ?) "
                      "ON CONFLICT(worker_id) DO UPDATE SET last_seen=excluded.last_seen",
                      (self.worker_id, self._real_now()))

    def unregister(self) -> None:
        with self.txn() as c:
            c.execute("DELETE FROM workers WHERE worker_id=?", (self.worker_id,))

    @staticmethod
    def _recount_attempts(c: sqlite3.Connection, request_id: str) -> None:
        """attempts = calls the provider accepted (R4). Derived, not incremented, so it can't drift."""
        c.execute(
            "UPDATE leads SET attempts = (SELECT COUNT(*) FROM calls k WHERE k.campaign_id=leads.campaign_id "
            "AND k.lead_id=leads.lead_id AND k.state IN ('accepted','ended')) "
            "WHERE (campaign_id, lead_id) = (SELECT campaign_id, lead_id FROM calls WHERE request_id=?)",
            (request_id,))

    # ----------------------------------------------------------------- queries
    def unresolved_calls(self) -> list[sqlite3.Row]:
        with self._lock:
            return self.conn.execute(
                f"SELECT request_id, state, created_ts, tenant_id FROM calls "
                f"WHERE state IN {OPEN_CALL_STATES} ORDER BY created_ts").fetchall()

    def all_final(self) -> bool:
        with self._lock:
            return self.conn.execute(
                "SELECT COUNT(*) FROM leads WHERE state IN ('pending','active')").fetchone()[0] == 0

    def pending_stats(self, now_ts: float) -> list[sqlite3.Row]:
        """Per campaign: how many pending leads are due now, and the next future due time."""
        with self._lock:
            return self.conn.execute(
                "SELECT campaign_id, SUM(due_at <= :now) AS due_now, "
                "MIN(CASE WHEN due_at > :now THEN due_at END) AS next_due "
                "FROM leads WHERE state='pending' GROUP BY campaign_id", {"now": now_ts}).fetchall()

    def active_call_count(self) -> int:
        with self._lock:
            return self.conn.execute(
                f"SELECT COUNT(*) FROM calls WHERE state IN {OPEN_CALL_STATES}").fetchone()[0]

    def export_rows(self) -> list[sqlite3.Row]:
        with self._lock:
            return self.conn.execute(
                "SELECT campaign_id, lead_id, state, attempts, last_status, last_disposition "
                "FROM leads ORDER BY campaign_id, lead_id").fetchall()

    def status_summary(self) -> dict:
        with self._lock:
            by_state = self.conn.execute(
                "SELECT campaign_id, state, COUNT(*) n FROM leads GROUP BY campaign_id, state").fetchall()
            active = self.conn.execute(
                f"SELECT tenant_id, COUNT(*) n FROM calls WHERE state IN {OPEN_CALL_STATES} "
                "GROUP BY tenant_id").fetchall()
        campaigns: dict[str, dict[str, int]] = {}
        for r in by_state:
            campaigns.setdefault(r["campaign_id"], {})[r["state"]] = r["n"]
        return {"campaigns": campaigns, "active_calls_by_tenant": {r["tenant_id"]: r["n"] for r in active}}
