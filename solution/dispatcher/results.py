"""apply_result: the one place a finished call changes a lead's fate.

Webhooks, the lost-webhook poller and crash recovery all end up here. It is idempotent: the
first time a call is seen ending it updates the lead; every later delivery of the same result
finds the call already `ended` and does nothing. It runs in a single transaction, so a crash
leaves either all of its effects or none of them.
"""
from __future__ import annotations

import logging
from datetime import datetime
from typing import Optional

from . import crashpoints
from .config import Config
from .scheduling import decide_next
from .store import Store

log = logging.getLogger("dispatcher.results")

APPLIED = "applied"
DUPLICATE = "duplicate"
UNKNOWN = "unknown"      # no such request_id in our database
MISMATCH = "mismatch"    # request_id known, but the payload describes a different lead/phone


def _ts(iso: Optional[str]) -> Optional[float]:
    return datetime.fromisoformat(iso).timestamp() if iso else None


def apply_result(store: Store, cfg: Config, margin_s: float, payload: dict, fallback_ts: float) -> str:
    request_id = payload.get("request_id")
    with store.txn() as c:
        call = c.execute("SELECT * FROM calls WHERE request_id=?", (request_id,)).fetchone()
        if call is None:
            return UNKNOWN
        if call["state"] == "ended":
            return DUPLICATE
        if (payload.get("campaign_id"), payload.get("lead_id"), payload.get("phone")) != (
                call["campaign_id"], call["lead_id"], call["phone"]):
            return MISMATCH

        status = payload.get("status") or "failed"
        disposition = payload.get("disposition") or None
        ended_at = _ts(payload.get("ended_at")) or fallback_ts
        callback_at = _ts(payload.get("callback_at"))

        # intent -> ended directly is legal: the webhook can beat the 201 response.
        c.execute(
            "UPDATE calls SET state='ended', call_sid=COALESCE(?, call_sid), status=?, disposition=?, "
            "callback_at=?, ended_at=?, duration_sec=? WHERE request_id=?",
            (payload.get("call_sid"), status, disposition, callback_at, ended_at,
             payload.get("duration_sec"), request_id))

        cid, lid, phone = call["campaign_id"], call["lead_id"], call["phone"]
        attempts = c.execute(
            "SELECT COUNT(*) FROM calls WHERE campaign_id=? AND lead_id=? AND state IN ('accepted','ended')",
            (cid, lid)).fetchone()[0]
        step = decide_next(
            status=status, disposition=disposition, callback_at=callback_at, ended_at=ended_at,
            attempts=attempts, max_attempts=cfg.campaigns[cid].max_attempts, policy=cfg.retry,
            window=cfg.campaigns[cid].effective, margin_s=margin_s)

        new_state = step.final or "pending"
        c.execute(
            "UPDATE leads SET state=?, klass=?, due_at=?, attempts=?, last_status=?, "
            "last_disposition=?, last_ended_at=? WHERE campaign_id=? AND lead_id=?",
            (new_state, step.klass, step.due_at, attempts, status, disposition or "", ended_at, cid, lid))

        if disposition == "dnd":
            # R8: the number is blocked everywhere. Leads that are still waiting become
            # dnd_blocked; completed and exhausted ones keep their state (R9 precedence).
            # No other lead of this phone can be `active`: the phone lock forbids it.
            c.execute("INSERT OR IGNORE INTO dnd_phones (phone, since) VALUES (?, ?)", (phone, ended_at))
            c.execute("UPDATE leads SET state='dnd_blocked' WHERE phone=? AND state='pending'", (phone,))

        crashpoints.point("result_in_txn")
    crashpoints.point("result_after_commit")
    log.info("result applied request_id=%s status=%s disposition=%s -> %s",
             request_id, status, disposition, new_state)
    return APPLIED
