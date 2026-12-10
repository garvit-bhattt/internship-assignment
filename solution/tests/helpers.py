"""Shared builders for tests. Dates: Thu 12 Nov 2026 is the day the simulation starts."""
from __future__ import annotations

from datetime import datetime, time
from typing import Optional

from dispatcher.config import Campaign, Config, LeadRow
from dispatcher.scheduling import IST, RetryPolicy, Window, intersect, window_from_dict
from dispatcher.store import Store

THU, FRI, SAT, SUN, MON = 12, 13, 14, 15, 16   # November 2026
assert datetime(2026, 11, THU).weekday() == 3 and datetime(2026, 11, SUN).weekday() == 6

REGULATORY = Window(time(9, 0), time(21, 0))
MARGIN = 30.0


def ist(day: int, hh: int, mm: int = 0, ss: int = 0) -> float:
    """Timestamp for `day` November 2026 at hh:mm:ss IST."""
    return datetime(2026, 11, day, hh, mm, ss, tzinfo=IST).timestamp()


def iso(ts: Optional[float]) -> Optional[str]:
    return datetime.fromtimestamp(ts, IST).isoformat() if ts is not None else None


def make_cfg(acme_limit: int = 2, zen_limit: int = 1, max_attempts: int = 3) -> Config:
    def camp(cid, tenant, start, end, days=None):
        w = window_from_dict({"start": start, "end": end, **({"days": days} if days else {})})
        return Campaign(cid, tenant, f"{cid}.csv", w, intersect(w, REGULATORY), max_attempts)

    campaigns = {c.campaign_id: c for c in (
        camp("c_a1", "acme", "10:00", "19:00", ["mon", "tue", "wed", "thu", "fri", "sat"]),
        camp("c_a2", "acme", "11:00", "20:30"),
        camp("c_z", "zen", "09:30", "18:00", ["mon", "tue", "wed", "thu", "fri"]),
    )}
    return Config(sim_start=datetime(2026, 11, THU, 17, 30, tzinfo=IST), grace_s=120,
                  retry=RetryPolicy(60, 60, 15), webhook_secret="secret",
                  tenants={"acme": acme_limit, "zen": zen_limit}, campaigns=campaigns)


def make_store(tmp_path, leads: list[tuple[str, str, str]], cfg: Optional[Config] = None,
               name: str = "state.db") -> Store:
    """leads: (campaign_id, lead_id, phone)."""
    cfg = cfg or make_cfg()
    store = Store(str(tmp_path / name))
    store.seed_leads([LeadRow(c, l, p, cfg.campaigns[c].tenant_id, i + 1)
                      for i, (c, l, p) in enumerate(leads)])
    return store


def result_payload(rid: str, store: Store, status: str, disposition: Optional[str] = None,
                   ended_at: float = 0.0, callback_at: Optional[float] = None,
                   sid: str = "CA1") -> dict:
    """Webhook body for the call `rid`, as the provider would send it."""
    row = store.conn.execute("SELECT * FROM calls WHERE request_id=?", (rid,)).fetchone()
    return {"event": "call.completed", "call_sid": sid, "request_id": rid, "tenant_id": row["tenant_id"],
            "campaign_id": row["campaign_id"], "lead_id": row["lead_id"], "phone": row["phone"],
            "status": status, "disposition": disposition, "callback_at": iso(callback_at),
            "started_at": iso(ended_at - 60), "ended_at": iso(ended_at), "duration_sec": 60}


def lead_row(store: Store, cid: str, lid: str):
    return store.conn.execute("SELECT * FROM leads WHERE campaign_id=? AND lead_id=?", (cid, lid)).fetchone()
