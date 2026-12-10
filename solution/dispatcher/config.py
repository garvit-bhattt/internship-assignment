"""Loads fixtures/campaigns.json and the per-campaign lead CSVs."""
from __future__ import annotations

import csv
import json
import os
from dataclasses import dataclass, field
from datetime import datetime

from .scheduling import RetryPolicy, Window, intersect, window_from_dict


@dataclass(frozen=True)
class Campaign:
    campaign_id: str
    tenant_id: str
    leads_file: str
    window: Window       # the campaign's own window
    effective: Window    # window AND the regulatory 09:00-21:00 window: what R1 actually allows
    max_attempts: int


@dataclass(frozen=True)
class Config:
    sim_start: datetime
    grace_s: float
    retry: RetryPolicy
    webhook_secret: str
    tenants: dict[str, int]                  # tenant_id -> max_concurrent_calls
    campaigns: dict[str, Campaign]           # insertion order == file order
    base_dir: str = field(default=".")

    @property
    def max_attempts(self) -> dict[str, int]:
        return {cid: c.max_attempts for cid, c in self.campaigns.items()}


@dataclass(frozen=True)
class LeadRow:
    campaign_id: str
    lead_id: str
    phone: str
    tenant_id: str
    seq: int  # position in the campaign's CSV: tie-break so campaigns interleave fairly


def load_config(path: str) -> Config:
    with open(path) as f:
        raw = json.load(f)
    regulatory = window_from_dict(raw["regulatory_window"])
    retry = raw["retry_policy"]
    campaigns: dict[str, Campaign] = {}
    for c in raw["campaigns"]:
        window = window_from_dict(c["window"])
        campaigns[c["campaign_id"]] = Campaign(
            campaign_id=c["campaign_id"], tenant_id=c["tenant_id"], leads_file=c["leads_file"],
            window=window, effective=intersect(window, regulatory),
            max_attempts=int(c["max_attempts"]))
    return Config(
        sim_start=datetime.fromisoformat(raw["sim_start"]),
        grace_s=float(raw.get("window_grace_seconds", 120)),
        retry=RetryPolicy(retry["no_answer_minutes"], retry["busy_minutes"], retry["failed_minutes"]),
        webhook_secret=raw["webhook_secret"],
        tenants={t["tenant_id"]: int(t["max_concurrent_calls"]) for t in raw["tenants"]},
        campaigns=campaigns,
        base_dir=os.path.dirname(os.path.abspath(path)),
    )


def load_leads(cfg: Config) -> list[LeadRow]:
    rows: list[LeadRow] = []
    for camp in cfg.campaigns.values():
        seen: set[str] = set()
        with open(os.path.join(cfg.base_dir, camp.leads_file), newline="") as f:
            for row in csv.DictReader(f):
                lead_id = (row.get("lead_id") or "").strip()
                phone = (row.get("phone") or "").strip()
                if not lead_id or not phone or lead_id in seen:
                    continue  # malformed or duplicated line: the provider keys leads by lead_id
                seen.add(lead_id)
                rows.append(LeadRow(camp.campaign_id, lead_id, phone, camp.tenant_id, len(seen)))
    return rows
