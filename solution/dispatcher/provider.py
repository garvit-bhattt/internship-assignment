"""Thin client for the telephony provider that classifies every outcome for the caller.

The classification of a POST is the safety-critical part:

  accepted    201/200: the call exists (200 = replay of an earlier request_id)
  not_placed  503, or we never connected: the call definitely was NOT placed
  unknown     504, timeout, dropped connection, other 5xx: it MAY have been placed. Never guess,
              never re-dial blindly: look it up by request_id first.
  rejected    429/409/422/400: we broke a rule (the provider has logged a violation). Should
              never happen; treated as "not placed" and logged loudly.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

import httpx

ACCEPTED, NOT_PLACED, UNKNOWN, REJECTED = "accepted", "not_placed", "unknown", "rejected"
FOUND, MISSING, ERROR = "found", "missing", "error"


@dataclass
class PlaceResult:
    kind: str
    status: Optional[int] = None
    body: Optional[dict] = None
    detail: str = ""


def _json(resp: httpx.Response) -> Optional[dict]:
    try:
        data = resp.json()
        return data if isinstance(data, dict) else None
    except ValueError:
        return None


class Provider:
    def __init__(self, base_url: str, client: Optional[httpx.AsyncClient] = None,
                 place_timeout_s: float = 1.0):
        self.base_url = base_url.rstrip("/")
        self.place_timeout_s = place_timeout_s
        self.client = client or httpx.AsyncClient(
            base_url=self.base_url, timeout=httpx.Timeout(15.0, connect=3.0))

    async def aclose(self) -> None:
        await self.client.aclose()

    async def place_call(self, request_id: str, campaign_id: str, lead_id: str, phone: str,
                         callback_url: str) -> PlaceResult:
        payload = {"request_id": request_id, "campaign_id": campaign_id, "lead_id": lead_id,
                   "phone": phone, "callback_url": callback_url}
        try:
            # A short read timeout is only a latency knob, not a correctness one: a POST that
            # times out is "unknown" and is settled by an idempotent lookup, exactly like a 504.
            # It keeps an ambiguous call from occupying a tenant slot while we wait for a slow reply.
            resp = await self.client.post("/v1/calls", json=payload, timeout=httpx.Timeout(
                15.0, connect=3.0, read=self.place_timeout_s))
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout) as e:
            return PlaceResult(NOT_PLACED, detail=f"never sent: {type(e).__name__}")
        except httpx.HTTPError as e:
            return PlaceResult(UNKNOWN, detail=f"{type(e).__name__}: {e}")
        code, body = resp.status_code, _json(resp)
        if code in (200, 201):
            return PlaceResult(ACCEPTED, code, body)
        if code == 503:
            return PlaceResult(NOT_PLACED, code, body, "provider unavailable")
        if code in (400, 409, 422, 429):
            return PlaceResult(REJECTED, code, body, resp.text[:300])
        return PlaceResult(UNKNOWN, code, body, resp.text[:300])

    async def find_by_request_id(self, request_id: str) -> tuple[str, Optional[dict]]:
        try:
            resp = await self.client.get("/v1/calls", params={"request_id": request_id})
        except httpx.HTTPError:
            return ERROR, None
        if resp.status_code == 404:
            return MISSING, None
        if resp.status_code == 200:
            body = _json(resp)
            return (FOUND, body) if body else (ERROR, None)
        return ERROR, None

    async def get_clock(self) -> dict:
        resp = await self.client.get("/v1/clock")
        resp.raise_for_status()
        return resp.json()

    async def admin_report(self) -> dict:
        resp = await self.client.get("/admin/report")
        resp.raise_for_status()
        return resp.json()

    async def admin_leads(self) -> list[dict]:
        resp = await self.client.get("/admin/leads")
        resp.raise_for_status()
        return resp.json()
