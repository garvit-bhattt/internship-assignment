"""Webhook receiver (+ a /status endpoint).

Rules for the receiver:
  * Verify X-AU-Signature (HMAC-SHA256 of the RAW body) before trusting anything.
  * Reply 2xx only AFTER the result is committed. If we die first, the provider redelivers (and
    the reconciler would catch it anyway).
  * Duplicates are harmless: apply_result is idempotent, and we still reply 2xx so the provider
    stops redelivering.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import logging
from typing import Callable

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from . import crashpoints
from .clock import Clock
from .config import Config
from .results import APPLIED, DUPLICATE, MISMATCH, UNKNOWN, apply_result
from .store import Store

log = logging.getLogger("dispatcher.webhook")


def sign(secret: str, body: bytes) -> str:
    return hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()


def create_app(store: Store, cfg: Config, clock: Clock, margin_s: float,
               on_change: Callable[[], None] = lambda: None) -> FastAPI:
    app = FastAPI(title="Campaign dispatcher", docs_url=None, redoc_url=None)

    @app.post("/webhooks/telephony")
    async def telephony(request: Request):
        raw = await request.body()
        given = request.headers.get("X-AU-Signature", "")
        # Compare as bytes: compare_digest(str, str) raises TypeError on non-ASCII input.
        if not hmac.compare_digest(given.encode("utf-8", "replace"), sign(cfg.webhook_secret, raw).encode()):
            log.warning("webhook rejected: bad signature")
            return JSONResponse({"error": "bad_signature"}, status_code=401)
        try:
            payload = json.loads(raw)
            if not isinstance(payload, dict):
                raise ValueError("not an object")
        except ValueError:
            return JSONResponse({"error": "bad_json"}, status_code=400)

        outcome = apply_result(store, cfg, margin_s, payload, clock.ts())
        if outcome == APPLIED:
            on_change()
        elif outcome == DUPLICATE:
            log.info("duplicate webhook ignored request_id=%s", payload.get("request_id"))
        else:  # UNKNOWN / MISMATCH: acknowledge (retrying can never fix it) but make it visible
            log.error("webhook not applied (%s) request_id=%s", outcome, payload.get("request_id"))
        crashpoints.point("webhook_before_reply")
        return {"ok": True, "result": outcome}

    @app.get("/status")
    async def status():
        s = store.status_summary()
        s["sim_now"] = clock.ts()
        s["all_final"] = store.all_final()
        return s

    return app
