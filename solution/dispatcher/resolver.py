"""Settles calls whose outcome we don't know, by asking the provider about the request_id.

One mechanism covers every ambiguity:
  * a 504 / timeout on POST          (was the call placed?)
  * a crash between "intent saved" and "answer recorded"
  * a lost webhook                   (did the call end?)

The provider is the authority: GET /v1/calls?request_id=... tells us whether the call exists and
how it ended. 404 means it was never placed (safe to forget the intent); anything else is
applied through the same idempotent code path a webhook uses.
"""
from __future__ import annotations

import asyncio
import logging
from typing import Callable

from .clock import Clock
from .config import Config
from .provider import ERROR, FOUND, MISSING, Provider
from .results import apply_result
from .store import Store

log = logging.getLogger("dispatcher.resolver")

ENDED, ACCEPTED, VOIDED, RETRY_LATER, INCONSISTENT, FOREIGN = (
    "ended", "accepted", "voided", "retry_later", "inconsistent", "foreign")


class Resolver:
    def __init__(self, store: Store, provider: Provider, cfg: Config, clock: Clock,
                 margin_s: float, on_change: Callable[[], None] = lambda: None):
        self.store, self.provider, self.cfg, self.clock = store, provider, cfg, clock
        self.margin_s = margin_s
        self.on_change = on_change

    def adopt(self, body: dict) -> str:
        """Record a call the provider told us about (a 201/200 POST reply or a GET reply)."""
        request_id = body["request_id"]
        result = body.get("result")
        if body.get("state") == "ended" and result:
            apply_result(self.store, self.cfg, self.margin_s, result, self.clock.ts())
            outcome = ENDED
        else:
            self.store.mark_accepted(request_id, body.get("call_sid"))
            outcome = ACCEPTED
        self.on_change()
        return outcome

    async def resolve(self, request_id: str) -> str:
        kind, body = await self.provider.find_by_request_id(request_id)
        if kind == ERROR:
            return RETRY_LATER
        if kind == FOUND:
            return self.adopt(body)
        assert kind == MISSING
        # The provider has no such call. Safe to forget only if it is still an unanswered intent.
        if self.store.void_intent(request_id):
            log.info("intent voided (provider has no such call) request_id=%s", request_id)
            self.on_change()
            return VOIDED
        state = self.store.call_state(request_id)
        if state == "intent":
            return FOREIGN          # a live worker's in-flight POST: its owner will settle it
        if state is None:
            return VOIDED           # another worker settled it meanwhile
        log.error("call %s is unknown to the provider but is %s here", request_id, state)
        return INCONSISTENT

    async def resolve_until_settled(self, request_id: str, delay_s: float = 0.25) -> str:
        """Keep asking until the provider gives a definite answer. While we wait, the unresolved
        call keeps holding its tenant slot and phone lock, so waiting can never break a rule."""
        while True:
            outcome = await self.resolve(request_id)
            if outcome != RETRY_LATER:
                return outcome
            await asyncio.sleep(delay_s)
            delay_s = min(delay_s * 2, 2.0)
