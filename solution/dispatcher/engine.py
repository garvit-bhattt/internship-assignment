"""The dispatch loop and the lost-webhook reconciler.

Dispatcher.run():  every tick, ask the store to reserve dials (atomic, rule-checked), then place
                   each reserved call concurrently.

Dial protocol for one reservation (the heart of the at-most-once guarantee):
    1. intent row is already committed (store.reserve)       <- crash here: recovery resolves it
    2. POST /v1/calls with the deterministic request_id
    3. 201/200 -> record accepted.   503/never sent -> forget the intent.
       504/timeout/anything ambiguous -> ask the provider by request_id (Resolver).
"""
from __future__ import annotations

import asyncio
import logging
import time

from . import crashpoints
from .clock import Clock
from .config import Config
from .provider import ACCEPTED, NOT_PLACED, REJECTED, Provider
from .resolver import Resolver
from .scheduling import is_open, next_open
from .store import Reservation, Store

log = logging.getLogger("dispatcher.engine")

BUSY_TICK_S = 0.05      # real seconds between ticks while there may be work
IDLE_TICK_S = 1.0       # real seconds between ticks when nothing can happen soon
COOLDOWN_UNAVAILABLE_S = 0.05  # real seconds before retrying a lead after a 503 / connect failure
COOLDOWN_REJECTED_S = 5.0      # ... after a rule rejection (should never happen; don't hammer)


class Dispatcher:
    def __init__(self, cfg: Config, store: Store, provider: Provider, clock: Clock,
                 resolver: Resolver, callback_url: str, margin_s: float):
        self.cfg, self.store, self.provider, self.clock = cfg, store, provider, clock
        self.resolver = resolver
        self.callback_url = callback_url
        self.margin_s = margin_s
        self.wake = asyncio.Event()
        self.in_flight: set[str] = set()          # request_ids with a live _dial task
        self.cooldown: dict[tuple[str, str], float] = {}   # (campaign, lead) -> monotonic deadline
        self._tasks: set[asyncio.Task] = set()

    # ------------------------------------------------------------------ main loop
    async def run(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            self.tick()
            if self.store.all_final() and not self._tasks:
                log.info("all leads are final")
                stop.set()
                return
            self.wake.clear()
            try:
                await asyncio.wait_for(self.wake.wait(), timeout=self._sleep_s())
            except asyncio.TimeoutError:
                pass

    def tick(self) -> int:
        now = self.clock.ts()
        open_campaigns = [cid for cid, c in self.cfg.campaigns.items()
                          if is_open(now, c.effective, self.margin_s)]
        mono = time.monotonic()
        self.cooldown = {k: d for k, d in self.cooldown.items() if d > mono}
        reservations = self.store.reserve(now, open_campaigns, self.cfg.tenants,
                                          self.cfg.max_attempts, skip=set(self.cooldown))
        for r in reservations:
            self.in_flight.add(r.request_id)
            task = asyncio.create_task(self._dial(r))
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)
        return len(reservations)

    def _sleep_s(self) -> float:
        """Real seconds to sleep: precisely until the next moment something becomes dialable,
        capped so freed slots and new results are noticed quickly."""
        now = self.clock.ts()
        soonest = None
        busy = self.store.active_call_count() > 0
        for row in self.store.pending_stats(now):
            c = self.cfg.campaigns[row["campaign_id"]]
            if row["due_now"]:
                if is_open(now, c.effective, self.margin_s):
                    busy = True   # due and open but blocked on capacity/phone: re-check soon
                else:
                    t = next_open(now, c.effective, self.margin_s)
                    soonest = t if soonest is None or (t is not None and t < soonest) else soonest
            if row["next_due"] is not None:
                soonest = row["next_due"] if soonest is None else min(soonest, row["next_due"])
        cap = BUSY_TICK_S if busy else IDLE_TICK_S
        if soonest is None:
            return cap
        return max(0.005, min(cap, (soonest - now) / self.clock.speed))

    # ------------------------------------------------------------------ one dial
    async def _dial(self, r: Reservation) -> None:
        try:
            crashpoints.point("after_intent")
            res = await self.provider.place_call(r.request_id, r.campaign_id, r.lead_id, r.phone,
                                                 self.callback_url)
            crashpoints.point("after_post")
            key = (r.campaign_id, r.lead_id)
            if res.kind == ACCEPTED and res.body:
                self.resolver.adopt(res.body)
            elif res.kind == NOT_PLACED:
                self.store.void_intent(r.request_id)
                self.cooldown[key] = time.monotonic() + COOLDOWN_UNAVAILABLE_S
                log.info("not placed (%s %s) request_id=%s", res.status, res.detail, r.request_id)
            elif res.kind == REJECTED:
                self.store.void_intent(r.request_id)
                self.cooldown[key] = time.monotonic() + COOLDOWN_REJECTED_S
                log.error("RULE REJECTION %s request_id=%s: %s", res.status, r.request_id, res.detail)
            else:  # UNKNOWN: 504 / timeout. The call may exist. Ask, don't guess.
                log.warning("outcome unknown (%s %s) request_id=%s: resolving",
                            res.status, res.detail, r.request_id)
                outcome = await self.resolver.resolve_until_settled(r.request_id)
                if outcome == "voided":
                    self.cooldown[key] = time.monotonic() + COOLDOWN_UNAVAILABLE_S
        except Exception:
            # The intent stays in the database; the reconciler will settle it with the provider.
            log.exception("dial task failed request_id=%s", r.request_id)
        finally:
            self.in_flight.discard(r.request_id)
            self.wake.set()


async def heartbeat_loop(store: Store, stop: asyncio.Event, interval_s: float = 0.5) -> None:
    """Tell the other workers sharing this database that we are alive."""
    while not stop.is_set():
        try:
            store.heartbeat()
        except Exception:
            log.exception("heartbeat failed")
        try:
            await asyncio.wait_for(stop.wait(), timeout=interval_s)
        except asyncio.TimeoutError:
            pass


class Reconciler:
    """Safety net for lost webhooks and orphaned intents.

    Calls that are still open after `overdue_sim_s` are looked up at the provider every
    `poll_every_sim_s`. The webhook stays the fast path; this only bounds how long a lost webhook
    can keep a tenant slot occupied. Cheap, and idempotent with the webhook path, so a late or
    duplicate webhook is harmless. Both knobs are in *simulated* time so they mean the same thing
    at any clock speed."""

    def __init__(self, store: Store, resolver: Resolver, clock: Clock, in_flight: set[str],
                 overdue_sim_s: float = 120.0, poll_every_sim_s: float = 60.0):
        self.store, self.resolver, self.clock = store, resolver, clock
        self.in_flight = in_flight
        self.overdue_sim_s = overdue_sim_s
        self.interval_real_s = max(0.05, poll_every_sim_s / clock.speed)

    async def sweep(self, min_age_sim_s: float) -> int:
        now = self.clock.ts()
        settled = 0
        for row in self.store.unresolved_calls():
            rid = row["request_id"]
            if rid in self.in_flight or now - row["created_ts"] < min_age_sim_s:
                continue
            outcome = await self.resolver.resolve(rid)
            if outcome in ("ended", "voided"):
                settled += 1
                log.info("reconciled %s -> %s", rid, outcome)
        return settled

    async def run(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            try:
                await self.sweep(self.overdue_sim_s)
            except Exception:
                log.exception("reconciler sweep failed")
            try:
                await asyncio.wait_for(stop.wait(), timeout=self.interval_real_s)
            except asyncio.TimeoutError:
                pass
