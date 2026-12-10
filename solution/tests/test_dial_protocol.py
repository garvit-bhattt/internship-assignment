"""The dial protocol and crash recovery, with a scripted provider (no network, fake clock)."""
import asyncio

import pytest

from dispatcher.clock import FakeClock
from dispatcher.engine import Dispatcher, Reconciler
from dispatcher.provider import (ACCEPTED, ERROR, FOUND, MISSING, NOT_PLACED, REJECTED, UNKNOWN,
                                 PlaceResult)
from dispatcher.resolver import Resolver
from dispatcher.results import apply_result
from dispatcher.store import Store

from .helpers import MARGIN, THU, ist, lead_row, make_cfg, make_store, result_payload

OPEN = ist(THU, 12, 0)


class ScriptedProvider:
    """Answers POSTs and lookups from queues, and records every POST."""
    base_url = "scripted"

    def __init__(self, places=(), lookups=(), on_place=None):
        self.places, self.lookups, self.on_place = list(places), list(lookups), on_place
        self.posted: list[str] = []

    async def place_call(self, request_id, campaign_id, lead_id, phone, callback_url):
        self.posted.append(request_id)
        if self.on_place:
            self.on_place(request_id)
        item = self.places.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    async def find_by_request_id(self, request_id):
        item = self.lookups.pop(0)
        return item() if callable(item) else item      # callables are evaluated lazily, at lookup time


def active_body(rid, sid="CA1"):
    return {"call_sid": sid, "request_id": rid, "state": "active"}


def build(tmp_path, provider, leads=(("c_a1", "x", "+911"),), now=OPEN, cfg=None):
    cfg = cfg or make_cfg()
    store = make_store(tmp_path, list(leads), cfg)
    clock = FakeClock(now)
    resolver = Resolver(store, provider, cfg, clock, MARGIN)
    disp = Dispatcher(cfg, store, provider, clock, resolver, "http://cb/webhooks/telephony", MARGIN)
    return cfg, store, clock, resolver, disp


async def dial_once(disp):
    n = disp.tick()
    await asyncio.gather(*list(disp._tasks))
    return n


def run(coro):
    return asyncio.run(coro)


async def intent_then_die(disp):
    """tick() commits the intent and schedules the POST; we kill the process before it runs."""
    disp.tick()
    for t in list(disp._tasks):
        t.cancel()
    await asyncio.sleep(0)


# ------------------------------------------------------------------ happy path and the window
def test_dials_inside_the_window_with_the_deterministic_request_id(tmp_path):
    prov = ScriptedProvider(places=[PlaceResult(ACCEPTED, 201, active_body("c_a1:x:1"))])
    cfg, store, clock, resolver, disp = build(tmp_path, prov)
    assert run(dial_once(disp)) == 1
    assert prov.posted == ["c_a1:x:1"]
    row = lead_row(store, "c_a1", "x")
    assert (row["state"], row["attempts"]) == ("active", 1)
    assert store.conn.execute("SELECT state, call_sid FROM calls").fetchone()[:] == ("accepted", "CA1")


@pytest.mark.parametrize("when", [ist(THU, 9, 59, 59), ist(THU, 19, 0, 0), ist(THU, 18, 59, 45), ist(15, 12)])
def test_does_not_dial_when_the_window_is_closed_or_closing(tmp_path, when):
    """Before opening, at/after close, inside the closing safety margin, and on a Sunday."""
    prov = ScriptedProvider()
    cfg, store, clock, resolver, disp = build(tmp_path, prov, leads=[("c_a1", "x", "+911")], now=when)
    assert run(dial_once(disp)) == 0 and prov.posted == []


# ------------------------------------------------------------------ 503 / unreachable / rejection
def test_503_is_not_an_attempt_and_the_retry_reuses_the_request_id(tmp_path):
    prov = ScriptedProvider(places=[PlaceResult(NOT_PLACED, 503), PlaceResult(ACCEPTED, 201, active_body("c_a1:x:1"))])
    cfg, store, clock, resolver, disp = build(tmp_path, prov)
    run(dial_once(disp))
    row = lead_row(store, "c_a1", "x")
    assert (row["state"], row["attempts"]) == ("pending", 0)
    assert store.conn.execute("SELECT COUNT(*) FROM calls").fetchone()[0] == 0
    disp.cooldown.clear()
    run(dial_once(disp))
    assert prov.posted == ["c_a1:x:1", "c_a1:x:1"]
    assert lead_row(store, "c_a1", "x")["attempts"] == 1


def test_a_rule_rejection_is_not_an_attempt_and_backs_off(tmp_path):
    prov = ScriptedProvider(places=[PlaceResult(REJECTED, 429, None, "tenant_concurrency_exceeded")])
    cfg, store, clock, resolver, disp = build(tmp_path, prov)
    run(dial_once(disp))
    assert (lead_row(store, "c_a1", "x")["state"], lead_row(store, "c_a1", "x")["attempts"]) == ("pending", 0)
    assert run(dial_once(disp)) == 0          # cooling down: does not hammer the provider


# ------------------------------------------------------------------ 504: the ambiguous one
def test_504_where_the_call_was_placed_is_adopted_and_never_redialled(tmp_path):
    prov = ScriptedProvider(places=[PlaceResult(UNKNOWN, 504)], lookups=[(FOUND, active_body("c_a1:x:1"))])
    cfg, store, clock, resolver, disp = build(tmp_path, prov)
    run(dial_once(disp))
    row = lead_row(store, "c_a1", "x")
    assert (row["state"], row["attempts"]) == ("active", 1)
    run(dial_once(disp))
    assert prov.posted == ["c_a1:x:1"]        # exactly one POST in total


def test_504_where_nothing_was_placed_is_forgotten_and_not_counted(tmp_path):
    prov = ScriptedProvider(places=[PlaceResult(UNKNOWN, 504)], lookups=[(MISSING, None)])
    cfg, store, clock, resolver, disp = build(tmp_path, prov)
    run(dial_once(disp))
    row = lead_row(store, "c_a1", "x")
    assert (row["state"], row["attempts"]) == ("pending", 0)


def test_504_then_provider_unreachable_keeps_the_slot_until_it_can_be_settled(tmp_path):
    prov = ScriptedProvider(places=[PlaceResult(UNKNOWN, 504)],
                            lookups=[(ERROR, None), (FOUND, active_body("c_a1:x:1"))])
    cfg, store, clock, resolver, disp = build(tmp_path, prov)
    run(dial_once(disp))                       # includes one 0.25 s back-off between lookups
    assert lead_row(store, "c_a1", "x")["attempts"] == 1 and len(prov.posted) == 1


def test_504_after_the_call_already_ended_applies_the_result(tmp_path):
    """The lookup may find a call that is already over: its result goes through apply_result."""
    prov = ScriptedProvider(places=[PlaceResult(UNKNOWN, 504)])
    cfg, store, clock, resolver, disp = build(tmp_path, prov)

    def ended():
        payload = result_payload("c_a1:x:1", store, "completed", "interested", OPEN + 60)
        return FOUND, {"call_sid": "CA1", "request_id": "c_a1:x:1", "state": "ended", "result": payload}
    prov.lookups = [ended]
    run(dial_once(disp))
    row = lead_row(store, "c_a1", "x")
    assert (row["state"], row["attempts"]) == ("completed", 1)


# ------------------------------------------------------------------ webhook beats the 201
def test_webhook_arriving_before_the_201_is_processed_wins(tmp_path):
    cfg = make_cfg()
    holder = {}

    def webhook_first(rid):                     # delivered while our POST is still "in flight"
        payload = result_payload(rid, holder["store"], "completed", "interested", OPEN + 30)
        apply_result(holder["store"], cfg, MARGIN, payload, OPEN)

    prov = ScriptedProvider(places=[PlaceResult(ACCEPTED, 201, active_body("c_a1:x:1"))], on_place=webhook_first)
    cfg, store, clock, resolver, disp = build(tmp_path, prov, cfg=cfg)
    holder["store"] = store
    run(dial_once(disp))
    row = lead_row(store, "c_a1", "x")
    assert (row["state"], row["attempts"]) == ("completed", 1)
    assert store.conn.execute("SELECT state FROM calls").fetchone()[0] == "ended"


# ------------------------------------------------------------------ crash recovery
def crash_and_reopen(store, tmp_path, provider, cfg, clock):
    """Simulates kill -9: drop every in-memory object, reopen the same database file."""
    path = store.path
    store.close()
    store2 = Store(path)
    resolver = Resolver(store2, provider, cfg, clock, MARGIN)
    disp = Dispatcher(cfg, store2, provider, clock, resolver, "http://cb", MARGIN)
    return store2, resolver, Reconciler(store2, resolver, clock, disp.in_flight), disp


def test_crash_after_intent_before_post_is_recovered_as_not_placed(tmp_path):
    prov = ScriptedProvider(places=[])
    cfg, store, clock, resolver, disp = build(tmp_path, prov)
    run(intent_then_die(disp))                     # intent committed, process dies before the POST
    prov2 = ScriptedProvider(lookups=[(MISSING, None)])
    store2, resolver2, recon, _ = crash_and_reopen(store, tmp_path, prov2, cfg, clock)
    assert store2.active_call_count() == 1         # the unknown call still holds its slot
    assert run(recon.sweep(0)) == 1
    row = lead_row(store2, "c_a1", "x")
    assert (row["state"], row["attempts"]) == ("pending", 0)


def test_crash_after_the_provider_accepted_is_recovered_by_lookup(tmp_path):
    prov = ScriptedProvider()
    cfg, store, clock, resolver, disp = build(tmp_path, prov)
    run(intent_then_die(disp))
    prov2 = ScriptedProvider(lookups=[(FOUND, active_body("c_a1:x:1"))])
    store2, resolver2, recon, _ = crash_and_reopen(store, tmp_path, prov2, cfg, clock)
    run(recon.sweep(0))
    row = lead_row(store2, "c_a1", "x")
    assert (row["state"], row["attempts"]) == ("active", 1)


def test_lost_webhook_is_recovered_by_polling_but_only_once_overdue(tmp_path):
    prov = ScriptedProvider(places=[PlaceResult(ACCEPTED, 201, active_body("c_a1:x:1"))])
    cfg, store, clock, resolver, disp = build(tmp_path, prov)
    run(dial_once(disp))
    recon = Reconciler(store, resolver, clock, disp.in_flight, overdue_sim_s=120)
    prov.lookups = []                              # a poll now would crash the script: must not poll
    assert run(recon.sweep(recon.overdue_sim_s)) == 0
    clock.advance(300)
    ended = result_payload("c_a1:x:1", store, "no_answer", None, OPEN + 40)
    prov.lookups = [(FOUND, {"call_sid": "CA1", "request_id": "c_a1:x:1", "state": "ended", "result": ended})]
    assert run(recon.sweep(recon.overdue_sim_s)) == 1
    row = lead_row(store, "c_a1", "x")
    assert (row["state"], row["last_status"], row["attempts"]) == ("pending", "no_answer", 1)


def test_reconciler_leaves_calls_that_are_mid_post_alone(tmp_path):
    prov = ScriptedProvider()
    cfg, store, clock, resolver, disp = build(tmp_path, prov)
    run(intent_then_die(disp))
    recon = Reconciler(store, resolver, clock, in_flight={"c_a1:x:1"})
    assert run(recon.sweep(0)) == 0                # in flight: someone else is handling it
