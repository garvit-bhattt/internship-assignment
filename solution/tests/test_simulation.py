"""Whole-system simulation on a fake clock: no network, no sleeping, fully deterministic per seed.

SimCarrier is an in-process carrier that enforces the rules (it records a violation whenever the
dispatcher breaks one) and injects every fault we care about: 503s, 504s where the call was and
was not placed, lost and duplicated webhooks. The loop also kills the "process" at random:
between "intent saved" and "POST sent", and between "POST accepted" and "answer recorded". Each
restart throws away every in-memory object and reopens the same SQLite file.
"""
import asyncio
import random
from collections import Counter

import pytest

from dispatcher.clock import FakeClock
from dispatcher.engine import Dispatcher, Reconciler
from dispatcher.provider import ACCEPTED, FOUND, MISSING, NOT_PLACED, REJECTED, UNKNOWN, PlaceResult
from dispatcher.resolver import Resolver
from dispatcher.results import apply_result
from dispatcher.scheduling import is_open, next_open
from dispatcher.store import Store

from .helpers import MARGIN, THU, ist, iso, make_cfg, make_store

TERMINAL = {"interested", "not_interested", "wrong_number", "dnd"}


class SimulatedCrash(Exception):
    pass


class SimCarrier:
    def __init__(self, cfg, clock, seed, leads, fault_scale=1.0):
        self.cfg, self.clock, self.seed = cfg, clock, seed
        self.fault_scale = fault_scale
        self.lateness_min: list[float] = []     # same definition as the provider's /admin/report
        self.rng = random.Random(seed)
        self.phone_of = {(c, l): p for c, l, p in leads}
        self.calls: dict[str, dict] = {}
        self.attempts: Counter = Counter()
        self.last_end: dict = {}
        self.terminal: dict = {}
        self.dnd: set = set()
        self.active_phone: dict = {}
        self.active_tenant: Counter = Counter()
        self.max_active: Counter = Counter()
        self.violations: list = []
        self.stats: Counter = Counter()
        self.crash_after_place = False       # set by the test loop to request a crash
        self.crash_requested = False

    # ---- the provider interface the dispatcher uses
    def _violation(self, kind, key):
        self.violations.append((kind, key, self.clock.ts()))
        return PlaceResult(REJECTED, 422, None, kind)

    async def place_call(self, request_id, campaign_id, lead_id, phone, callback_url):
        if request_id in self.calls:
            return PlaceResult(ACCEPTED, 200, self._public(self.calls[request_id]))
        r, now, grace = self.rng, self.clock.ts(), self.cfg.grace_s
        if r.random() < 0.08 * self.fault_scale:
            self.stats["503"] += 1
            return PlaceResult(NOT_PLACED, 503)
        if r.random() < 0.06 * self.fault_scale:
            self.stats["504_unplaced"] += 1
            return PlaceResult(UNKNOWN, 504)
        key = (campaign_id, lead_id)
        camp = self.cfg.campaigns[campaign_id]
        tenant = camp.tenant_id
        if not any(is_open(now + d, camp.effective) for d in (-grace, 0, grace)):
            return self._violation("outside_calling_window", key)
        if phone in self.dnd:
            return self._violation("dnd_violation", key)
        if key in self.terminal:
            return self._violation("dial_after_terminal", key)
        if self.attempts[key] >= camp.max_attempts:
            return self._violation("max_attempts_exceeded", key)
        if phone in self.active_phone:
            return self._violation("concurrent_dial_same_phone", key)
        if self.active_tenant[tenant] >= self.cfg.tenants[tenant]:
            return self._violation("tenant_concurrency_exceeded", key)
        last = self.last_end.get(key)
        if last:
            if last["status"] in ("no_answer", "busy", "failed"):
                earliest = last["ended_at"] + self.cfg.retry.delay_s(last["status"])
                if now < earliest - grace:
                    return self._violation("retry_too_early", key)
            if last["disposition"] == "callback_requested":
                if now < last["callback_at"] - grace:
                    return self._violation("callback_too_early", key)
                due = next_open(last["callback_at"], camp.window)
                self.lateness_min.append(max(0.0, (now - due) / 60))

        self.attempts[key] += 1
        n = self.attempts[key]
        rr = random.Random(f"{self.seed}:{campaign_id}:{lead_id}:{n}")
        x = rr.random()
        if x < 0.10:
            status, disp, dur = "failed", None, rr.uniform(3, 10)
        elif x < 0.35:
            status, disp, dur = "no_answer", None, rr.uniform(30, 45)
        elif x < 0.45:
            status, disp, dur = "busy", None, rr.uniform(5, 12)
        else:
            status, dur = "completed", rr.uniform(15, 30) + rr.uniform(60, 360)
            disp = rr.choices(["interested", "not_interested", "callback_requested", "wrong_number", "dnd"],
                              [20, 15, 40, 5, 12])[0]
        call = {"call_sid": f"CA{len(self.calls)}", "request_id": request_id, "campaign_id": campaign_id,
                "lead_id": lead_id, "phone": phone, "tenant_id": tenant, "state": "active",
                "end_time": now + dur, "status": status, "disposition": disp, "created_at": now,
                "attempt": n, "rr": rr}
        self.calls[request_id] = call
        self.active_phone[phone] = request_id
        self.active_tenant[tenant] += 1
        self.max_active[tenant] = max(self.max_active[tenant], self.active_tenant[tenant])
        if self.crash_after_place:                       # process dies right after the provider accepted
            self.crash_after_place = False
            self.crash_requested = True
            self.crash_rid = request_id
            raise SimulatedCrash()
        if r.random() < 0.08 * self.fault_scale:
            self.stats["504_placed"] += 1
            return PlaceResult(UNKNOWN, 504)
        return PlaceResult(ACCEPTED, 201, self._public(call))

    async def find_by_request_id(self, request_id):
        call = self.calls.get(request_id)
        return (FOUND, self._public(call)) if call else (MISSING, None)

    # ---- time passing: calls end, webhooks are (maybe) delivered
    def advance(self) -> list[dict]:
        out = []
        for call in sorted(self.calls.values(), key=lambda c: c["end_time"]):
            if call["state"] != "active" or call["end_time"] > self.clock.ts():
                continue
            call["state"], call["ended_at"] = "ended", call["end_time"]
            if call["disposition"] == "callback_requested":
                call["callback_at"] = (call["ended_at"] + call["rr"].randint(30, 240) * 60) // 60 * 60
            key = (call["campaign_id"], call["lead_id"])
            self.last_end[key] = call
            if call["disposition"] in TERMINAL:
                self.terminal[key] = call["disposition"]
            if call["disposition"] == "dnd":
                self.dnd.add(call["phone"])
            self.active_tenant[call["tenant_id"]] -= 1
            if self.active_phone.get(call["phone"]) == call["request_id"]:
                del self.active_phone[call["phone"]]
            if self.rng.random() < 0.08 * self.fault_scale:
                self.stats["webhook_lost"] += 1
                continue
            out.append(self._result(call))
            if self.rng.random() < 0.15 * self.fault_scale:
                self.stats["webhook_dup"] += 1
                out.append(self._result(call))
        return out

    def _result(self, c):
        return {"event": "call.completed", "call_sid": c["call_sid"], "request_id": c["request_id"],
                "tenant_id": c["tenant_id"], "campaign_id": c["campaign_id"], "lead_id": c["lead_id"],
                "phone": c["phone"], "status": c["status"], "disposition": c["disposition"],
                "callback_at": iso(c.get("callback_at")), "started_at": iso(c["created_at"]),
                "ended_at": iso(c["ended_at"]), "duration_sec": 1}

    def _public(self, c):
        d = {"call_sid": c["call_sid"], "request_id": c["request_id"], "state": c["state"]}
        if c["state"] == "ended":
            d["result"] = self._result(c)
        return d

    def expected(self, key):
        """What the provider says the lead's final state must be (same rules as /admin/leads)."""
        camp, phone, last = self.cfg.campaigns[key[0]], self.phone_of[key], self.last_end.get(key)
        busy = any(c["state"] == "active" and (c["campaign_id"], c["lead_id"]) == key for c in self.calls.values())
        if key in self.terminal:
            state = "completed"
        elif self.attempts[key] >= camp.max_attempts and not busy:
            state = "exhausted"
        elif phone in self.dnd and not busy:
            state = "dnd_blocked"
        else:
            state = "incomplete"
        return (state, self.attempts[key], last["status"] if last else "", (last["disposition"] or "") if last else "")


def sim_leads():
    leads = []
    for i in range(24):
        leads.append(("c_a1", f"a{i:02d}", f"+9170{i:04d}"))
        leads.append(("c_a2", f"b{i:02d}", f"+9170{i:04d}" if i < 10 else f"+9171{i:04d}"))   # 10 shared phones
        leads.append(("c_z", f"z{i:02d}", f"+9180{i:04d}"))
    return leads


class FakeReal:
    """Stands in for wall-clock time, which workers use only to judge each other's heartbeats."""

    def __init__(self):
        self.t = 1_000_000.0

    def __call__(self):
        return self.t


async def simulate(tmp_path, seed, max_steps=40000, step_s=60.0, fault_scale=1.0, crash_scale=1.0,
                   acme_limit=3, zen_limit=2, workers=("solo",), attack=0.0, die_forever=None):
    """Run the whole system to completion on a fake clock.

    workers      process names sharing one database
    attack       per-step chance that a worker runs startup-style recovery while the others'
                 POSTs are mid-flight (the moment a naive design voids a live intent)
    die_forever  (worker, step): that worker is killed right after writing intents and never returns
    """
    cfg = make_cfg(acme_limit=acme_limit, zen_limit=zen_limit)
    leads = sim_leads()
    make_store(tmp_path, leads, cfg).close()
    clock, real = FakeClock(ist(THU, 17, 30)), FakeReal()
    carrier = SimCarrier(cfg, clock, seed, leads, fault_scale)
    rng = random.Random(seed * 7 + 1)
    restarts = 0

    def boot(wid):
        store = Store(str(tmp_path / "state.db"), wid, stale_after_s=5.0, real_clock=real)
        store.heartbeat()
        resolver = Resolver(store, carrier, cfg, clock, MARGIN)
        disp = Dispatcher(cfg, store, carrier, clock, resolver, "http://cb", MARGIN)
        recon = Reconciler(store, resolver, clock, disp.in_flight, overdue_sim_s=120, poll_every_sim_s=60)
        return {"store": store, "disp": disp, "recon": recon}

    def kill(w):
        for t in list(w["disp"]._tasks):
            t.cancel()

    async def restart(wid):
        kill(W[wid])
        await asyncio.sleep(0)
        W[wid]["store"].close()                         # everything in memory is gone
        W[wid] = boot(wid)
        await W[wid]["recon"].sweep(0)                  # startup recovery

    W = {wid: boot(wid) for wid in workers}
    dead: set = set()
    steps = 0
    while steps < max_steps:
        live = [w for w in workers if w not in dead]
        if W[live[0]]["store"].all_final():
            break
        steps += 1
        clock.advance(step_s)
        real.t += 0.1
        for w in live:
            W[w]["store"].heartbeat()
        for payload in carrier.advance():               # webhooks (some lost, some duplicated)
            apply_result(W[rng.choice(live)]["store"], cfg, MARGIN, payload, clock.ts())
        order = list(live)
        rng.shuffle(order)
        for w in order:
            W[w]["disp"].cooldown.clear()               # cooldowns are real-time; the sim has none
            if rng.random() < 0.02 * crash_scale:
                carrier.crash_after_place = True        # next accepted call: die before recording it
            W[w]["disp"].tick()
        for w in order:                                 # recovery sweeps while others' POSTs are in flight
            if rng.random() < attack:
                await W[w]["recon"].sweep(0)
        if die_forever and steps == die_forever[1] and die_forever[0] in live:
            kill(W[die_forever[0]])                     # intents written, POSTs never sent, no restart
            dead.add(die_forever[0])
            live = [w for w in live if w not in dead]
        for w in list(live):
            if rng.random() < 0.01 * crash_scale:       # die between "intent saved" and "POST sent"
                restarts += 1
                await restart(w)
        await asyncio.gather(*[t for w in live for t in list(W[w]["disp"]._tasks)])
        if carrier.crash_requested:
            carrier.crash_requested = False
            restarts += 1
            owner = W[live[0]]["store"].conn.execute(
                "SELECT owner FROM calls WHERE request_id=?", (carrier.crash_rid,)).fetchone()
            await restart(owner[0] if owner and owner[0] in live else rng.choice(live))
        for w in live:
            await W[w]["recon"].sweep(W[w]["recon"].overdue_sim_s)
    carrier.stats["restarts"] = restarts
    carrier.finished_at = clock.ts()
    survivor = W[[w for w in workers if w not in dead][0]]["store"]
    return cfg, survivor, carrier, steps


@pytest.mark.parametrize("seed", [1, 2, 3, 4])
def test_full_run_with_faults_and_crashes_has_no_violations_and_matches_the_provider(tmp_path, seed):
    cfg, store, carrier, steps = asyncio.run(simulate(tmp_path, seed))
    assert store.all_final(), f"not finished after {steps} steps"
    assert carrier.violations == []
    for tenant, limit in cfg.tenants.items():
        assert carrier.max_active[tenant] <= limit
    for row in store.export_rows():
        key = (row["campaign_id"], row["lead_id"])
        assert (row["state"], row["attempts"], row["last_status"], row["last_disposition"]) == carrier.expected(key), key
    # the faults really happened (otherwise this test proves nothing)
    for fault in ("503", "504_unplaced", "504_placed", "webhook_lost", "webhook_dup", "restarts"):
        assert carrier.stats[fault] > 0, f"fault never injected: {fault} ({dict(carrier.stats)})"
    # every shared phone that went DND blocked its other leads
    for phone in carrier.dnd:
        for key, p in carrier.phone_of.items():
            if p == phone:
                assert carrier.expected(key)[0] in ("completed", "exhausted", "dnd_blocked")
