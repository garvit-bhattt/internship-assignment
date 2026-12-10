"""Two (or more) dispatcher processes sharing one database.

The database serialises dial decisions, so the tenant limit and phone lock hold across processes.
The new risk is cleanup: a worker's startup recovery must never forget another LIVE worker's
in-flight intent, or the provider ends up with a call nobody is accounting for.
"""
import asyncio
import os
import subprocess
import sys
import textwrap

import pytest

from dispatcher.provider import MISSING
from dispatcher.resolver import FOREIGN, VOIDED, Resolver
from dispatcher.clock import FakeClock
from dispatcher.store import Store

from .helpers import MARGIN, THU, ist, lead_row, make_cfg, make_store
from .test_dial_protocol import ScriptedProvider
from .test_simulation import simulate

NOW = ist(THU, 12, 0)
ALL = ["c_a1", "c_a2", "c_z"]


class Real:
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t


def two_workers(tmp_path, leads, cfg=None):
    cfg = cfg or make_cfg()
    make_store(tmp_path, leads, cfg).close()
    real = Real()
    a = Store(str(tmp_path / "state.db"), "A", stale_after_s=5.0, real_clock=real)
    b = Store(str(tmp_path / "state.db"), "B", stale_after_s=5.0, real_clock=real)
    a.heartbeat()
    b.heartbeat()
    return cfg, real, a, b


# ------------------------------------------------------------------ who may forget an intent
def test_a_live_workers_intent_cannot_be_voided_by_another_worker(tmp_path):
    cfg, real, a, b = two_workers(tmp_path, [("c_a1", "x", "+911")])
    [r] = a.reserve(NOW, ALL, cfg.tenants, cfg.max_attempts)
    assert not b.void_intent(r.request_id)                 # A is alive: hands off
    assert a.call_state(r.request_id) == "intent"
    assert lead_row(a, "c_a1", "x")["state"] == "active"


def test_a_dead_workers_intent_can_be_voided_by_a_survivor(tmp_path):
    cfg, real, a, b = two_workers(tmp_path, [("c_a1", "x", "+911")])
    [r] = a.reserve(NOW, ALL, cfg.tenants, cfg.max_attempts)
    real.t += 4.9
    b.heartbeat()
    assert not b.void_intent(r.request_id)                 # silent for 4.9 s: not yet declared dead
    real.t += 0.2
    b.heartbeat()
    assert b.void_intent(r.request_id)                     # silent for > 5 s: A is gone
    assert lead_row(b, "c_a1", "x")["state"] == "pending"


def test_a_worker_can_always_void_its_own_intent_even_after_a_quick_restart(tmp_path):
    cfg, real, a, b = two_workers(tmp_path, [("c_a1", "x", "+911")])
    [r] = a.reserve(NOW, ALL, cfg.tenants, cfg.max_attempts)
    a.close()
    a2 = Store(str(tmp_path / "state.db"), "A", stale_after_s=5.0, real_clock=real)   # same port, same id
    assert a2.void_intent(r.request_id)


def test_an_intent_with_no_owner_recorded_can_be_voided(tmp_path):
    """Databases from before workers existed: no owner means nobody to protect."""
    cfg, real, a, b = two_workers(tmp_path, [("c_a1", "x", "+911")])
    [r] = a.reserve(NOW, ALL, cfg.tenants, cfg.max_attempts)
    with a.txn() as c:
        c.execute("UPDATE calls SET owner=NULL")
    assert b.void_intent(r.request_id)


def test_resolver_leaves_a_live_workers_unplaced_call_alone(tmp_path):
    cfg, real, a, b = two_workers(tmp_path, [("c_a1", "x", "+911")])
    [r] = a.reserve(NOW, ALL, cfg.tenants, cfg.max_attempts)
    resolver = Resolver(b, ScriptedProvider(lookups=[(MISSING, None)]), cfg, FakeClock(NOW), MARGIN)
    assert asyncio.run(resolver.resolve(r.request_id)) == FOREIGN
    assert a.call_state(r.request_id) == "intent"


def test_resolver_reports_voided_when_the_owner_is_dead(tmp_path):
    cfg, real, a, b = two_workers(tmp_path, [("c_a1", "x", "+911")])
    [r] = a.reserve(NOW, ALL, cfg.tenants, cfg.max_attempts)
    real.t += 60
    b.heartbeat()
    resolver = Resolver(b, ScriptedProvider(lookups=[(MISSING, None)]), cfg, FakeClock(NOW), MARGIN)
    assert asyncio.run(resolver.resolve(r.request_id)) == VOIDED


# ------------------------------------------------------------------ real OS processes, real locking
WORKER_SCRIPT = textwrap.dedent("""
    import sys, time
    sys.path.insert(0, {root!r})
    from dispatcher.store import Store
    from tests.helpers import make_cfg
    cfg = make_cfg(acme_limit=5, zen_limit=1)
    store = Store({db!r}, sys.argv[1])
    got = 0
    for _ in range(60):
        got += len(store.reserve({now}, ["c_a1", "c_a2"], cfg.tenants, cfg.max_attempts))
        time.sleep(0.001)
    print(got)
""")


def test_two_real_processes_never_oversubscribe_a_tenant_or_a_phone(tmp_path):
    cfg = make_cfg(acme_limit=5, zen_limit=1)
    # 30 leads; every phone appears in both campaigns, so the phone lock is under pressure too
    leads = [("c_a1", f"a{i}", f"+91{i:03d}") for i in range(30)] + \
            [("c_a2", f"b{i}", f"+91{i:03d}") for i in range(30)]
    make_store(tmp_path, leads, cfg).close()
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    script = WORKER_SCRIPT.format(root=root, db=str(tmp_path / "state.db"), now=NOW)
    procs = [subprocess.Popen([sys.executable, "-c", script, w], stdout=subprocess.PIPE, text=True)
             for w in ("P1", "P2", "P3")]
    reserved = [int(p.communicate(timeout=60)[0]) for p in procs]
    assert all(p.returncode == 0 for p in procs)
    store = Store(str(tmp_path / "state.db"))
    rows = store.conn.execute("SELECT phone, owner FROM calls WHERE state='intent'").fetchall()
    assert sum(reserved) == len(rows) == 5                           # exactly the tenant limit, no more
    assert len({r["phone"] for r in rows}) == len(rows)              # no phone twice
    assert {r["owner"] for r in rows} <= {"P1", "P2", "P3"}


# ------------------------------------------------------------------ whole-system, two workers
def verify(cfg, store, carrier, steps):
    assert store.all_final(), f"not finished after {steps} steps"
    assert carrier.violations == []
    for tenant, limit in cfg.tenants.items():
        assert carrier.max_active[tenant] <= limit
    for row in store.export_rows():
        key = (row["campaign_id"], row["lead_id"])
        assert (row["state"], row["attempts"], row["last_status"], row["last_disposition"]) == carrier.expected(key), key


@pytest.mark.parametrize("seed", [1, 2, 3, 4, 5, 6])
def test_two_workers_with_faults_crashes_and_aggressive_recovery_sweeps(tmp_path, seed):
    """Recovery sweeps land while the other worker's POST is in flight, on top of every other fault."""
    result = asyncio.run(simulate(tmp_path, seed, workers=("A", "B"), attack=0.4))
    verify(*result)
    assert result[2].stats["restarts"] > 0


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_three_workers(tmp_path, seed):
    verify(*asyncio.run(simulate(tmp_path, seed, workers=("A", "B", "C"), attack=0.3)))


@pytest.mark.parametrize("seed", [1, 2, 3, 4])
def test_the_survivor_finishes_the_job_when_a_worker_dies_for_good(tmp_path, seed):
    """B writes intents and is killed before posting them, and never comes back. A must notice
    after the heartbeat goes stale, release B's slots and phones, and complete every lead."""
    result = asyncio.run(simulate(tmp_path, seed, workers=("A", "B"), attack=0.2, die_forever=("B", 30)))
    verify(*result)
