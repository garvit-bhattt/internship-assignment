"""The dial decision (store.reserve) and result handling (apply_result), against a real SQLite file."""
import random
import sqlite3

import pytest

from dispatcher.results import APPLIED, DUPLICATE, MISMATCH, UNKNOWN, apply_result
from dispatcher.scheduling import KLASS_CALLBACK, KLASS_FRESH, KLASS_RETRY, priority_key
from dispatcher.store import Store, make_request_id

from .helpers import MARGIN, THU, FRI, ist, lead_row, make_cfg, make_store, result_payload

NOW = ist(THU, 17, 45)
ALL = ["c_a1", "c_a2", "c_z"]


def reserve(store, cfg, now=NOW, open_campaigns=ALL, skip=()):
    return store.reserve(now, open_campaigns, cfg.tenants, cfg.max_attempts, skip=skip)


def finish(store, cfg, rid, status, disposition=None, ended=NOW + 60, callback_at=None):
    return apply_result(store, cfg, MARGIN, result_payload(rid, store, status, disposition, ended, callback_at), ended)


# ------------------------------------------------------------------ R2: tenant concurrency
def test_tenant_limit_is_shared_across_all_of_the_tenants_campaigns(tmp_path):
    cfg = make_cfg(acme_limit=2)
    store = make_store(tmp_path, [("c_a1", "a", "+911"), ("c_a1", "b", "+912"),
                                  ("c_a2", "c", "+913"), ("c_a2", "d", "+914")], cfg)
    first = reserve(store, cfg)
    assert len(first) == 2                       # not 2 per campaign
    assert reserve(store, cfg) == []             # full: asking again reserves nothing
    finish(store, cfg, first[0].request_id, "no_answer")
    assert len(reserve(store, cfg)) == 1         # a freed slot is reusable


def test_tenants_do_not_share_slots(tmp_path):
    cfg = make_cfg(acme_limit=1, zen_limit=1)
    store = make_store(tmp_path, [("c_a1", "a", "+911"), ("c_a1", "b", "+912"), ("c_z", "z", "+913")], cfg)
    assert sorted(r.tenant_id for r in reserve(store, cfg)) == ["acme", "zen"]


def test_an_unresolved_intent_holds_its_slot(tmp_path):
    """Unknown means occupied: we never free a slot until we know the call is over."""
    cfg = make_cfg(acme_limit=1)
    store = make_store(tmp_path, [("c_a1", "a", "+911"), ("c_a1", "b", "+912")], cfg)
    assert len(reserve(store, cfg)) == 1
    assert reserve(store, cfg, now=NOW + 3600) == []


# ------------------------------------------------------------------ R3: one call per phone
def test_same_phone_in_two_campaigns_is_never_dialled_twice_at_once(tmp_path):
    cfg = make_cfg(acme_limit=5)
    store = make_store(tmp_path, [("c_a1", "x", "+91SAME"), ("c_a2", "y", "+91SAME")], cfg)
    got = reserve(store, cfg)
    assert [r.lead_id for r in got] == ["x"]
    finish(store, cfg, got[0].request_id, "no_answer", ended=NOW + 30)
    # x now waits 60 min; y (same phone, nobody on the line) is free to go
    assert [r.lead_id for r in reserve(store, cfg, now=NOW + 60)] == ["y"]


def test_database_itself_refuses_a_second_open_call_for_one_phone(tmp_path):
    cfg = make_cfg(acme_limit=5)
    store = make_store(tmp_path, [("c_a1", "x", "+91SAME"), ("c_a2", "y", "+91SAME")], cfg)
    reserve(store, cfg)
    with pytest.raises(sqlite3.IntegrityError):
        with store.txn() as c:
            c.execute("INSERT INTO calls (request_id, campaign_id, lead_id, tenant_id, phone, attempt_no, "
                      "state, created_ts) VALUES ('rogue','c_a2','y','acme','+91SAME',1,'intent',0)")


def test_database_refuses_the_same_attempt_twice(tmp_path):
    cfg = make_cfg()
    store = make_store(tmp_path, [("c_a1", "x", "+911")], cfg)
    reserve(store, cfg)
    with pytest.raises(sqlite3.IntegrityError):
        with store.txn() as c:
            c.execute("INSERT INTO calls (request_id, campaign_id, lead_id, tenant_id, phone, attempt_no, "
                      "state, created_ts) VALUES ('other','c_a1','x','acme','+9199',1,'ended',0)")


# ------------------------------------------------------------------ R1/R5/R6 gating
def test_only_open_campaigns_and_due_leads_are_dialled(tmp_path):
    cfg = make_cfg(acme_limit=9)
    store = make_store(tmp_path, [("c_a1", "a", "+911"), ("c_a2", "b", "+912")], cfg)
    assert [r.campaign_id for r in reserve(store, cfg, open_campaigns=["c_a2"])] == ["c_a2"]
    assert reserve(store, cfg, open_campaigns=[]) == []
    with store.txn() as c:
        c.execute("UPDATE leads SET klass=1, due_at=? WHERE lead_id='a'", (NOW + 600,))
    assert [r.lead_id for r in reserve(store, cfg, open_campaigns=["c_a1"])] == []
    assert [r.lead_id for r in reserve(store, cfg, now=NOW + 600, open_campaigns=["c_a1"])] == ["a"]


def test_callbacks_go_before_retries_and_retries_before_fresh_leads(tmp_path):
    cfg = make_cfg(acme_limit=9)
    leads = [("c_a1", f"l{i}", f"+91{i}") for i in range(6)]
    store = make_store(tmp_path, leads, cfg)
    with store.txn() as c:       # l0 fresh (default), l1 retry, l2 callback, l3 callback (waited longer)
        c.execute("UPDATE leads SET klass=?, due_at=? WHERE lead_id='l1'", (KLASS_RETRY, NOW - 100))
        c.execute("UPDATE leads SET klass=?, due_at=? WHERE lead_id='l2'", (KLASS_CALLBACK, NOW - 10))
        c.execute("UPDATE leads SET klass=?, due_at=? WHERE lead_id='l3'", (KLASS_CALLBACK, NOW - 50))
    order = [r.lead_id for r in reserve(store, cfg)]
    assert order[:4] == ["l3", "l2", "l1", "l0"]


def test_when_only_one_slot_is_free_the_callback_gets_it(tmp_path):
    cfg = make_cfg(acme_limit=1)
    store = make_store(tmp_path, [("c_a1", "fresh", "+911"), ("c_a1", "cb", "+912")], cfg)
    with store.txn() as c:
        c.execute("UPDATE leads SET klass=?, due_at=? WHERE lead_id='cb'", (KLASS_CALLBACK, NOW - 5))
    assert [r.lead_id for r in reserve(store, cfg)] == ["cb"]


def test_sql_ordering_matches_priority_key(tmp_path):
    cfg = make_cfg(acme_limit=500)
    rng = random.Random(3)
    leads = [(rng.choice(["c_a1", "c_a2"]), f"l{i:03d}", f"+91{i:03d}") for i in range(120)]
    store = make_store(tmp_path, leads, cfg)
    with store.txn() as c:
        for i in range(120):
            c.execute("UPDATE leads SET klass=?, due_at=? WHERE lead_id=?",
                      (rng.choice([0, 1, 2]), float(rng.randint(0, 50)), f"l{i:03d}"))
    rows = store.conn.execute("SELECT * FROM leads").fetchall()
    expected = [r["lead_id"] for r in sorted(rows, key=lambda r: priority_key(
        r["klass"], r["due_at"], r["seq"], r["campaign_id"], r["lead_id"]))]
    assert [r.lead_id for r in reserve(store, cfg, open_campaigns=["c_a1", "c_a2"])] == expected


# ------------------------------------------------------------------ R4: attempts / request ids
def test_request_id_is_deterministic_and_attempt_numbered(tmp_path):
    cfg = make_cfg()
    store = make_store(tmp_path, [("c_a1", "x", "+911")], cfg)
    [r1] = reserve(store, cfg)
    assert r1.request_id == make_request_id("c_a1", "x", 1) and r1.attempt_no == 1


def test_a_call_that_was_not_placed_does_not_count_and_is_retried_with_the_same_request_id(tmp_path):
    cfg = make_cfg()
    store = make_store(tmp_path, [("c_a1", "x", "+911")], cfg)
    [r1] = reserve(store, cfg)
    assert store.void_intent(r1.request_id)                       # e.g. a 503
    assert lead_row(store, "c_a1", "x")["attempts"] == 0
    assert lead_row(store, "c_a1", "x")["state"] == "pending"
    [r2] = reserve(store, cfg)
    assert r2.request_id == r1.request_id


def test_accepted_calls_count_as_attempts_and_cannot_be_voided(tmp_path):
    cfg = make_cfg()
    store = make_store(tmp_path, [("c_a1", "x", "+911")], cfg)
    [r] = reserve(store, cfg)
    assert store.mark_accepted(r.request_id, "CA1")
    assert lead_row(store, "c_a1", "x")["attempts"] == 1
    assert not store.void_intent(r.request_id)                    # only intents can be forgotten
    assert not store.mark_accepted(r.request_id, "CA1")           # replaying the 201 changes nothing


def test_seeding_twice_never_resets_progress(tmp_path):
    cfg = make_cfg()
    leads = [("c_a1", "x", "+911")]
    store = make_store(tmp_path, leads, cfg)
    [r] = reserve(store, cfg)
    store.mark_accepted(r.request_id, "CA1")
    from dispatcher.config import LeadRow
    assert store.seed_leads([LeadRow("c_a1", "x", "+911", "acme", 1)]) == 0
    assert lead_row(store, "c_a1", "x")["state"] == "active"


# ------------------------------------------------------------------ apply_result
def test_third_non_terminal_attempt_exhausts_and_the_lead_is_never_dialled_again(tmp_path):
    cfg = make_cfg()
    store = make_store(tmp_path, [("c_a1", "x", "+911")], cfg)
    t = NOW
    for n in (1, 2, 3):
        [r] = reserve(store, cfg, now=t)
        assert r.attempt_no == n
        finish(store, cfg, r.request_id, "no_answer", ended=t + 30)
        t = lead_row(store, "c_a1", "x")["due_at"]      # wait until the lead is next due
    row = lead_row(store, "c_a1", "x")
    assert (row["state"], row["attempts"], row["last_status"]) == ("exhausted", 3, "no_answer")
    assert reserve(store, cfg, now=t + 86400) == []


def test_duplicate_results_are_harmless(tmp_path):
    cfg = make_cfg()
    store = make_store(tmp_path, [("c_a1", "x", "+911")], cfg)
    [r] = reserve(store, cfg)
    payload = result_payload(r.request_id, store, "completed", "callback_requested", NOW + 60,
                             callback_at=NOW + 7200)
    assert apply_result(store, cfg, MARGIN, payload, NOW) == APPLIED
    snapshot = dict(lead_row(store, "c_a1", "x"))
    assert apply_result(store, cfg, MARGIN, payload, NOW) == DUPLICATE
    assert apply_result(store, cfg, MARGIN, payload, NOW) == DUPLICATE
    assert dict(lead_row(store, "c_a1", "x")) == snapshot


def test_a_webhook_that_beats_the_201_is_not_undone_by_the_late_response(tmp_path):
    cfg = make_cfg()
    store = make_store(tmp_path, [("c_a1", "x", "+911")], cfg)
    [r] = reserve(store, cfg)                                    # intent only: 201 not processed yet
    assert finish(store, cfg, r.request_id, "completed", "interested") == APPLIED
    assert lead_row(store, "c_a1", "x")["state"] == "completed"
    assert not store.mark_accepted(r.request_id, "CA1")          # the 201 finally arrives: no regression
    row = lead_row(store, "c_a1", "x")
    assert (row["state"], row["attempts"]) == ("completed", 1)


def test_unknown_and_mismatched_results_change_nothing(tmp_path):
    cfg = make_cfg()
    store = make_store(tmp_path, [("c_a1", "x", "+911")], cfg)
    [r] = reserve(store, cfg)
    bogus = result_payload(r.request_id, store, "completed", "interested", NOW + 60)
    assert apply_result(store, cfg, MARGIN, dict(bogus, request_id="nope"), NOW) == UNKNOWN
    assert apply_result(store, cfg, MARGIN, dict(bogus, phone="+91000"), NOW) == MISMATCH
    assert lead_row(store, "c_a1", "x")["state"] == "active"


def test_no_answer_goes_to_retry_with_the_right_due_time(tmp_path):
    cfg = make_cfg()
    store = make_store(tmp_path, [("c_a1", "x", "+911")], cfg)
    [r] = reserve(store, cfg)
    finish(store, cfg, r.request_id, "no_answer", ended=ist(THU, 17, 50))
    row = lead_row(store, "c_a1", "x")
    assert (row["state"], row["klass"], row["due_at"]) == ("pending", KLASS_RETRY, ist(THU, 18, 50))


def test_callback_is_scheduled_at_callback_at_or_the_next_opening(tmp_path):
    cfg = make_cfg(acme_limit=5)
    store = make_store(tmp_path, [("c_a1", "in", "+911"), ("c_a1", "out", "+912")], cfg)
    r_in, r_out = reserve(store, cfg)
    finish(store, cfg, r_in.request_id, "completed", "callback_requested", ist(THU, 17, 50), ist(THU, 18, 20))
    finish(store, cfg, r_out.request_id, "completed", "callback_requested", ist(THU, 17, 50), ist(THU, 21, 5))
    assert (lead_row(store, "c_a1", "in")["klass"], lead_row(store, "c_a1", "in")["due_at"]) == (KLASS_CALLBACK, ist(THU, 18, 20))
    assert lead_row(store, "c_a1", "out")["due_at"] == ist(FRI, 10)


# ------------------------------------------------------------------ R7 / R8 / R9: DND
def test_dnd_blocks_the_phone_everywhere_but_keeps_completed_and_exhausted_leads(tmp_path):
    cfg = make_cfg(acme_limit=9, zen_limit=9)
    P = "+91DND"
    store = make_store(tmp_path, [
        ("c_a1", "dnd_lead", P),       # gets the DND
        ("c_a2", "waiting", P),        # still has attempts left      -> dnd_blocked
        ("c_z", "done", P),            # already completed            -> stays completed
        ("c_a1", "spent", P),          # already exhausted            -> stays exhausted
        ("c_a1", "other", "+91OTHER"),  # different phone             -> unaffected
    ], cfg)
    with store.txn() as c:
        c.execute("UPDATE leads SET state='completed' WHERE lead_id='done'")
        c.execute("UPDATE leads SET state='exhausted', attempts=3 WHERE lead_id='spent'")
        c.execute("UPDATE leads SET due_at=? WHERE lead_id IN ('waiting','other')", (NOW + 10**6,))
    [r] = [x for x in reserve(store, cfg) if x.lead_id == "dnd_lead"]
    finish(store, cfg, r.request_id, "completed", "dnd")
    states = {l: lead_row(store, c, l)["state"] for c, l in
              [("c_a1", "dnd_lead"), ("c_a2", "waiting"), ("c_z", "done"), ("c_a1", "spent"), ("c_a1", "other")]}
    assert states == {"dnd_lead": "completed", "waiting": "dnd_blocked", "done": "completed",
                      "spent": "exhausted", "other": "pending"}
    # far in the future, only the unrelated lead is dialled; nothing for the blocked phone
    assert [x.lead_id for x in reserve(store, cfg, now=NOW + 10**7)] == ["other"]


def test_a_dnd_phone_is_never_reserved_even_if_a_lead_slipped_through(tmp_path):
    cfg = make_cfg()
    store = make_store(tmp_path, [("c_a1", "x", "+911")], cfg)
    with store.txn() as c:
        c.execute("INSERT INTO dnd_phones (phone, since) VALUES ('+911', 0)")
    assert reserve(store, cfg) == []
    assert lead_row(store, "c_a1", "x")["state"] == "dnd_blocked"


def test_all_final_only_when_nothing_is_pending_or_active(tmp_path):
    cfg = make_cfg()
    store = make_store(tmp_path, [("c_a1", "x", "+911")], cfg)
    assert not store.all_final()
    [r] = reserve(store, cfg)
    assert not store.all_final()
    finish(store, cfg, r.request_id, "completed", "not_interested")
    assert store.all_final()
