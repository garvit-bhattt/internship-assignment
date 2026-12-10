"""Webhook endpoint: signature verification, duplicates, junk."""
import json

import pytest
from fastapi.testclient import TestClient

from dispatcher.clock import FakeClock
from dispatcher.webhook import create_app, sign

from .helpers import MARGIN, THU, ist, lead_row, make_cfg, make_store, result_payload

NOW = ist(THU, 17, 45)


@pytest.fixture
def env(tmp_path):
    cfg = make_cfg()
    store = make_store(tmp_path, [("c_a1", "x", "+911")], cfg)
    [r] = store.reserve(NOW, ["c_a1"], cfg.tenants, cfg.max_attempts)
    woken = []
    client = TestClient(create_app(store, cfg, FakeClock(NOW), MARGIN, on_change=lambda: woken.append(1)))
    body = json.dumps(result_payload(r.request_id, store, "completed", "interested", NOW + 60)).encode()
    return cfg, store, client, body, woken


def post(client, body, signature):
    headers = {"Content-Type": "application/json"}
    if signature is not None:
        headers["X-AU-Signature"] = signature
    return client.post("/webhooks/telephony", content=body, headers=headers)


def test_valid_signature_is_applied(env):
    cfg, store, client, body, woken = env
    resp = post(client, body, sign(cfg.webhook_secret, body))
    assert resp.status_code == 200 and resp.json()["result"] == "applied"
    assert lead_row(store, "c_a1", "x")["state"] == "completed"
    assert woken                                  # the dispatcher is nudged to reuse the slot


@pytest.mark.parametrize("bad", [None, "", "deadbeef"])
def test_bad_or_missing_signature_is_rejected_and_ignored(env, bad):
    cfg, store, client, body, _ = env
    assert post(client, body, bad).status_code == 401
    assert lead_row(store, "c_a1", "x")["state"] == "active"


def test_signature_is_over_the_raw_body_so_tampering_is_detected(env):
    cfg, store, client, body, _ = env
    tampered = body.replace(b"interested", b"not_interested")
    assert post(client, tampered, sign(cfg.webhook_secret, body)).status_code == 401
    assert lead_row(store, "c_a1", "x")["state"] == "active"


def test_non_ascii_signature_header_is_a_401_not_a_crash(env):
    _, store, client, body, _ = env
    resp = client.post("/webhooks/telephony", content=body,
                       headers={"X-AU-Signature": "caf\u00e9".encode("latin-1")})
    assert resp.status_code == 401
    assert lead_row(store, "c_a1", "x")["state"] == "active"


def test_signature_from_the_wrong_secret_is_rejected(env):
    cfg, store, client, body, _ = env
    assert post(client, body, sign("not-the-secret", body)).status_code == 401


def test_duplicate_delivery_is_acknowledged_and_changes_nothing(env):
    cfg, store, client, body, _ = env
    sig = sign(cfg.webhook_secret, body)
    assert post(client, body, sig).json()["result"] == "applied"
    before = dict(lead_row(store, "c_a1", "x"))
    for _ in range(3):
        resp = post(client, body, sig)
        assert resp.status_code == 200 and resp.json()["result"] == "duplicate"
    assert dict(lead_row(store, "c_a1", "x")) == before


def test_malformed_json_with_a_valid_signature_is_a_400(env):
    cfg, _, client, _, _ = env
    junk = b"{not json"
    assert post(client, junk, sign(cfg.webhook_secret, junk)).status_code == 400


def test_result_for_a_call_we_never_made_is_acknowledged_but_not_applied(env):
    cfg, store, client, body, _ = env
    foreign = json.dumps({**json.loads(body), "request_id": "someone:else:1"}).encode()
    resp = post(client, foreign, sign(cfg.webhook_secret, foreign))
    assert resp.status_code == 200 and resp.json()["result"] == "unknown"
    assert lead_row(store, "c_a1", "x")["state"] == "active"


def test_status_endpoint_reports_progress(env):
    _, _, client, _, _ = env
    data = client.get("/status").json()
    assert data["campaigns"]["c_a1"] == {"active": 1} and data["all_final"] is False
