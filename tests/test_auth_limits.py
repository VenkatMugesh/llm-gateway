import pytest
from fastapi.testclient import TestClient

from gateway.app import create_app
from gateway.config import KeyRecord, hash_key

KEYS_RAW = {
    "gw_test_acme_app":   KeyRecord("k_acme_app", "acme", "app"),
    "gw_test_acme_view":  KeyRecord("k_acme_view", "acme", "viewer"),
    "gw_test_zen_app":    KeyRecord("k_zen_app", "zen", "app"),
    "gw_test_lab_app":    KeyRecord("k_lab_app", "lab", "app"),
    "gw_test_revoked":    KeyRecord("k_old", "acme", "app", revoked=True),
}
KEYS = {hash_key(raw): rec for raw, rec in KEYS_RAW.items()}


class FakeClock:
    def __init__(self):
        self.t = 1000.0
    def __call__(self) -> float:
        return self.t


@pytest.fixture
def env():
    clock = FakeClock()
    with TestClient(create_app(KEYS, clock)) as client:
        yield client, clock


def auth(raw):
    return {"Authorization": f"Bearer {raw}"}


def body(alias="fast", text="hi there", max_tokens=100):
    return {"model": alias, "messages": [{"role": "user", "content": text}], "max_tokens": max_tokens}


def test_missing_key_401(env):
    client, _ = env
    r = client.post("/v1/chat/completions", json=body())
    assert r.status_code == 401
    assert r.headers["www-authenticate"] == "Bearer"


@pytest.mark.parametrize("header", ["Bearer nope", "Basic gw_test_acme_app", "gw_test_acme_app",
                                    "Bearer gw_test_revoked"])
def test_bad_keys_401(env, header):
    client, _ = env
    r = client.post("/v1/chat/completions", json=body(), headers={"Authorization": header})
    assert r.status_code == 401


def test_viewer_cannot_chat_403(env):
    client, _ = env
    r = client.post("/v1/chat/completions", json=body(), headers=auth("gw_test_acme_view"))
    assert (r.status_code, r.json()["error"]["type"]) == (403, "forbidden")


def test_alias_not_allowed_403(env):
    client, _ = env
    assert client.post("/v1/chat/completions", json=body("smart"), headers=auth("gw_test_zen_app")).status_code == 403
    assert client.post("/v1/chat/completions", json=body("smart"), headers=auth("gw_test_acme_app")).status_code == 200


def test_auth_runs_before_validation(env):
    client, _ = env
    bad = {"model": "fast", "messages": []}
    assert client.post("/v1/chat/completions", json=bad).status_code == 401
    assert client.post("/v1/chat/completions", json=bad, headers=auth("gw_test_acme_app")).status_code == 422


def test_rpm_429_and_retry_after(env):
    client, clock = env
    for _ in range(10):                                   # zen: 10 RPM, refill 1 per 6 s
        assert client.post("/v1/chat/completions", json=body(max_tokens=10), headers=auth("gw_test_zen_app")).status_code == 200
    r = client.post("/v1/chat/completions", json=body(max_tokens=10), headers=auth("gw_test_zen_app"))
    assert r.status_code == 429
    assert r.headers["retry-after"] == "6"
    clock.t += 6
    assert client.post("/v1/chat/completions", json=body(max_tokens=10), headers=auth("gw_test_zen_app")).status_code == 200


def test_tenant_isolation_of_buckets(env):
    client, _ = env
    for _ in range(10):
        client.post("/v1/chat/completions", json=body(max_tokens=10), headers=auth("gw_test_zen_app"))
    assert client.post("/v1/chat/completions", json=body(max_tokens=10), headers=auth("gw_test_zen_app")).status_code == 429
    assert client.post("/v1/chat/completions", json=body(max_tokens=10), headers=auth("gw_test_lab_app")).status_code == 200


def test_tpm_429_retry_after_and_refund(env):
    client, clock = env
    # lab: 3,000 TPM = 50 tokens/s. "hi there" = ceil(8/4)+4 = 6 tokens estimated.
    r = client.post("/v1/chat/completions", json=body(max_tokens=2000), headers=auth("gw_test_lab_app"))
    assert r.json()["reserved_tokens"] == 2006
    # actual = 2 input words + 3 output = 5, so 2001 is refunded: bucket back near full
    r = client.post("/v1/chat/completions", json=body(max_tokens=2994), headers=auth("gw_test_lab_app"))
    assert r.status_code == 429                          # 3000 - 2006 + 2001 = 2995 < 3000 needed
    assert r.headers["retry-after"] == "1"               # 5 tokens short / 50 per s = 0.1 s -> 1


def test_request_bigger_than_tpm_is_400_not_429(env):
    client, _ = env
    r = client.post("/v1/chat/completions", json=body(max_tokens=3000), headers=auth("gw_test_lab_app"))
    assert r.status_code == 400


def test_stats_only_own_tenant(env):
    client, _ = env
    client.post("/v1/chat/completions", json=body(max_tokens=10), headers=auth("gw_test_acme_app"))
    r = client.get("/v1/stats?tenant=zen", headers=auth("gw_test_acme_view"))
    assert r.json()["tenant"] == "acme"                  # query param ignored
    assert client.get("/v1/stats", headers=auth("gw_test_acme_app")).status_code == 403


def test_tamil_estimate_is_higher():
    from gateway.limits import estimate_tokens
    from gateway.schemas import ChatRequest
    en = ChatRequest(model="fast", messages=[{"role": "user", "content": "umbrella sale"}])
    ta = ChatRequest(model="fast", messages=[{"role": "user", "content": "குடை விற்பனை"}])
    assert estimate_tokens(en) == 8          # ceil(13/4) + 4
    assert estimate_tokens(ta) == 16         # 1 ascii space -> 1, 11 Tamil code points -> 11, + 4
