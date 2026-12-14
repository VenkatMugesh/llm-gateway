import importlib
import json

import pytest
from fastapi.testclient import TestClient

from gateway.config import hash_key


def load_main(monkeypatch, **env):
    for k in ("GATEWAY_KEYS_FILE", "DEMO_API_KEY", "GROQ_API_KEY", "GROQ_RPM", "GROQ_TPM", "MAX_IN_FLIGHT"):
        monkeypatch.delenv(k, raising=False)
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    import gateway.main
    return importlib.reload(gateway.main)        # main reads the environment at import time


def test_refuses_to_start_without_keys(monkeypatch):
    with pytest.raises(RuntimeError, match="no API keys"):
        load_main(monkeypatch)


def test_demo_key_works_with_fake_providers_and_healthz_needs_no_auth(monkeypatch):
    main = load_main(monkeypatch, DEMO_API_KEY="demo_key_for_tests")
    with TestClient(main.app) as client:
        assert client.get("/healthz").json() == {"status": "ok"}
        r = client.post("/v1/chat/completions", headers={"Authorization": "Bearer demo_key_for_tests"},
                        json={"model": "fast", "messages": [{"role": "user", "content": "hi"}], "max_tokens": 20})
        assert r.status_code == 200 and r.json()["served_by"] == "fake-a"


def test_keys_file_holds_hashes_only(monkeypatch, tmp_path):
    f = tmp_path / "keys.json"
    f.write_text(json.dumps([{"hash": hash_key("gw_live_abc"), "key_id": "k_zen_1", "tenant": "zen", "role": "app"}]))
    main = load_main(monkeypatch, GATEWAY_KEYS_FILE=str(f))
    rec = main.load_keys()[hash_key("gw_live_abc")]
    assert (rec.key_id, rec.tenant_id, rec.role, rec.revoked) == ("k_zen_1", "zen", "app", False)


def test_real_providers_get_limiter_and_admission_from_env(monkeypatch):
    main = load_main(monkeypatch, DEMO_API_KEY="demo_key_for_tests", GROQ_API_KEY="gsk_test_not_real",
                     GROQ_RPM="30", GROQ_TPM="6000", MAX_IN_FLIGHT="5")
    with TestClient(main.app):                   # the router is built at startup (lifespan)
        router = main.app.state.router
    assert set(router.limiters) == {"groq-fast", "groq-smart"}
    assert router.limiters["groq-fast"].limits.tpm == 6000
    assert router.max_in_flight == {"groq-fast": 5, "groq-smart": 5}
