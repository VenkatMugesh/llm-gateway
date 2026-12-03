import json
import logging

import pytest
from fastapi.testclient import TestClient

from gateway.app import create_app
from gateway.observability import JsonFormatter, Metrics, RequestRecord, cost_usd, nearest_rank, request_id_var
from gateway.providers.fake import FakeProvider
from tests.test_auth_limits import KEYS, auth, body
from tests.test_streaming import read_sse


def request_lines(caplog):
    return [r.fields for r in caplog.records if r.name == "gateway.request"]


@pytest.fixture
def client_for(caplog):
    caplog.set_level(logging.INFO, logger="gateway")
    def make(routes):
        return TestClient(create_app(KEYS, routes=routes))
    return make


def test_one_line_per_request_with_cost(client_for, caplog):
    a = FakeProvider("A", price_in=0.30, price_out=0.60)
    with client_for({"fast": [a, FakeProvider("B")]}) as c:
        r = c.post("/v1/chat/completions", json=body(max_tokens=50), headers=auth("gw_test_lab_app"))
    lines = request_lines(caplog)
    assert len(lines) == 1
    line = lines[0]
    assert line["request_id"] == r.headers["x-request-id"]          # same id in log and response
    assert (line["tenant"], line["key_id"], line["alias"]) == ("lab", "k_lab_app", "fast")
    assert (line["status"], line["served_by"], line["usage_source"]) == (200, "A", "reported")
    assert (line["input_tokens"], line["output_tokens"]) == (2, 3)
    assert line["cost_usd"] == pytest.approx((2 * 0.30 + 3 * 0.60) / 1_000_000)
    assert [x["outcome"] for x in line["attempts"]] == ["ok"]
    assert "gw_test_lab_app" not in json.dumps(line)               # the raw key never reaches logs


def test_incoming_request_id_kept_only_if_safe(client_for, caplog):
    with client_for({"fast": [FakeProvider("A"), FakeProvider("B")]}) as c:
        ok = c.post("/v1/chat/completions", json=body(), headers={**auth("gw_test_lab_app"),
                                                                  "X-Request-ID": "trace-abc-12345"})
        bad = c.post("/v1/chat/completions", json=body(), headers={**auth("gw_test_lab_app"),
                                                                   "X-Request-ID": 'x"}\n{"admin":true'})
    assert ok.headers["x-request-id"] == "trace-abc-12345"
    assert len(bad.headers["x-request-id"]) == 32 and '"' not in bad.headers["x-request-id"]


def test_failed_auth_is_logged_without_tenant(client_for, caplog):
    with client_for({"fast": [FakeProvider("A"), FakeProvider("B")]}) as c:
        c.post("/v1/chat/completions", json=body())
    line = request_lines(caplog)[-1]
    assert (line["status"], line["tenant"], line["cost_usd"]) == (401, None, 0.0)


def test_all_down_logs_every_attempt_and_costs_nothing(client_for, caplog):
    a, b = FakeProvider("A", mode="down"), FakeProvider("B", mode="down")
    with client_for({"fast": [a, b]}) as c:
        c.post("/v1/chat/completions", json=body(), headers=auth("gw_test_lab_app"))
    line = request_lines(caplog)[-1]
    assert line["status"] == 503 and line["served_by"] is None and line["cost_usd"] == 0.0
    assert [(x["provider"], x["outcome"]) for x in line["attempts"]] == [
        ("A", "ProviderError"), ("A", "ProviderError"), ("B", "ProviderError"), ("B", "ProviderError")]
    assert line["retries"] == 2


def test_stream_line_written_after_stream_with_ttft(client_for, caplog):
    a = FakeProvider("A", mode="cut")
    with client_for({"fast": [a, FakeProvider("B")]}) as c:
        with c.stream("POST", "/v1/chat/completions", json=dict(body(max_tokens=100), stream=True),
                      headers=auth("gw_test_lab_app")) as r:
            read_sse(r)
    line = request_lines(caplog)[-1]
    assert (line["stream"], line["status"], line["finish"], line["usage_source"]) == (
        True, 200, "stream_error", "estimated")
    assert line["ttft_ms"] is not None and line["ttft_ms"] <= line["latency_ms"]
    assert (line["input_tokens"], line["output_tokens"]) == (6, 2)  # estimate 6 + ceil(6 chars / 4)


def test_breaker_log_carries_request_id(client_for, caplog):
    a = FakeProvider("A", mode="down")
    with client_for({"fast": [a, FakeProvider("B")]}) as c:
        for _ in range(5):                                          # 10 failed calls opens A
            c.post("/v1/chat/completions", json=body(), headers=auth("gw_test_lab_app"))
    opened = [r for r in caplog.records if r.name == "gateway.breaker" and "-> open" in r.getMessage()]
    assert len(opened) == 1
    assert opened[0].request_id == request_lines(caplog)[4]["request_id"]   # the 5th request opened it


def test_nearest_rank_p95():
    values = [float(v) for v in range(100, 2001, 100)]             # 100 .. 2000, 20 values
    assert nearest_rank(values, 95) == 1900                         # rank ceil(19.0) = 19
    assert nearest_rank(values, 50) == 1000                         # rank 10
    assert nearest_rank([], 95) is None


def test_metrics_split_ttft_and_exclude_errors_from_latency():
    m = Metrics()
    ok = RequestRecord("r1", tenant="lab")
    ok.log.attempts = [{"provider": "A", "outcome": "ProviderTimeout", "ms": 1500.0},
                       {"provider": "B", "outcome": "ok", "ms": 700.0}]
    st = RequestRecord("r2", tenant="lab", stream=True)
    st.log.attempts = [{"provider": "B", "outcome": "ok", "ms": 90.0}]
    m.observe(ok)
    m.observe(st)
    s = m.provider_stats()
    assert "complete" not in s["A"] and s["A"]["error_rate"] == 1.0  # 1,500 ms timeout not a latency
    assert s["B"]["complete"]["p95_ms"] == 700.0
    assert s["B"]["stream_ttft"]["p95_ms"] == 90.0                  # kept apart from whole replies


def test_stats_show_own_cost_only(client_for, caplog):
    with client_for({"fast": [FakeProvider("A"), FakeProvider("B")]}) as c:
        for _ in range(3):
            c.post("/v1/chat/completions", json=body(), headers=auth("gw_test_acme_app"))
        c.post("/v1/chat/completions", json=body(), headers=auth("gw_test_zen_app"))
        s = c.get("/v1/stats", headers=auth("gw_test_acme_view")).json()
    assert s["requests"] == 3                                       # zen's request not counted
    assert s["cost_usd"] == pytest.approx(3 * cost_usd(0.30, 0.60, 2, 3))


def test_json_formatter_one_line():
    token = request_id_var.set("req-12345678")
    try:
        rec = logging.getLogger("gateway.request").makeRecord(
            "gateway.request", logging.INFO, __file__, 1, "request", (), None,
            extra={"fields": {"status": 200, "tenant": "lab"}})
    finally:
        request_id_var.reset(token)
    out = JsonFormatter().format(rec)
    assert "\n" not in out
    d = json.loads(out)
    assert (d["request_id"], d["status"], d["tenant"], d["msg"]) == ("req-12345678", 200, "lab", "request")
