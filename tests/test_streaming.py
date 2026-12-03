import asyncio
import json
import socket
import threading
import time
from contextlib import contextmanager

import httpx
import uvicorn
from fastapi.testclient import TestClient
from groq import AsyncGroq

from gateway.app import create_app
from gateway.providers.base import Delta, Done, ProviderError
from gateway.providers.fake import FakeProvider
from gateway.providers.groq_adapter import GroqProvider
from gateway.retry import AttemptLog
from gateway.router import Router
from gateway.schemas import ChatRequest
from tests.test_auth_limits import KEYS, auth, body

REQ = ChatRequest(model="fast", messages=[{"role": "user", "content": "hi there"}], max_tokens=20, stream=True)


def stream_body(max_tokens=100):
    return dict(body(max_tokens=max_tokens), stream=True)


def read_sse(resp) -> list[tuple[str, dict | str]]:
    """Parse an SSE response into (event, data) pairs. Default event name is 'message'."""
    events, name = [], "message"
    for line in resp.iter_lines():
        if line.startswith("event: "):
            name = line[7:]
        elif line.startswith("data: "):
            raw = line[6:]
            events.append((name, raw if raw == "[DONE]" else json.loads(raw)))
            name = "message"
    return events


def post_stream(routes, idle_s=10.0, max_tokens=100):
    with TestClient(create_app(KEYS, routes=routes, stream_idle_s=idle_s)) as client:
        with client.stream("POST", "/v1/chat/completions", json=stream_body(max_tokens),
                           headers=auth("gw_test_lab_app")) as r:
            status, ctype = r.status_code, r.headers.get("content-type", "")
            events = read_sse(r) if status == 200 else r.read()
        lab = client.app.state.limiters["lab"]
        return status, ctype, events, lab.tpm.tokens


def test_happy_stream():
    a, b = FakeProvider("A", words=4), FakeProvider("B")
    status, ctype, events, _ = post_stream({"fast": [a, b]})
    assert status == 200 and ctype.startswith("text/event-stream")
    deltas = [d["delta"] for e, d in events if isinstance(d, dict) and "delta" in d]
    assert deltas == ["w0 ", "w1 ", "w2 ", "w3 "]
    assert events[-2][1] == {"finish_reason": "stop", "served_by": "A"}
    assert events[-1][1] == "[DONE]"
    assert a.streams_closed == 1


def test_failover_before_first_token():
    a, b = FakeProvider("A", mode="down"), FakeProvider("B", words=2)
    status, _, events, _ = post_stream({"fast": [a, b]})
    assert status == 200
    assert events[-2][1]["served_by"] == "B"
    assert a.calls == ["down", "down"] and a.streams_closed == 2      # retried once, both closed


def test_all_fail_before_first_token_is_real_status():
    a, b = FakeProvider("A", mode="down"), FakeProvider("B", mode="down")
    status, ctype, _, tokens = post_stream({"fast": [a, b]})
    assert status == 503 and ctype.startswith("application/json")
    assert tokens > 2990                                               # full refund


def test_mid_stream_failure_is_in_band_and_no_failover():
    a, b = FakeProvider("A", mode="cut"), FakeProvider("B")
    status, _, events, tokens = post_stream({"fast": [a, b]}, max_tokens=100)
    assert status == 200                                               # already committed
    assert [d["delta"] for e, d in events if e == "message"] == ["w0 ", "w1 "]
    assert events[-1] == ("error", {"type": "provider_error", "message": "stream ended early"})
    assert b.calls == []                                               # never switch mid-answer
    # reserved 6 + 100 = 106; charged estimate 6 + ceil(6 chars / 4) = 8; so 98 refunded
    assert round(3000 - tokens) == 8


def test_stalled_stream_ends_with_error_event():
    a = FakeProvider("A", mode="stall")
    t0 = time.monotonic()
    status, _, events, _ = post_stream({"fast": [a, FakeProvider("B")]}, idle_s=0.2)
    assert status == 200 and time.monotonic() - t0 < 2
    assert events[0][1] == {"delta": "w0 "}
    assert events[-1][0] == "error" and events[-1][1]["type"] == "stream_stalled"


def test_slow_first_token_fails_over_within_attempt_budget():
    a, b = FakeProvider("A", mode="slow", delay=5), FakeProvider("B", words=1)
    r = Router({"fast": [a, b]}, deadline_s=0.6, attempt_timeout_s=0.25, min_attempt_s=0.1, rand=lambda: 0.0)
    log = AttemptLog()
    t0 = time.monotonic()
    first, agen, served = asyncio.run(r.open_stream(REQ, log))
    assert served == "B" and first == Delta("w0 ")
    assert 0.24 < time.monotonic() - t0 < 0.4
    assert log.errors == ["A:ProviderTimeout"] and a.streams_closed == 1


class FrozenClock:
    """Stops bucket refill so TPM numbers show exactly what was charged."""
    def __call__(self) -> float:
        return 1000.0


@contextmanager
def live_server(app):
    """A real uvicorn server on a free port. httpx's in-process ASGITransport buffers the whole
    response, so it can't show TTFT or a client leaving mid-stream; a real socket can."""
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    while not server.started:
        time.sleep(0.01)
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        thread.join(5)


def stream_over_socket(app, stop_after=None):
    with live_server(app) as url:
        t0, ttft, n = time.monotonic(), None, 0
        with httpx.Client(base_url=url, timeout=10) as c:
            with c.stream("POST", "/v1/chat/completions", json=stream_body(100),
                          headers=auth("gw_test_lab_app")) as r:
                for line in r.iter_lines():
                    if line.startswith("data: "):
                        n += 1
                        ttft = ttft or time.monotonic() - t0
                        if n == stop_after:
                            break                     # client leaves; the with-block closes the socket
        total = time.monotonic() - t0
        time.sleep(0.3)                               # give the server time to notice
    return ttft, total, n


def test_real_socket_ttft_is_first_word_not_whole_reply():
    a = FakeProvider("A", words=20, token_delay=0.05)
    app = create_app(KEYS, clock=FrozenClock(), routes={"fast": [a, FakeProvider("B")]})
    ttft, total, n = stream_over_socket(app)
    assert n == 22 and ttft < 0.2 and total > 0.9    # 19 gaps x 50 ms = 0.95 s after the first word


def test_client_disconnect_closes_upstream_and_settles():
    a = FakeProvider("A", words=200, token_delay=0.02)
    app = create_app(KEYS, clock=FrozenClock(), routes={"fast": [a, FakeProvider("B")]})
    ttft, total, n = stream_over_socket(app, stop_after=3)
    assert n == 3 and total < 1                       # left early, didn't wait for 200 words (4 s)
    assert a.streams_closed == 1                      # upstream generator closed, not left running
    assert a.calls == ["ok"]
    charged = 3000 - app.state.limiters["lab"].tpm.tokens
    # reserved 6 + 100 = 106. Charged = input estimate 6 + ceil(streamed chars / 4); a few more words
    # may be sent before the server notices the closed socket, but far fewer than 200.
    assert 6 < charged < 40, charged


def test_groq_adapter_stream_parses_chunks_and_usage():
    def chunk(content=None, finish=None, usage=None):
        c = {"id": "x", "object": "chat.completion.chunk", "created": 0, "model": "m",
             "choices": [{"index": 0, "delta": ({"content": content} if content else {}),
                          "finish_reason": finish}]}
        if usage:
            c["x_groq"] = {"id": "req_1", "usage": usage}
        return f"data: {json.dumps(c)}\n\n"
    sse = (chunk("Hel") + chunk("lo") +
           chunk(finish="stop", usage={"prompt_tokens": 9, "completion_tokens": 2, "total_tokens": 11}) +
           "data: [DONE]\n\n")
    http = httpx.AsyncClient(transport=httpx.MockTransport(
        lambda r: httpx.Response(200, text=sse, headers={"content-type": "text/event-stream"})))
    p = GroqProvider("groq-qwen", "qwen/qwen3.8-27b", AsyncGroq(api_key="t", http_client=http, max_retries=0), 0.3, 0.6)

    async def collect():
        return [e async for e in p.stream(REQ)]
    assert asyncio.run(collect()) == [Delta("Hel"), Delta("lo"), Done("stop", 9, 2)]


def test_groq_adapter_stream_status_error_before_first_chunk():
    http = httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(503, json={})))
    p = GroqProvider("g", "m", AsyncGroq(api_key="t", http_client=http, max_retries=0), 0.3, 0.6)

    async def first():
        return await anext(p.stream(REQ))
    try:
        asyncio.run(first())
        assert False, "expected ProviderError"
    except ProviderError:
        pass
