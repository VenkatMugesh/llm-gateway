import asyncio
import httpx
import pytest
from groq import AsyncGroq

from gateway.schemas import ChatRequest
from gateway.providers.groq_adapter import GroqProvider
from gateway.providers.base import (
    ProviderReply, ProviderError, ProviderTimeout, ProviderRateLimited,
    ProviderBadRequest, ProviderConfigError, ProviderInvalidResponse,
)


REQ = ChatRequest(model="fast", messages=[{"role": "user", "content": "hi there"}], max_tokens=20)
OK_BODY = {"id": "x", "object": "chat.completion", "created": 0, "model": "m",
           "choices": [{"index": 0, "finish_reason": "stop",
                        "message": {"role": "assistant", "content": "hello"}}],
           "usage": {"prompt_tokens": 9, "completion_tokens": 1, "total_tokens": 10}}


def make_provider(handler, max_retries=0):
    calls = []
    def counting(request):
        calls.append(request)
        return handler(request)
    http = httpx.AsyncClient(transport=httpx.MockTransport(counting))
    client = AsyncGroq(api_key="test", http_client=http, max_retries=max_retries)
    return GroqProvider("groq-qwen", "qwen/qwen3.8-27b", client, 0.3, 0.6), calls


def run(p):
    return asyncio.run(p.complete(REQ))


def test_ok():
    p, calls = make_provider(lambda r: httpx.Response(200, json=OK_BODY))
    reply = run(p)
    assert reply == ProviderReply("hello", "stop", 9, 1)
    assert len(calls) == 1


@pytest.mark.parametrize("status,exc", [
    (500, ProviderError), (503, ProviderError), (400, ProviderBadRequest),
    (422, ProviderBadRequest), (401, ProviderConfigError), (404, ProviderConfigError),
    (429, ProviderRateLimited),
])
def test_status_mapping(status, exc):
    p, calls = make_provider(lambda r: httpx.Response(status, json={"error": {"message": "x"}}))
    with pytest.raises(exc):
        run(p)
    assert len(calls) == 1


def test_retry_after():
    p, _ = make_provider(lambda r: httpx.Response(429, headers={"retry-after": "7"}, json={}))
    with pytest.raises(ProviderRateLimited) as ei:
        run(p)
    assert ei.value.retry_after == 7.0


def test_timeout_and_connection():
    def to(r): raise httpx.ReadTimeout("slow", request=r)
    def ce(r): raise httpx.ConnectError("refused", request=r)
    p, _ = make_provider(to)
    with pytest.raises(ProviderTimeout):
        run(p)
    p, _ = make_provider(ce)
    with pytest.raises(ProviderError):
        run(p)


def test_empty_choices():
    body = dict(OK_BODY, choices=[])
    p, _ = make_provider(lambda r: httpx.Response(200, json=body))
    with pytest.raises(ProviderInvalidResponse):
        run(p)


def test_sdk_default_retries():
    p, calls = make_provider(lambda r: httpx.Response(500, json={}), max_retries=2)
    with pytest.raises(ProviderError):
        run(p)
    assert len(calls) == 3
