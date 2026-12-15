"""The MCP server talks to a real gateway app in memory: httpx.ASGITransport for HTTP,
mcp.Client(server) for MCP (no stdio, no network)."""
import httpx
import pytest
from mcp import Client

from gateway.app import create_app
from gateway.config import KeyRecord, hash_key
from gateway_mcp.server import make_server

KEYS = {hash_key("acme_app"): KeyRecord("k_acme_app", "acme", "app"),
        hash_key("acme_view"): KeyRecord("k_acme_view", "acme", "viewer"),
        hash_key("zen_view"): KeyRecord("k_zen_view", "zen", "viewer")}
CHAT = {"model": "fast", "messages": [{"role": "user", "content": "hi"}], "max_tokens": 20}

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
async def gateway():
    app = create_app(KEYS)
    async with app.router.lifespan_context(app):          # builds router, limiters, cache
        yield app


async def chat(app, n: int) -> None:
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://gw") as c:
        for _ in range(n):
            r = await c.post("/v1/chat/completions", json=CHAT, headers={"Authorization": "Bearer acme_app"})
            assert r.status_code == 200


def server(app, key: str):
    return make_server("http://gw", key, transport=httpx.ASGITransport(app=app))


async def test_tools_are_listed_read_only_and_take_no_tenant(gateway):
    async with Client(server(gateway, "acme_view")) as client:
        tools = {t.name: t for t in (await client.list_tools()).tools}
    assert set(tools) == {"tenant_usage", "provider_health"}
    for t in tools.values():
        assert t.annotations.read_only_hint is True
        assert "tenant" not in t.input_schema.get("properties", {})      # tenant only from the key
    assert "provider" in tools["provider_health"].input_schema["properties"]
    assert "provider" not in tools["provider_health"].input_schema.get("required", [])


async def test_tenant_usage_counts_this_tenants_requests(gateway):
    await chat(gateway, 3)
    async with Client(server(gateway, "acme_view")) as client:
        r = await client.call_tool("tenant_usage", {})
    assert not r.is_error
    assert r.structured_content["tenant"] == "acme"
    assert r.structured_content["requests"] == 3
    assert r.structured_content["cost_usd"] >= 0


async def test_other_tenants_key_never_sees_acme(gateway):
    await chat(gateway, 3)
    async with Client(server(gateway, "zen_view")) as client:
        r = await client.call_tool("tenant_usage", {})
    assert r.structured_content["tenant"] == "zen" and r.structured_content["requests"] == 0


async def test_provider_health_and_filter(gateway):
    await chat(gateway, 2)
    async with Client(server(gateway, "acme_view")) as client:
        everyone = (await client.call_tool("provider_health", {})).structured_content["result"]
        only_a = (await client.call_tool("provider_health", {"provider": "fake-a"})).structured_content["result"]
        unknown = await client.call_tool("provider_health", {"provider": "nope"})
    by_name = {p["provider"]: p for p in everyone}
    assert by_name["fake-a"]["breaker"] == "closed"
    assert by_name["fake-a"]["complete"]["n"] == 2 and by_name["fake-a"]["error_rate"] == 0
    assert [p["provider"] for p in only_a] == ["fake-a"]
    assert unknown.is_error and "unknown provider" in unknown.content[0].text


async def test_app_role_key_is_refused_with_a_clear_error(gateway):
    async with Client(server(gateway, "acme_app")) as client:      # role app: chat only, no stats:read
        r = await client.call_tool("tenant_usage", {})
    assert r.is_error and "403" in r.content[0].text


async def test_gateway_down_is_a_tool_error_not_a_crash():
    def refuse(request):
        raise httpx.ConnectError("connection refused")
    mcp = make_server("http://gw", "acme_view", transport=httpx.MockTransport(refuse))
    async with Client(mcp) as client:
        r = await client.call_tool("tenant_usage", {})
    assert r.is_error and "unreachable" in r.content[0].text
