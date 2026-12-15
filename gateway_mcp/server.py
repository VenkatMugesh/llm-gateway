"""MCP server for the LLM gateway: lets an AI assistant (Claude Desktop, Claude Code, an agent)
ask "what has my tenant spent, how is the cache doing, which provider is slow or failing?".

Design rules:
- READ-ONLY. Two tools, both only read the gateway's own stats endpoints.
- It is a CLIENT of the gateway, over HTTP, with a VIEWER key (role "viewer" = stats:read only).
  It never imports the gateway's internals, so it can't see more than the HTTP API allows.
- The TENANT comes from the key, never from a tool argument. A model can't be talked into
  asking for another tenant's numbers, because there is no argument to put it in (IDOR rule).

Run (stdio, for Claude Desktop / Claude Code):
    GATEWAY_URL=http://127.0.0.1:8000 GATEWAY_VIEWER_KEY=gw_live_... python -m gateway_mcp.server
"""
import os

import httpx
from mcp.server import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations
from pydantic import BaseModel

READ_ONLY = ToolAnnotations(read_only_hint=True, destructive_hint=False,
                            idempotent_hint=True, open_world_hint=False)


class CacheStats(BaseModel):
    hits: int
    misses: int
    hit_rate: float | None
    saved_usd: float


class TenantUsage(BaseModel):
    tenant: str
    requests: int
    cost_usd: float
    rpm_tokens_left: float
    tpm_tokens_left: float
    cache: CacheStats


class Latency(BaseModel):
    n: int
    p50_ms: float | None
    p95_ms: float | None


class ProviderHealth(BaseModel):
    provider: str
    breaker: str | None = None            # closed / open / half_open
    error_rate: float | None = None       # share of failed attempts in the recent window
    complete: Latency | None = None       # plain calls, successful attempts only
    stream_ttft: Latency | None = None    # time to first token for streams
    rate_factor: float | None = None      # provider limiter: 1.0 = full rate, <1 after a real 429


class GatewayError(ToolError):
    """A failure we expected (gateway down, key refused, unknown provider). Because it is a
    ToolError, the SDK returns it as a tool result with isError=true and OUR message, so the
    model can explain it. Any other exception counts as a crash: the model sees only
    "Error executing tool <name>" and the real text stays in the server log (no internals leak)."""


def make_server(base_url: str, api_key: str, transport: httpx.AsyncBaseTransport | None = None) -> MCPServer:
    mcp = MCPServer(
        "llm-gateway",
        instructions="Read-only usage and health numbers from an LLM gateway, for ONE tenant "
                     "(fixed by the server's key). Costs are USD. Latencies are milliseconds.")
    # One client for the server's lifetime (one connection pool), short timeout: a stats call
    # that takes more than 5 s means the gateway is in trouble, and the model should hear that.
    http = httpx.AsyncClient(base_url=base_url, headers={"Authorization": f"Bearer {api_key}"},
                             timeout=5.0, transport=transport)

    async def get(path: str) -> dict:
        try:
            r = await http.get(path)
        except httpx.HTTPError as e:
            raise GatewayError(f"gateway unreachable at {base_url}: {type(e).__name__}") from e
        if r.status_code in (401, 403):
            raise GatewayError(f"gateway refused the key ({r.status_code}): it needs role viewer or admin")
        if r.status_code != 200:
            raise GatewayError(f"gateway returned {r.status_code} for {path}")
        return r.json()

    @mcp.tool(annotations=READ_ONLY)
    async def tenant_usage() -> TenantUsage:
        """This tenant's totals since the gateway started: requests, cost in USD, cache hits and
        money saved, and how much of the per-minute request and token quota is left right now."""
        return TenantUsage.model_validate(await get("/v1/stats"))

    @mcp.tool(annotations=READ_ONLY)
    async def provider_health(provider: str | None = None) -> list[ProviderHealth]:
        """Health of each upstream LLM provider: breaker state, error rate, p50/p95 latency of
        successful calls, and the rate limiter's factor (below 1.0 means it was recently rate-limited).
        Pass a provider name to get only that one. Shared across tenants; holds no tenant data."""
        data = await get("/v1/providers")
        if provider is not None and provider not in data:
            raise GatewayError(f"unknown provider {provider!r}; known: {sorted(data)}")
        out = []
        for name in sorted(data):
            if provider is not None and name != provider:
                continue
            d = data[name]
            out.append(ProviderHealth(provider=name, breaker=d.get("breaker"), error_rate=d.get("error_rate"),
                                      complete=d.get("complete"), stream_ttft=d.get("stream_ttft"),
                                      rate_factor=(d.get("limiter") or {}).get("rate_factor")))
        return out

    return mcp


def main() -> None:
    url = os.environ.get("GATEWAY_URL", "http://127.0.0.1:8000")
    key = os.environ.get("GATEWAY_VIEWER_KEY")
    if not key:
        raise RuntimeError("set GATEWAY_VIEWER_KEY (create one: python -m scripts.new_key <tenant> viewer)")
    make_server(url, key).run()          # stdio: the client starts this process and talks over stdin/stdout


if __name__ == "__main__":
    main()
