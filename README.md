# LLM Reliability Gateway

One shared HTTP layer between applications and LLM providers. Every LLM call goes through it. It keeps each tenant inside its quota, keeps the whole organisation under each provider's limits, retries only when a retry can help, stops calling broken providers, fails over to a backup, sheds load fast instead of timing out, and writes one log line per request with tokens, cost and latency.

Apps send an OpenAI-style chat request to the gateway instead of to the provider. They change the base URL and the key, nothing else.

## Measured results

All numbers are from `scripts/load_test.py` against a simulated provider (seeded, so the runs repeat). They show how the gateway behaves, not how fast a real provider is.

**Overload: 6 requests/s sent at a provider that can serve 4/s, 180 requests, 2 s budget each.**

| Setup | 200 | 503 (fast refusal) | 504 (timed out) | Useful throughput |
|---|---|---|---|---|
| No admission limit | 13 | 0 | 167 | 0.41/s |
| Admission limit 9 in flight | 21 | 50 | 109 | |
| Admission limit 8 | 90 | 55 | 35 | |
| Admission limit 7 | 118 | 57 | 5 | |
| Admission limit 6 | 120 | 60 | **0** | **3.86/s** |

Without a limit the queue grows, every request waits past its budget, and the provider keeps working on 121 requests whose callers had already given up (congestion collapse). The provider has 5 slots and takes 1.0-1.5 s per call. With the limit at 6 in flight (5 being served + 1 waiting, so even the waiting call finishes inside its 2 s budget), the excess gets an honest 503 in milliseconds and the rest succeed. Little's Law gives the same answer: in flight = throughput × time in system ≈ 4/s × 1.5 s = 6.

**Faults: provider A returns 500 on 40% of calls from t = 5 s, B healthy, 400 requests.** 400/400 succeeded. A's breaker opened; traffic moved to B (A 134 calls, B 276).

## Request path

Cheap checks first, and each limit sits right before the resource it protects.

```
authenticate (key -> tenant)          401
validate body                         422
authorise alias for this tenant       403
tenant requests-per-minute bucket     429 + Retry-After
cache lookup (opt-in, per tenant)     hit -> 200, no provider call
tenant tokens-per-minute reservation  429 + Retry-After
for each provider in the route:
    admission (max in flight)         full -> skip provider (503 if none left)
    provider limiter (RPM + TPM, 95%) no room -> next provider
    circuit breaker                   open -> next provider
    call with per-attempt timeout     retry once on 5xx, then fail over
respond, store in cache, log line     (in finally, so rejections are logged too)
```

## Features

| Area | What it does |
|---|---|
| Auth and tenants | Bearer keys stored as SHA-256 hashes; roles `app` / `viewer` / `admin`; per-tenant alias allow-list |
| Tenant limits | Requests and tokens per minute (token buckets). Tokens are reserved before the call and settled after it |
| Provider limiter | Two buckets per provider at 95% of its published limit; halves its rate on a real 429 and recovers slowly (AIMD) |
| Priority | `high` / `normal` / `low` tenants; normal leaves 20% of the provider's room for high, low leaves 50% and never fails over |
| Retry | Once, only on 5xx-type errors, with jitter, inside the 3 s deadline, capped by a retry budget per provider (10% extra load) |
| Circuit breaker | Per provider; opens at ≥ 50% failures of the last 10 calls; one probe after the cooldown |
| Failover | Ordered providers per model alias; deadline of 3 s across all attempts |
| Load shedding | Per-provider admission limit; over it the gateway answers 503 at once instead of queueing |
| Streaming (SSE) | Failover only before the first token; after it, an `error` event and close |
| Cache | Opt-in exact cache per tenant (SHA-256 key, TTL, LRU), single-flight for identical concurrent requests; semantic cache built but off by default |
| Observability | One JSON line per request: request id, tenant, alias, served_by, status, latency, TTFT, tokens, cost, retries, errors, attempts. `/v1/stats` and `/v1/providers` |

## Run it

Needs Docker. No provider key is needed: without `GROQ_API_KEY` the gateway uses fake providers.

```bash
cp .env.example .env              # then set DEMO_API_KEY to a long random string
docker compose up --build
```

```bash
curl -s localhost:8000/healthz
curl -s localhost:8000/v1/chat/completions \
  -H "Authorization: Bearer $DEMO_API_KEY" -H "Content-Type: application/json" \
  -d '{"model":"fast","messages":[{"role":"user","content":"hi"}],"max_tokens":20}'
```

Expected: `{"status":"ok"}`, then a 200 with `"served_by":"fake-a"`.

To call real models, set `GROQ_API_KEY` in `.env`, plus `GROQ_RPM` / `GROQ_TPM` from your Groq console limits and the per-million-token prices so `cost_usd` is real.

Without Docker:

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
python -m pytest -q                                   # 117 tests
DEMO_API_KEY=dev-key uvicorn gateway.main:app --port 8000
python -m scripts.load_test                           # overload and fault runs
```

## Ask the gateway from an AI assistant (MCP)

`gateway_mcp/server.py` is a small read-only MCP server. An assistant such as Claude Code or Claude Desktop can then answer "what has my tenant spent?" or "which provider is slow right now?" from live gateway numbers.

| Tool | Returns |
|---|---|
| `tenant_usage` | requests, cost (USD), cache hits and savings, quota left this minute, for the key's tenant |
| `provider_health(provider?)` | breaker state, error rate, p50/p95 latency, rate-limiter factor per provider |

It calls the gateway's HTTP API with a **viewer** key, so it can read stats but never send chat requests, and the tenant comes from the key, never from a tool argument.

```bash
pip install -r requirements-mcp.txt
python -m scripts.new_key acme viewer          # add the row to keys.json, keep the raw key
claude mcp add --env GATEWAY_URL=http://127.0.0.1:8000 --env GATEWAY_VIEWER_KEY=gw_live_... \
  --transport stdio llm-gateway -- python /absolute/path/to/repo/gateway_mcp/server.py
```

## Configuration

All configuration comes from environment variables, so one image runs on a laptop, in CI and on a server.

| Variable | Required | Meaning |
|---|---|---|
| `DEMO_API_KEY` | one of these two | One admin key for tenant `acme`, for demos |
| `GATEWAY_KEYS_FILE` | one of these two | Path to a JSON list of `{hash, key_id, tenant, role}`. Create rows with `python -m scripts.new_key <tenant> <role>` |
| `GROQ_API_KEY` | no | Real Groq routes instead of fake providers |
| `GROQ_RPM`, `GROQ_TPM` | no | Groq's limits for your account per model (default 30 / 6000) |
| `MAX_IN_FLIGHT` | no | Admission limit per provider (default 8) |
| `GROQ_*_PRICE_IN/OUT` | no | $ per million tokens, for cost in the logs |

The gateway refuses to start if no key source is set.

## Design decisions

- **One process, one worker.** Buckets, breakers, cache and admission counts live in memory. Two workers would mean two sets of counters, each allowing the full limit. Scaling out needs shared state (Redis with atomic scripts), which is out of scope for v1.
- **Reject at tenant limits, wait (within the deadline) at provider limits.** A tenant's excess should not hold connections that other tenants need.
- **The breaker ignores 429s.** A rate-limited provider is healthy; it is our quota that is used up.
- **No retry on timeout.** A timed-out attempt has already used half the deadline and a hanging provider usually hangs again.
- **Cache is opt-in and keyed by tenant.** LLM output varies; and without the tenant in the key one tenant could receive an answer built from another tenant's prompt.

Full reasoning, error policy and capacity maths: [docs/gateway-design.md](docs/gateway-design.md).

## Layout

```
gateway/
  main.py             entrypoint: reads env, builds providers and limits
  app.py              FastAPI app, request path, streaming
  auth.py, config.py  keys, tenants, roles
  limits.py           token bucket
  provider_limits.py  per-provider limiter (AIMD, priority)
  retry.py            retry policy, retry budget
  breaker.py          circuit breaker
  router.py           failover, deadline, admission
  cache.py            exact + semantic cache, single-flight
  observability.py    request id, canonical log line, stats
  providers/          Groq adapter, fake and simulated providers, fault injector
scripts/              load test, key generator, semantic-threshold experiments
gateway_mcp/          read-only MCP server (tenant usage, provider health)
tests/                117 tests, no network, fake clocks
```
