# LLM Reliability Gateway: Design Doc

| | |
|---|---|
| **Author** | Venkat Mugesh S |
| **Date** | 2026-11-25 (first draft); updated 2026-12-13 |
| **Status** | v1 built and shipped as a Docker image. This version matches the code |
| **Build window** | 27 Nov – 13 Dec 2026 |

---

## 1. Context and problem

Applications that call LLM providers directly each have to solve the same problems on their own: provider rate limits (requests and tokens per minute), outages, calls that hang instead of failing, retries that turn a small outage into a retry storm, provider keys copied into every app, and no shared view of cost or latency. When one provider degrades, every app degrades with it, because none of them has a second path.

The gateway is one shared layer between applications and LLM providers. Every LLM call goes through it. It enforces per-tenant limits, retries only when a retry can help, stops calling broken providers, fails over to backups, and logs every request with its tokens, cost and latency.

This is the same problem I've worked on with third-party ad-platform APIs: per-account quotas, retries with backoff, and cleaning up after partial failures. LLM providers are that problem with tighter limits and higher cost per call.

---

## 2. Goals and non-goals

### Goals

1. A request succeeds whenever at least one provider in its route is healthy and the 3 s deadline allows.
2. No tenant can use more than its own request and token quota.
3. Under overload, clients get fast, honest errors (429 / 503 with Retry-After), never slow timeouts: zero 504s at 1.5× capacity.
4. Every request is logged with tenant, alias, provider, tokens, cost, status and latency, so cost and failover are visible per request.
5. Adding or changing a provider is a configuration change plus one adapter; no client changes.

### Non-goals

1. No embeddings, image models or fine-tuning endpoints.
2. No semantic cache in production. It is built (single-turn prompts only, partitioned per tenant, alias, `max_tokens` and system prompt) but **off by default**: with the small embedder tested, different questions scored above any threshold that also caught real paraphrases, so it would return wrong answers. Exact-repeat caching is the supported mode.
3. No UI or billing system; cost is logged, not invoiced.
4. No multiple gateway instances sharing state (Redis, multiple regions). One process; limits and breakers live in memory.
5. No full compatibility with every OpenAI response field; the response is a simplified shape.
6. No stored conversations; each request is independent.

---

## 3. Requirements

### Functional requirements

1. Accept `POST /v1/chat/completions` with an OpenAI-style chat body (`model`, `messages`, `max_tokens`, `stream`, `cache`).
2. Identify the tenant from `Authorization: Bearer <key>`; check the requested alias is allowed for that tenant.
3. Enforce each tenant's requests per minute (RPM) and tokens per minute (TPM).
4. Resolve a model alias to an ordered provider list and call providers with retry, circuit breakers and failover.
5. Support streamed (SSE) and plain responses.
6. Serve exact repeats from a per-tenant cache when the client opts in (`cache: "exact"`).
7. Write one structured log line per request and one per breaker state change.

### Non-functional requirements

| Requirement | Target | Source |
|---|---|---|
| Gateway overhead (time added on top of the provider) | p95 ≤ 20 ms | Earlier prototype logs: request ms − LLM span ms ≈ 2-4 ms |
| Request deadline (plain responses) | Every request ends within 3 s | Deadline and attempt budget (section 5) |
| Availability through failover | Succeeds if any provider in the route is healthy within the deadline | Failover router |
| Overload behaviour | 0 × 504 at 1.5× capacity; excess gets 429/503 | Load test (section 11): 167 → 0 timeouts with admission limit 6 |
| Tenant isolation | A tenant above quota gets 429; others unaffected | Per-tenant buckets |
| Logging coverage | 100% of requests logged, including rejections at stage 1 | Logging middleware `finally` |

---

## 4. API

### Endpoint

`POST /v1/chat/completions`, authenticated with `Authorization: Bearer <tenant key>`.

The request follows the OpenAI chat format because Groq and most providers already accept it and most client libraries can send it, so clients can usually point at the gateway by changing only the base URL.

### Example request

```json
{
  "model": "fast",
  "messages": [
    {"role": "system", "content": "You write short ad headlines."},
    {"role": "user", "content": "Headline for a monsoon umbrella sale in Chennai."}
  ],
  "max_tokens": 60,
  "stream": false,
  "cache": false
}
```

### Example response

```json
{
  "id": "req_7f3a9c",
  "model": "fast",
  "served_by": "groq-qwen",
  "content": "Monsoon-proof your commute: umbrellas 30% off this week",
  "finish_reason": "stop",
  "usage": {"input_tokens": 41, "output_tokens": 14},
  "cost_usd": 0.0000207,
  "cached": false
}
```

### Error body

```json
{"error": {"type": "rate_limited", "message": "tenant 'acme' is over its tokens-per-minute limit"}}
```

### Status codes

| Code | Cause | Retry-After? | What the client should do |
|---|---|---|---|
| 200 | Success (from a provider or the cache) | No | Use the response |
| 400 | Unknown alias, or the provider rejected the request (e.g. prompt exceeds context window) | No | Fix the request |
| 401 | Missing or unknown API key | No | Fix credentials |
| 403 | Key valid, alias not allowed for this tenant | No | Request access or use an allowed alias |
| 422 | Body failed validation (e.g. `max_tokens` outside 1-4,096) | No | Fix the body |
| 429 | This tenant's RPM or TPM bucket is empty | Yes: tokens needed ÷ refill rate, rounded up | Wait, then retry |
| 500 | Gateway bug or configuration error (e.g. missing provider key) | No | Report it; retrying won't help |
| 502 | A provider answered but no provider produced a usable response | No | Retry later |
| 503 | Admission full, or no provider available within the deadline (breakers open, provider quotas used up, all failed) | Yes: admission ≈ 2 s; breakers = smallest remaining cooldown | Wait, then retry |
| 504 | The 3 s deadline ran out | No | Retry with backoff |

**Streams:** the status code is sent with the first byte. If a provider fails after the first byte, the gateway can't change the status or fail over; it sends an SSE `error` event and closes the stream. Failover for streams happens only before the first byte.

---

## 5. Request path

Rule for the order: **cheap checks first, and each limit placed right before the resource it protects.**

| # | Stage | Rejects with | Why it sits here |
|---|---|---|---|
| 1 | Authenticate key → tenant | 401 | FastAPI runs dependencies before it reports body errors, so an unknown caller gets 401, not a 422 that describes our schema |
| 2 | Validate body (pydantic) | 422 | Costs nothing; malformed requests must not consume any quota |
| 3 | Authorise alias for this tenant | 403 / 400 | Needs both the tenant (1) and the alias from the body (2) |
| 4 | Tenant RPM bucket (reject policy) | 429 | Protects the gateway itself; a cache hit is still gateway work, so it counts |
| 5 | Cache lookup (opt-in, per tenant) | — (hit returns 200) | Cheapest possible answer; skips everything that touches providers |
| 6 | Tenant TPM reservation (input estimate + `max_tokens`) | 429 | TPM shares provider tokens; cache hits use none, so it comes after the cache |
| 7 | Per provider in the route: admission (max in flight) → provider limiter (RPM + TPM at 95%) → breaker → call with attempt timeout; error policy decides retry / failover | 503 / 504 / 400 / 502 / 500 | The expensive part goes last; each provider has its own admission, limiter, breaker and retry budget |
| 8 | Respond, store in cache, settle tokens, write log line (`finally`) | — | Every request is logged, including those rejected at stage 1 |

**TPM refunds:** if no provider produces a reply, the stage 6 reservation is refunded in full. On success it is settled to the real usage (`input + output` tokens): unused tokens go back, extra tokens become debt. The provider limiter follows its own rule: refund only for errors where the provider certainly did no work (5xx, 429, 400, config errors); a timeout keeps its reservation, because the provider may still be generating.

### Cache rules

- **Key:** SHA-256 of canonical JSON (sorted keys, compact separators) of `{version, tenant, alias, max_tokens, messages}`. `stream` is not in the key, so a stream and a plain request share entries. No text normalisation: changing a prompt's whitespace may change the answer.
- **Tenant id in the key** is mandatory: without it, one tenant could receive an answer generated from another tenant's private prompt. Each tenant also has its own store (defence in depth, and one tenant cannot evict another's entries).
- **Opt-in** (`cache: "exact"`), because LLM output varies between calls; repeating one stored answer suits eval reruns and FAQ prompts, not creative requests.
- **What is stored:** only complete answers (`finish_reason` "stop", non-empty). Never errors, cut answers, or streams the client left.
- **Streams** fill the cache when they finish normally, and a hit is replayed as one delta + finish event.
- **Expiry and size:** TTL 1 hour (lazy delete: checked on read, `age >= ttl` is a miss); at most 1,000 entries per tenant, least recently used evicted first.
- **Single-flight:** identical requests that arrive together make one provider call; the others wait for its result (bounded by their deadline). If the leader fails, followers call the provider themselves. Streams are not coalesced (it would remove their time-to-first-token benefit).
- **Accounting:** a hit has `served_by: "cache"`, 0 tokens, 0 cost, and `saved_usd` = the original call's cost. Hits are not counted in provider latency.

### Deadline and attempt budget

- **Deadline:** 3 s for the whole request, across all attempts and providers.
- **Attempt timeout:** per provider, default 1.5 s, set above that provider's normal p99 latency (not the mean). A slow-but-healthy model gets a larger value; otherwise every normal slow call would look like a failure.
- **Budget for each attempt:** min(1.5 s, deadline − time already used). If the time left reaches 0, the request ends with 504.

Worked timeline, `fast` = [A, B]:
- **A hangs:** A times out at 1.5 s (no retry on timeout); B's budget is min(1.5, 1.5) = 1.5 s; B answers in 0.7 s; total 2.2 s, 200.
- **A down:** A fails at 0.1 s; one retry after ≤ 0.5 s jitter, fails again at about 0.5 s; B's budget is min(1.5, 2.5) = 1.5 s; B answers in 0.7 s; total about 1.2 s, 200.
- **Both hang:** A times out at 1.5 s, B times out at 3.0 s; deadline used up: 504.

---

## 6. Components

| Component | Responsibility | Built from |
|---|---|---|
| Schemas (`ChatRequest`, `ChatResponse`) | Validate input, define the response shape | pydantic |
| Auth (`auth.py`, `config.py`) | Key (stored as SHA-256) → tenant, role, alias permission | Tenant auth + RBAC |
| Tenant buckets (RPM, TPM) | Per-tenant limits, reject with 429 + Retry-After; TPM reserve then settle | Token bucket (`try_acquire`) |
| Cache | Per-tenant exact cache, TTL, LRU, single-flight | `cache.py` |
| Admission (per provider) | At most `max_in_flight` calls at one provider; over it, skip that provider (503 if none left) | `router.py` |
| Provider limiter (per provider) | Two buckets at 95% of the provider's RPM and TPM; one reservation per attempt; ×0.5 rate on a real 429 (floor 0.25), +2% per success (AIMD) | `provider_limits.py` |
| Tenant priority | `high` keeps 0%, `normal` keeps 20%, `low` keeps 50% of the provider's room free; `low` never fails over | `PRIORITY_KEEP` |
| Circuit breaker (per provider) | Stop calling broken providers; one probe after cooldown | `breaker.py` |
| Retry with jitter + retry budget | One retry on ProviderError / InvalidResponse; budget per provider caps retries at 10% extra load | `retry.py` |
| Failover router | Alias → ordered providers; deadline across all attempts | `router.py` |
| Provider adapters | Convert each SDK to `ProviderReply` / stream events; raise only `ProviderFailure` subclasses | `providers/` |
| Logging + request id | One canonical JSON line per request; request id in a ContextVar | `observability.py` |
| Error handler | Map `GatewayError` subclasses to status, body and headers | `errors.py` |
| Entrypoint | Read environment, build keys, providers, limits | `main.py` |

### Provider interface

```python
class Provider(Protocol):
    name: str
    price_in: float     # $ per million input tokens
    price_out: float    # $ per million output tokens
    async def complete(self, req: ChatRequest) -> ProviderReply: ...
    def stream(self, req: ChatRequest) -> AsyncIterator[Delta | Done]: ...
```

Every adapter returns a `ProviderReply(text, finish_reason, input_tokens, output_tokens)` and raises **only the six `ProviderFailure` subclasses** (`ProviderError`, `ProviderTimeout`, `ProviderRateLimited`, `ProviderBadRequest`, `ProviderConfigError`, `ProviderInvalidResponse`), translating its SDK's own exceptions. The SDK's own hidden retries are switched off (`max_retries=0`), so the gateway's retry policy is the only one. The error policy depends on this promise.

---

## 7. Error policy

| Provider outcome | Retry same provider? | Fail over? | Counts in breaker? | Provider limiter | Client sees if all fail |
|---|---|---|---|---|---|
| ProviderError (5xx, connection) | Once, jitter ≤ 0.5 s, if budget and time allow | Yes | Yes | Refund | 503 + Retry-After |
| ProviderTimeout | No | Yes | Yes | Keep (provider may still be working) | 504 if deadline used up |
| ProviderRateLimited (real 429) | No | Yes | No | Refund; halve rate, empty buckets | 503 + Retry-After |
| ProviderBadRequest (400) | No | No | No | Refund | 400 with the provider's reason |
| ProviderConfigError (401/403/404: bad key, unknown model) | No | Yes | Yes | Refund | 500 |
| ProviderInvalidResponse | Once | Yes | Yes | Keep | 502 |
| Limiter has no room ("OverLimit") | n/a (not called) | Yes | Yes (recorded as a failure for that call) | — | 503 |
| Admission full ("OverCapacity") | n/a (not called) | Yes | No | — | 503 |
| CircuitOpen | n/a (not called) | Yes | n/a | — | 503, Retry-After = smallest cooldown |

When several providers fail for different reasons, the final status is chosen in this order: 504 → 502 → 500 → 503.

### Why each row

- **ProviderError:** often transient, so one retry can keep traffic on the primary; a second failure is enough evidence to move on.
- **Timeout:** the attempt already used half the deadline, and a hanging provider usually hangs again, so fail over at once; a hanging provider is unhealthy.
- **ProviderRateLimited:** our organisation's quota at that provider is used up; retrying there makes it worse, but the next provider has its own quota. The provider is healthy, so the breaker ignores it.
- **ProviderBadRequest:** the request itself is wrong and would fail everywhere; failing over wastes time and quota and hides the real error.
- **ProviderConfigError:** our key or model name is wrong for that provider; the next provider may be configured correctly, and the 500 tells us it is our bug.
- **CircuitOpen:** the provider is known to be broken; skipping it costs nothing.
- **Invalid response:** the provider answered but unusably; one corrective retry often fixes it, otherwise another model may do better.

### Retry budget

**One budget per provider.** Each first attempt adds 1 unit, each retry costs 10 (integer units, so 0.1 × 10 is exactly 1), capacity 100 units (10 retries), starting full. When it is empty, "retry once" becomes "fail over now". The first draft had one global budget; while building, it showed that one provider's outage drained it for all the others, so it became per provider. Measured: a full outage of 500 requests made 559 calls instead of 1,000.

### Breaker settings

Window 10 calls, at least 10 calls before judging, opens at ≥ 50% failures, cooldown 30 s, one probe in half-open. The breaker counts **every call, including retries**, so a request with one retry adds two results to the window. A provider that goes fully down receives about 10 failed attempts, then one probe every 30 s.

---

## 7a. Streaming (SSE)

- **Commit point:** the HTTP status is sent with the first body byte. The gateway reads the provider's first event *before* starting the response, so failover is possible until then.
- **After the first token:** no failover. A failure becomes an SSE `error` event, then the stream closes. The log line records the tokens sent so far.
- **Three timers:** the attempt budget and the 3 s deadline cover time to first token; an idle timeout (10 s) covers gaps between tokens. A stream can run longer than 3 s in total.
- **Charging:** input estimate + `ceil(characters sent ÷ 4)` when the provider gives no usage; both the tenant TPM and the provider limiter are settled in the stream's `finally`.
- **Clean-up:** the upstream generator is closed explicitly (`aclose`) when the client leaves, so the provider connection and the admission slot are released at once.

---

## 8. Capacity and cost

### Limits

- **Provider (Groq free tier):** 30 RPM, 8,000 TPM, 1,000 requests per day, for the whole organisation, shared by every tenant.
- **Tokens per call for planning:** 500 input + 300 `max_tokens` = 800.
- **Tenant quotas:** as in the table.

### Usable rate per tenant and provider

Formula: usable calls/min = min(RPM, TPM ÷ tokens per call).

| | RPM | TPM | Tokens per call | Usable calls/min | Binding limit |
|---|---|---|---|---|---|
| acme | 20 | 6,000 | 800 | 7.50 | TPM |
| zen | 10 | 4,000 | 800 | 5.00 | TPM |
| lab | 15 | 3,000 | 800 | 3.75 | TPM |
| **Provider** | 30 | 8,000 | 800 | 10.00 | TPM |

**Oversubscription:** tenants are allowed 16.25 calls/min against 10.00 the provider can serve: **1.625×**. Every limit here is token-bound, so token estimation matters more than request counting.

### How the design handles oversubscription

Tenants rarely peak together (statistical multiplexing), so 1.625× is acceptable for a first version. When they do peak together, each tenant is within its own quota, so stages 4 and 6 pass and the **provider limiter** in stage 7 becomes the bottleneck. Requests wait for provider tokens up to their remaining deadline; requests that can't get tokens in time fail over to the next provider, and if none has room they receive 503 with Retry-After. Priority decides who is refused first: `low` stops when half the provider's room is used, `normal` when 80% is used, `high` can use all of it. Per-provider admission (also stage 7) stops the queue from growing into timeouts. The planned fix is to add a second vendor's provider with its own quota as soon as a key is available; lowering tenant quotas is the fallback if that slips.

### Cost

Cost per request = (input tokens × input price + output tokens × output price) ÷ 1,000,000, using the **serving** provider's prices. Example prices below are illustrative, not real provider prices.

| Model | Price in / out ($ per million) | Cost of 500 in + 200 out |
|---|---|---|
| A (primary) | 0.30 / 0.60 | $0.00027 |
| C (expensive backup) | 3.00 / 15.00 | $0.0045 (16.7× A) |

For 1,000 requests a day: all on A = **$0.27**; with 10% failing over to C = 900 × 0.00027 + 100 × 0.0045 = **$0.693**, a **2.57×** increase while every request still returns 200. That is why every log line carries `served_by` and `cost_usd`, and why the failover share is alerted on.

---

## 9. Failure modes

| Failure | Detection | Behaviour | Client sees | Logged as |
|---|---|---|---|---|
| Provider hangs | Attempt timeout (1.5 s) | Fail over; counts in breaker | 200 from backup, or 504 if deadline used up | `errors: ["A:TimeoutError"]`; breaker state change |
| Provider down (5xx) | ProviderError from adapter | One retry, then fail over; counts in breaker | 200 from backup, or 503 | `retries: 1`, `errors: ["A:ProviderError", ...]` |
| Provider returns 429 | ProviderRateLimited | Fail over; breaker unchanged; provider limiter honours its Retry-After | 200 from backup, or 503 | `errors: ["A:ProviderRateLimited"]` |
| Provider rejects request (400) | ProviderBadRequest | Stop; no failover | 400 with reason | `status: 400`, `errors: ["A:ProviderBadRequest"]` |
| All breakers open | CircuitOpen from every route | Skip all; refund TPM | 503, Retry-After = smallest cooldown | `reason: "no_provider"` |
| Tenant over quota | Tenant RPM/TPM bucket empty | Reject immediately | 429 + Retry-After | `status: 429`, `limit: "rpm"` or `"tpm"` |
| Gateway overloaded | Admission count at limit | Reject immediately; refund TPM | 503 + Retry-After | `reason: "admission"` |
| Stream fails after first byte | Error while streaming | No failover possible; send SSE error event, close | 200, then error event | `stream_error`, `output_tokens` sent so far |
| Invalid provider response | Parse / validation failure | Corrective retry, then fail over | 200 from backup, or 502 | `errors: ["A:InvalidResponse"]` |
| Missing provider key / bad config | Adapter auth failure at startup or first call | Fail fast at startup where possible | 500 | `status: 500`, error type |

---

## 10. Observability

### Log line (one per request)

One canonical JSON line per request, written at the true end (for streams, after the last byte): `request_id`, `tenant`, `key_id`, `alias`, `stream`, `status`, `served_by`, `latency_ms`, `ttft_ms`, `input_tokens`, `output_tokens`, `usage_source` (provider or estimate), `cost_usd`, `finish`, `retries`, `errors` (`provider:ErrorType` per failed attempt), `attempts` (provider, outcome, ms for each). The request id comes from `X-Request-ID` only if it matches `^[A-Za-z0-9_-]{8,64}$` (stops log injection), else is generated; it is held in a ContextVar so breaker lines carry it too. Never log keys; prompts are not logged by default.

Per-provider latency is computed from **successful attempts only**, separately for complete calls and stream TTFT, so failures and cache hits do not distort it. Client latency (`latency_ms`) and provider latency (`attempts`) are kept apart.

### Metrics

1. p50 and p95 latency per provider, on 200s only.
2. Error rate by status code (429, 503, 504, 502).
3. Failover share: requests served by a non-primary provider ÷ all requests.
4. Cost per tenant per day (sum of `cost_usd`).
5. Gateway overhead p95: request ms − provider span ms.
6. Limit hits per tenant (429 count by `limit`).

### Alerts

| Alert | Threshold | What it usually means |
|---|---|---|
| Failover share high | > 20% for 10 min | Primary degraded or rate-limited; cost rising |
| Breaker open too long | Any breaker open > 5 min | Provider outage; consider removing it from routes |
| Overhead SLO broken | Overhead p95 > 20 ms for 15 min | Gateway itself is slow (CPU, blocking call in async code) |
| 504s appearing | > 1% of requests for 5 min | Admission limit too high or providers slower than budgeted |

---

## 11. Testing and load test

### Unit tests

Providers are replaced by `FakeProvider` (modes: ok, down, slow, bad_request, rate_limited). Buckets and breakers take an injected fake clock; retries take an injected fake sleep, so cooldowns and backoff are tested instantly. Each stage's decision is tested on its own: validation, auth/authorisation, buckets (including Retry-After rounding), cache key isolation between tenants, admission, the breaker state machine, and the error policy table row by row.

### Fault-injection cases

| Case | Setup | Expected status | Expected providers called |
|---|---|---|---|
| Primary down | A down, B ok | 200 (served_by B) | A, A, B |
| Primary hangs | A slow, B ok | 200 (served_by B), ≈ 1.5 s + B | A, B |
| Primary rate-limited | A 429, B ok | 200 (served_by B); A's breaker unchanged | A, B |
| Bad request | A returns 400 | 400 | A |
| Everything hangs | A slow, B slow | 504 at 3.0 s | A, B |
| Breaker opens | A down for 10+ requests | Later requests skip A instantly | A stops being called after its breaker opens |
| Cache isolation | acme and zen send identical prompts with cache on | Second tenant's request is a miss | Provider called for both |

### Load-test results

`scripts/load_test.py` sends requests on a clock (open loop, so a slow gateway cannot slow the sender down and hide its own latency) to a seeded `SimulatedProvider`: 5 slots, 1.0-1.5 s per call, so about 4 calls/s. Load: 6 requests/s for 30 s (1.5× capacity), attempt budget 2 s.

| Setup | 200 | 503 | 504 | Notes |
|---|---|---|---|---|
| No admission limit, breaker on | 13 | 150 | 17 | Overload timeouts opened the breaker: an overloaded provider looks broken |
| No admission limit, breaker off | 13 | 0 | 167 | 0.41 req/s useful; 121 calls finished after their caller gave up (congestion collapse) |
| Limit 9 | 21 | 50 | 109 | |
| Limit 8 | 90 | 55 | 35 | |
| Limit 7 | 118 | 57 | 5 | |
| Limit 6 | **120** | 60 | **0** | 3.86 req/s, close to capacity |

Target "0 × 504 at 1.5× capacity": **met with limit 6** (5 slots + 1 waiting). The right limit depends on the provider's slots and latency, so it is configuration (`MAX_IN_FLIGHT`), set from measurements.

Faults run: two providers, A fails 40% of calls (as 500) from t = 5 s, 20 requests/s for 20 s. **400/400 succeeded**; A's breaker opened; A got 134 calls, B 276.

---

## 12. Alternatives considered

### 12.1 Use an existing gateway (for example LiteLLM or Portkey)

Existing gateways already provide provider adapters, fallbacks and logging, and in a company setting they would be evaluated first. This gateway is built as a portfolio and learning project: the goal is to show I can design and build the reliability layer itself, and building it is also what tells me what to look for when evaluating those tools.

### 12.2 One breaker per provider vs per model

Per provider is simpler, but one model's outage would block every model at that provider. Chosen: **per provider-and-model route**, since models can fail independently.

### 12.3 Wait vs reject at the tenant limit

Waiting would hold connections and memory for one tenant's excess and slow everyone else. Chosen: **reject with 429** at tenant limits (server side), and **wait** only at provider limits (client side), bounded by the deadline.

### 12.4 Shared state in Redis vs in-process

Redis would let several gateway instances share buckets and breakers, but adds a dependency that can itself fail. Chosen: **in-process** for one instance (non-goal: multiple instances); revisit when scaling out.

---

## 13. Deployment

- **Image:** `python:3.13-slim`; dependencies installed in their own layer before the code is copied, so a code change rebuilds in under a second instead of reinstalling packages; runs as a non-root user (uid 10001); `HEALTHCHECK` on `GET /healthz` (no auth, no provider call). `.dockerignore` keeps `.env`, `keys.json`, `.git` and tests out of the build context.
- **One worker on purpose:** limits, breakers, cache and admission counts are in process memory. Two workers would each allow the full limit. Scaling out needs shared state (see 12.4).
- **Configuration from environment only** (12-factor): `DEMO_API_KEY` or `GATEWAY_KEYS_FILE` (hashes only), `GROQ_API_KEY`, `GROQ_RPM`, `GROQ_TPM`, `MAX_IN_FLIGHT`, prices. The gateway refuses to start with no key source. Without `GROQ_API_KEY` it uses fake providers, so the demo and CI need no secrets.
- **CI (GitHub Actions):** job 1 runs the test suite; job 2 (only if tests pass) builds the image, starts it, waits for `/healthz`, sends one chat request, and prints the container logs on failure.

- **MCP server (separate process):** `gateway_mcp/server.py` exposes two read-only tools (`tenant_usage`, `provider_health`) to AI assistants over stdio. It is a client of the gateway's HTTP API with a viewer key: no gateway internals, no chat permission, tenant fixed by the key. Not part of the gateway image.

---

## 14. Milestones (as built)

Built in this order, each step with its tests before the next:

1. Provider protocol, Groq adapter, fake provider, six typed errors
2. Tenant keys (hashed), roles, alias allow-list, tenant RPM + TPM buckets
3. Retry with jitter, retry budget per provider, Retry-After cooldowns
4. Per-provider breakers, failover, deadline and attempt budget, status mapping
5. SSE streaming pass-through
6. Canonical log line, cost per request, per-provider p95
7. Exact cache with single-flight; semantic cache (off by default)
8. Provider limiter (95%, AIMD), tenant priority, per-provider attempt timeouts
9. Simulated provider, admission limit, load test, fault injector
10. Entrypoint from environment, health check, Docker image, compose, CI, README
11. Read-only MCP server for tenant usage and provider health

---

## 15. Open questions

1. **Token estimate for the TPM reservation.** Current estimate: ASCII characters ÷ 4, every other character counted as 1 token, + 4 per message (safe for Tamil, which measured about 3.7× English tokens). It over-reserves for most non-English text; settling after the reply corrects the charge but not the temporary hold.
2. **Per-tenant quotas that adapt.** Planned next: each tenant gets a guaranteed share, and can borrow unused provider capacity, sent at the provider limiter as `low` priority so borrowed traffic is refused first when the provider gets tight.
3. **Groq limit scope.** Confirm whether Groq's free-tier limits apply per model or per organisation. If per model, the two Groq routes have separate quotas; if per organisation, they share one and are a weak backup for each other.
4. **Cache size and TTL.** 10 minutes and 10,000 entries are first guesses; tune from hit rate and memory once real traffic exists.
5. **Retry vs immediate failover on ProviderError.** With a healthy backup available, failing over at once may beat retrying the primary. Decide from fault-injection latency numbers.
