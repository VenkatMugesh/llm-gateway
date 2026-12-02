# LLM Reliability Gateway: Design Doc

| | |
|---|---|
| **Author** | Venkat Mugesh S |
| **Date** | 2026-11-25 |
| **Status** | Draft (reference version) |
| **Build window** | Days 15-28 (27 Nov – 10 Dec 2026) |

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
2. No semantic cache (similar prompts); exact-repeat caching only.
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
6. Serve exact repeats from a per-tenant cache when the client opts in.
7. Write one structured log line per request and one per breaker state change.

### Non-functional requirements

| Requirement | Target | Source |
|---|---|---|
| Gateway overhead (time added on top of the provider) | p95 ≤ 20 ms | Day 10 logs: request ms − LLM span ms ≈ 2-4 ms |
| Request deadline (plain responses) | Every request ends within 3 s | Day 11 budget design |
| Availability through failover | Succeeds if any provider in the route is healthy within the deadline | Day 11 failover |
| Overload behaviour | 0 × 504 at 1.5× capacity; excess gets 429/503 | Day 10: 121 → 0 timeouts with tail-sized admission |
| Tenant isolation | A tenant above quota gets 429; others unaffected | Day 8 per-tenant buckets |
| Logging coverage | 100% of requests logged, including rejections at stage 1 | Day 10 middleware `finally` |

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
| 1 | Validate body (pydantic) | 422 | Costs nothing; malformed requests must not consume any quota |
| 2 | Authenticate key + authorise alias | 401 / 403 / 400 | Every later stage needs to know the tenant |
| 3 | Tenant RPM bucket (reject policy) | 429 | Protects the gateway itself; a cache hit is still gateway work, so it counts |
| 4 | Cache lookup (opt-in, per tenant) | — (hit returns 200) | Cheapest possible answer; skips everything that touches providers |
| 5 | Tenant TPM bucket (reserve input + `max_tokens`) | 429 | TPM shares provider tokens; cache hits use none, so it comes after the cache |
| 6 | Admission (in-flight limit 9) | 503 | Protects provider slots; cache hits don't use slots |
| 7 | Per provider: provider limiter (wait) → breaker → call; failover per error policy | 503 / 504 / 400 / 502 | The expensive part goes last |
| 8 | Respond, store in cache, write log line (`finally`) | — | Every request is logged, including those rejected at stage 1 |

**TPM refunds:** if stage 6 or 7 rejects a request before any provider is called (admission full, all breakers open), the stage 5 reservation is refunded. Once a provider has been called, the reservation stays charged.

### Cache rules

- **Key:** hash of (tenant id, alias, full message list, `max_tokens`).
- **Tenant id in the key** is mandatory: without it, one tenant could receive an answer generated from another tenant's private prompt.
- **Opt-in** (`cache: true`), because LLM output varies between calls; repeating one stored answer suits eval reruns and FAQ prompts, not creative requests.
- **Streams skip the cache** (non-goal: storing and replaying streams).
- **Initial settings:** in-memory, TTL 10 minutes, at most 10,000 entries (oldest evicted). See open questions.

### Deadline and attempt budget

- **Deadline:** 3 s for the whole request, across all attempts and providers.
- **Attempt timeout:** 1.5 s for one attempt at one provider, set from normal provider latency (p99 with margin), not the mean.
- **Budget for each attempt:** min(1.5 s, deadline − time already used). If the time left reaches 0, the request ends with 504.

Worked timeline, `fast` = [A, B]:

- **A hangs:** A times out at 1.5 s (no retry on timeout); B's budget is min(1.5, 1.5) = 1.5 s; B answers in 0.7 s; total 2.2 s, 200.
- **A down:** A fails at 0.1 s; one retry after ≤ 0.5 s jitter, fails again at about 0.5 s; B's budget is min(1.5, 2.5) = 1.5 s; B answers in 0.7 s; total about 1.2 s, 200.
- **Both hang:** A times out at 1.5 s, B times out at 3.0 s; deadline used up: 504.

---

## 6. Components

| Component | Responsibility | Built from |
|---|---|---|
| Schemas (`ChatRequest`, `ChatResponse`) | Validate input, define the response shape | Day 1 pydantic, Day 3 FastAPI validation |
| Auth (`TENANTS` config) | Key → tenant; alias permission | Day 12 config |
| Tenant buckets (RPM, TPM) | Per-tenant limits, reject with 429 + Retry-After | Day 8 token bucket (`try_acquire`) |
| Cache | Per-tenant exact-repeat answers with TTL | Day 12 design |
| Admission | In-flight limit; 503 when full | Day 10 `Admission` (limit sized from the tail) |
| Provider limiters (RPM, TPM per provider) | Keep the organisation under provider limits; wait within the deadline | Day 8 two-bucket pattern (wait policy) |
| Circuit breaker (per provider) | Stop calling broken providers; probe recovery | Day 11 `CircuitBreaker` |
| Retry with jitter + retry budget | One retry on ProviderError; each provider caps its own retries at 10% extra load | Day 7 retry, Day 11 retry budget |
| Failover router | Alias → ordered providers; apply the error policy within the deadline | Day 11 `complete_with_failover` |
| Provider adapters | Convert each provider's API to `ProviderReply`; raise only the four agreed errors | Day 4 provider shapes, Day 12 `Provider` protocol |
| Logging + request id | One JSON line per request; request id via ContextVar | Day 10 middleware, `JsonFormatter`, spans |
| Error handler | Map `GatewayError` subclasses to status, body and headers | Day 12 `errors.py` |

### Provider interface

```python
class Provider(Protocol):
    name: str
    price_in: float     # $ per million input tokens
    price_out: float    # $ per million output tokens
    async def complete(self, req: ChatRequest) -> ProviderReply: ...
```

Every adapter returns a `ProviderReply(text, finish_reason, input_tokens, output_tokens)` and raises **only** `ProviderError`, `ProviderBadRequest`, `ProviderRateLimited` or `TimeoutError`, translating its SDK's own exceptions. The error policy depends on this promise.

---

## 7. Error policy

| Provider outcome | Retry same provider? | Fail over? | Counts in breaker? | Client sees if all fail |
|---|---|---|---|---|
| ProviderError (5xx, connection) | Once, jitter ≤ 0.5 s | Yes | Yes | 503 + Retry-After |
| Timeout | No | Yes | Yes | 504 if deadline used up |
| ProviderRateLimited (429) | No | Yes | No | 503 + Retry-After |
| ProviderBadRequest (400) | No | No | No | 400 with the provider's reason |
| CircuitOpen | n/a (not called) | Yes | n/a | 503, Retry-After = smallest cooldown |
| Invalid response | Once (corrective retry with validation errors) | Yes | Yes | 502 |

### Why each row

- **ProviderError:** often transient, so one retry can keep traffic on the primary; a second failure is enough evidence to move on.
- **Timeout:** the attempt already used half the deadline, and a hanging provider usually hangs again, so fail over at once; a hanging provider is unhealthy.
- **ProviderRateLimited:** our organisation's quota at that provider is used up; retrying there makes it worse, but the next provider has its own quota. The provider is healthy, so the breaker ignores it.
- **ProviderBadRequest:** the request itself is wrong and would fail everywhere; failing over wastes time and quota and hides the real error.
- **CircuitOpen:** the provider is known to be broken; skipping it costs nothing.
- **Invalid response:** the provider answered but unusably; one corrective retry (Day 5) often fixes it, otherwise another model may do better.

### Retry budget

Each provider has its own retry budget. Retries on that provider are capped at 10% extra load: each first attempt adds 0.1 tokens to that provider's bucket, and each retry costs 1 token. When the bucket is empty, "retry once" becomes "fail over now". An outage on one provider spends only that provider's allowance, so a healthy provider can still retry. The cap still stops one provider's retries from doubling its own load during an outage.

### Breaker settings

Window 10 calls, at least 10 calls before judging, opens at ≥ 50% failures, cooldown 30 s, one probe in half-open. A provider that goes fully down receives about 10 failed attempts, then one probe every 30 s.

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

Tenants rarely peak together (statistical multiplexing), so 1.625× is acceptable for a first version. When they do peak together, each tenant is within its own quota, so stages 3 and 5 pass and the **provider limiter** in stage 7 becomes the bottleneck. Requests wait for provider tokens up to their remaining deadline; requests that can't get tokens in time fail over to the next provider, and if none has room they receive 503 with Retry-After. Admission (stage 6) stops the queue from growing into timeouts. The planned fix is to add a second vendor's provider with its own quota as soon as a key is available; lowering tenant quotas is the fallback if that slips.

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

`request_id` (from `X-Request-Id` or generated; carried by a ContextVar), `tenant`, `model` (alias), `served_by`, `status`, `input_tokens`, `output_tokens`, `cost_usd`, `ms`, `cached`, `retries`, `errors` (list of failed attempts as `provider:ErrorType`), `stream`, `finish_reason`. Written in `finally`, so rejected requests are logged too. Never log API keys; full prompts are not logged by default because they can contain users' personal data. A separate line is written on every breaker state change.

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

### Load-test targets

Day 10's `load.py` (open model, requests sent by the clock) against the gateway with fake providers:

- At 1.5× capacity: **0 × 504**, excess as 429/503.
- p95 of 200s under the 3 s deadline.
- Gateway overhead p95 ≤ 20 ms.
- Primary switched to down mid-test: at most about 10 requests touch it before its breaker opens; all later requests go straight to the backup.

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

## 13. Milestones

| Day | Deliverable |
|---|---|
| 15 | Provider protocol, Groq adapter, fake provider, typed error mapping |
| 16 | Tenant auth/authorisation; tenant RPM + TPM buckets with 429 + Retry-After |
| 17 | Retry with jitter, retry budget, honouring Retry-After |
| 18 | Per-route circuit breakers and failover with deadline and attempt budget |
| 19 | SSE streaming pass-through; failover only before first byte |
| 20 | Structured logs, cost per request, p95 per provider |
| 21 | Mock 3 (system design: this gateway) |
| 22 | Per-tenant exact-repeat cache with TTL |
| 23 | Fault-injection test suite (table in section 11) |
| 24 | Load test with numbers against the targets |
| 25 | Docker image and AWS deploy |
| 26 | README, this design doc in the repo, public repo |
| 27 | Resume bullet and LinkedIn post with measured numbers |
| 28 | Mock 4; gateway ships (10 Dec) |

---

## 14. Open questions

1. **Token estimate for the TPM reservation.** A characters ÷ 4 estimate is cheap but badly underestimates some languages: Day 4 measured Tamil at about 3.7× English tokens for the same content. Options: run the provider's tokenizer, or estimate per script with a measured multiplier.
2. **Refunding unused output tokens.** The TPM reservation uses `max_tokens`, but actual output is usually smaller. Refunding (reserved − actual) after the response gives tenants more throughput; the cost is slightly more complex bucket logic.
3. **Groq limit scope.** Confirm whether Groq's free-tier limits apply per model or per organisation. If per model, the two Groq routes have separate quotas; if per organisation, they share one and are a weak backup for each other.
4. **Cache size and TTL.** 10 minutes and 10,000 entries are first guesses; tune from hit rate and memory once real traffic exists.
5. **Retry vs immediate failover on ProviderError.** With a healthy backup available, failing over at once may beat retrying the primary. Decide from fault-injection latency numbers.