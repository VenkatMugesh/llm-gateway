import json
import math
import asyncio
import time
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, Header, Request
from fastapi.responses import JSONResponse, StreamingResponse

from gateway.auth import Principal, authenticate, require, check_alias
from gateway.cache import CachedReply, Lookup, ResponseCache, SemanticIndex
from gateway.config import TENANTS, KeyRecord, Tenant
from gateway.errors import GatewayError
from gateway.limits import TenantLimiter, estimate_tokens
from gateway.observability import Metrics, RequestContext, RequestRecord, cost_usd
from gateway.providers.base import Delta, Done, ProviderFailure
from gateway.providers.fake import FakeProvider
from gateway.router import Router
from gateway.schemas import ChatRequest


def default_routes() -> dict:
    a, b = FakeProvider("fake-a"), FakeProvider("fake-b")
    return {"fast": [a, b], "smart": [b, a]}     # real Groq routes come with the deploy


def create_app(keys: dict[str, KeyRecord], clock=None, routes=None,
               stream_idle_s: float = 10.0, tenants: dict[str, Tenant] | None = None,
               semantic: SemanticIndex | None = None, cache_ttl_s: float = 3600.0,
               provider_limits: dict | None = None, attempt_timeouts: dict | None = None,
               max_in_flight: dict | None = None, deadline_s: float = 3.0) -> FastAPI:
    tenants = tenants or TENANTS

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        kw = {"clock": clock} if clock else {}
        app.state.keys = keys
        app.state.tenants = tenants
        app.state.limiters = {t.id: TenantLimiter(t, **kw) for t in tenants.values()}
        app.state.stream_idle_s = stream_idle_s
        app.state.router = Router(routes or default_routes(),
                                  clock=clock or time.monotonic, breaker_clock=clock or time.monotonic,
                                  limits=provider_limits, attempt_timeouts=attempt_timeouts,
                                  max_in_flight=max_in_flight, deadline_s=deadline_s)
        app.state.cache = ResponseCache(ttl_s=cache_ttl_s, clock=clock or time.monotonic,
                                        semantic=semantic)
        yield

    app = FastAPI(lifespan=lifespan)
    metrics = Metrics()
    app.state.metrics = metrics
    app.add_middleware(RequestContext, metrics=metrics)

    def record(request: Request) -> RequestRecord:
        return request.scope["state"]["record"]

    @app.exception_handler(GatewayError)
    async def gateway_error(request: Request, exc: GatewayError):
        return JSONResponse({"error": {"type": exc.type, "message": exc.message}},
                            status_code=exc.status, headers=exc.headers)

    def principal(request: Request, authorization: str | None = Header(default=None)) -> Principal:
        p = authenticate(authorization, request.app.state.keys, request.app.state.tenants)
        rec = record(request)
        rec.tenant, rec.key_id = p.tenant.id, p.key_id     # the key id, never the key
        return p

    @app.get("/healthz")
    async def healthz():
        """Liveness for Docker and load balancers: no auth, no provider calls, no tenant data.
        It says "this process is up", not "providers are healthy" (that's /v1/providers)."""
        return {"status": "ok"}

    @app.post("/v1/chat/completions")
    async def chat(req: ChatRequest, request: Request, p: Principal = Depends(principal)):
        rec = record(request)
        rec.alias, rec.stream = req.model, req.stream
        require(p, "chat:invoke")
        check_alias(p, req.model)
        limiter = request.app.state.limiters[p.tenant.id]     # tenant from the key only
        limiter.check_rpm()                                   # hits count too: lookups aren't free

        cache: ResponseCache = request.app.state.cache
        lk: Lookup | None = None
        rec.cache = "off"
        if req.cache != "off":
            lk = await cache.lookup(p.tenant.id, req, allow_semantic=p.tenant.semantic_cache)
            rec.cache, rec.cache_similarity = lk.kind, lk.similarity
            if lk.entry is None and not req.stream:
                leader = cache.follower_of(lk.key)            # same request already on its way?
                if leader is not None:
                    try:                                      # never wait longer than one deadline
                        async with asyncio.timeout(request.app.state.router.deadline_s):
                            entry = await asyncio.shield(leader)   # our cancel must not cancel theirs
                    except TimeoutError:
                        entry = None
                    if entry is not None:
                        lk = Lookup("coalesced", lk.key, entry)
                        rec.cache = "coalesced"
            if lk.entry is not None:
                return serve_hit(req, rec, lk)

        reserved = limiter.reserve_tpm(req)                   # only misses pay for tokens
        log = rec.log                                         # retries, errors, attempts go in the log line
        if req.stream:
            return await stream_chat(req, request, limiter, reserved, log, rec, p.tenant, lk)

        fut = cache.lead(lk.key) if lk is not None else None  # identical misses wait for us
        saved_entry = None
        try:
            try:
                reply, served_by = await request.app.state.router.complete(req, log, p.tenant.priority)
            except BaseException:                             # any failure, incl. client disconnect
                limiter.refund_tpm(reserved)                  # tenants don't pay for our failures
                raise
            limiter.settle_tpm(reserved, reply.input_tokens + reply.output_tokens)
            price(rec, request, served_by, reply.input_tokens, reply.output_tokens, "reported")
            rec.finish = reply.finish_reason
            if lk is not None:
                entry = CachedReply(reply.text, reply.finish_reason, reply.input_tokens,
                                    reply.output_tokens, served_by, rec.cost_usd)
                if cache.save(p.tenant.id, lk.key, entry):
                    saved_entry = entry
        finally:
            if lk is not None:
                cache.forget_pending(lk.key)
                cache.finish(lk.key, fut, saved_entry)        # None: followers call for themselves
        return {"model": req.model, "served_by": served_by, "content": reply.text,
                "usage": {"input_tokens": reply.input_tokens, "output_tokens": reply.output_tokens},
                "reserved_tokens": reserved, "cache": rec.cache}

    def serve_hit(req: ChatRequest, rec: RequestRecord, lk: Lookup):
        e = lk.entry
        rec.served_by, rec.usage_source, rec.finish = "cache", "cache", e.finish_reason
        rec.saved_usd = e.cost_usd                            # tokens and cost stay 0: nothing was called
        meta = {"kind": lk.kind, "similarity": lk.similarity, "original_provider": e.served_by}
        if not req.stream:
            return {"model": req.model, "served_by": "cache", "content": e.text,
                    "usage": {"input_tokens": 0, "output_tokens": 0},
                    "reserved_tokens": 0, "cache": lk.kind, "cache_meta": meta}

        async def sse():                                      # whole answer as one delta
            yield f"data: {json.dumps({'delta': e.text})}\n\n"
            yield f"data: {json.dumps({'finish_reason': e.finish_reason, 'served_by': 'cache'})}\n\n"
            yield "data: [DONE]\n\n"
        return StreamingResponse(sse(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

    def price(rec, request, served_by, input_tokens, output_tokens, source):
        p = request.app.state.router.providers[served_by]
        rec.served_by, rec.usage_source = served_by, source
        rec.input_tokens, rec.output_tokens = input_tokens, output_tokens
        rec.cost_usd = round(cost_usd(p.price_in, p.price_out, input_tokens, output_tokens), 8)

    async def stream_chat(req, request, limiter, reserved, log, rec, tenant, lk):
        router = request.app.state.router
        cache: ResponseCache = request.app.state.cache
        try:
            first, agen, served_by = await router.open_stream(req, log, tenant.priority)  # failover only here
        except BaseException:
            limiter.refund_tpm(reserved)          # nothing streamed: status is still ours to choose
            if lk is not None:
                cache.forget_pending(lk.key)
            raise
        breaker = router.breakers[served_by]
        idle_s = request.app.state.stream_idle_s

        async def sse():
            streamed_chars, done, failed = 0, None, False
            pieces: list[str] = []                                # kept only to fill the cache
            event = first
            try:
                while True:
                    if isinstance(event, Delta):
                        if rec.ttft_ms is None:                   # first byte the client gets
                            rec.ttft_ms = round((time.perf_counter() - rec_started(request)) * 1000, 1)
                        streamed_chars += len(event.text)
                        if lk is not None:
                            pieces.append(event.text)
                        yield f"data: {json.dumps({'delta': event.text})}\n\n"
                    else:                                         # Done
                        done = event
                        yield f"data: {json.dumps({'finish_reason': done.finish_reason, 'served_by': served_by})}\n\n"
                        yield "data: [DONE]\n\n"
                        return
                    try:
                        async with asyncio.timeout(idle_s):       # gap between two events
                            event = await anext(agen)
                    except StopAsyncIteration:
                        return
            except (ProviderFailure, TimeoutError) as e:          # 200 already sent: report in-band
                breaker.record_failure()                          # a cut stream is a provider failure
                failed = True
                kind = "stream_stalled" if isinstance(e, TimeoutError) else "provider_error"
                yield f"event: error\ndata: {json.dumps({'type': kind, 'message': 'stream ended early'})}\n\n"
            finally:
                await agen.aclose()                               # also runs when the client disconnects
                router.release(served_by)                         # the provider slot held since open_stream
                if done is not None and done.input_tokens is not None:
                    tin, tout, source = done.input_tokens, done.output_tokens, "reported"
                else:                                             # cut, stalled or no usage reported
                    tin, tout, source = estimate_tokens(req), math.ceil(streamed_chars / 4), "estimated"
                limiter.settle_tpm(reserved, tin + tout)          # pay for what was produced
                router.settle_stream(served_by, req, tin + tout)  # and the provider's bucket too
                price(rec, request, served_by, tin, tout, source)
                rec.finish = (done.finish_reason if done else "stream_error" if failed else "client_left")
                if lk is not None:
                    if done is not None:                          # only a stream that reached Done
                        cache.save(tenant.id, lk.key, CachedReply(
                            "".join(pieces), done.finish_reason, tin, tout, served_by, rec.cost_usd))
                    cache.forget_pending(lk.key)

        return StreamingResponse(sse(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

    def rec_started(request: Request) -> float:
        return request.scope["state"]["started"]

    @app.get("/v1/stats")
    async def stats(request: Request, p: Principal = Depends(principal)):
        require(p, "stats:read")
        lim = request.app.state.limiters[p.tenant.id]
        m = request.app.state.metrics
        return {"tenant": p.tenant.id,
                "rpm_tokens_left": round(lim.rpm.tokens, 2),
                "tpm_tokens_left": round(lim.tpm.tokens, 2),
                "requests": m.tenant_requests[p.tenant.id],
                "cost_usd": round(m.tenant_cost[p.tenant.id], 8),
                "cache": m.cache_stats(p.tenant.id)}

    @app.get("/v1/providers")
    async def providers(request: Request, p: Principal = Depends(principal)):
        require(p, "stats:read")      # provider health is shared; tenant numbers never appear here
        out = request.app.state.metrics.provider_stats()
        for name, br in request.app.state.router.breakers.items():
            out.setdefault(name, {})["breaker"] = br.state
        for name, lim in request.app.state.router.limiters.items():
            out.setdefault(name, {})["limiter"] = {
                "requests_left": round(lim.requests.tokens, 1), "tokens_left": round(lim.tokens.tokens),
                "rate_factor": round(lim.factor, 2)}
        return out

    return app
