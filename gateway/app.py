import json
import math
import asyncio
import time
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, Header, Request
from fastapi.responses import JSONResponse, StreamingResponse

from gateway.auth import Principal, authenticate, require, check_alias
from gateway.config import TENANTS, KeyRecord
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
               stream_idle_s: float = 10.0) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        kw = {"clock": clock} if clock else {}
        app.state.keys = keys
        app.state.limiters = {t.id: TenantLimiter(t, **kw) for t in TENANTS.values()}
        app.state.stream_idle_s = stream_idle_s
        app.state.router = Router(routes or default_routes(),
                                  clock=clock or time.monotonic, breaker_clock=clock or time.monotonic)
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
        p = authenticate(authorization, request.app.state.keys, TENANTS)
        rec = record(request)
        rec.tenant, rec.key_id = p.tenant.id, p.key_id     # the key id, never the key
        return p

    @app.post("/v1/chat/completions")
    async def chat(req: ChatRequest, request: Request, p: Principal = Depends(principal)):
        rec = record(request)
        rec.alias, rec.stream = req.model, req.stream
        require(p, "chat:invoke")
        check_alias(p, req.model)
        limiter = request.app.state.limiters[p.tenant.id]     # tenant from the key only
        limiter.check_rpm()
        # (Day 22: cache lookup goes here)
        reserved = limiter.reserve_tpm(req)
        log = rec.log                                         # retries, errors, attempts go in the log line
        if req.stream:
            return await stream_chat(req, request, limiter, reserved, log, rec)
        try:
            reply, served_by = await request.app.state.router.complete(req, log)
        except BaseException:                                 # any failure, incl. client disconnect
            limiter.refund_tpm(reserved)                      # tenants don't pay for our failures
            raise
        limiter.settle_tpm(reserved, reply.input_tokens + reply.output_tokens)
        price(rec, request, served_by, reply.input_tokens, reply.output_tokens, "reported")
        rec.finish = reply.finish_reason
        return {"model": req.model, "served_by": served_by, "content": reply.text,
                "usage": {"input_tokens": reply.input_tokens, "output_tokens": reply.output_tokens},
                "reserved_tokens": reserved}

    def price(rec, request, served_by, input_tokens, output_tokens, source):
        p = request.app.state.router.providers[served_by]
        rec.served_by, rec.usage_source = served_by, source
        rec.input_tokens, rec.output_tokens = input_tokens, output_tokens
        rec.cost_usd = round(cost_usd(p.price_in, p.price_out, input_tokens, output_tokens), 8)

    async def stream_chat(req, request, limiter, reserved, log, rec):
        router = request.app.state.router
        try:
            first, agen, served_by = await router.open_stream(req, log)   # failover happens only here
        except BaseException:
            limiter.refund_tpm(reserved)          # nothing streamed: status is still ours to choose
            raise
        breaker = router.breakers[served_by]
        idle_s = request.app.state.stream_idle_s

        async def sse():
            streamed_chars, done, failed = 0, None, False
            event = first
            try:
                while True:
                    if isinstance(event, Delta):
                        if rec.ttft_ms is None:                   # first byte the client gets
                            rec.ttft_ms = round((time.perf_counter() - rec_started(request)) * 1000, 1)
                        streamed_chars += len(event.text)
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
                if done is not None and done.input_tokens is not None:
                    tin, tout, source = done.input_tokens, done.output_tokens, "reported"
                else:                                             # cut, stalled or no usage reported
                    tin, tout, source = estimate_tokens(req), math.ceil(streamed_chars / 4), "estimated"
                limiter.settle_tpm(reserved, tin + tout)          # pay for what was produced
                price(rec, request, served_by, tin, tout, source)
                rec.finish = (done.finish_reason if done else "stream_error" if failed else "client_left")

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
                "cost_usd": round(m.tenant_cost[p.tenant.id], 8)}

    @app.get("/v1/providers")
    async def providers(request: Request, p: Principal = Depends(principal)):
        require(p, "stats:read")      # provider health is shared; tenant numbers never appear here
        return request.app.state.metrics.provider_stats()

    return app
