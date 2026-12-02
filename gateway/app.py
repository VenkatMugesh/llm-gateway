import time
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, Header, Request
from fastapi.responses import JSONResponse

from gateway.auth import Principal, authenticate, require, check_alias
from gateway.config import TENANTS, KeyRecord
from gateway.errors import GatewayError
from gateway.limits import TenantLimiter
from gateway.providers.fake import FakeProvider
from gateway.retry import AttemptLog, Cooldowns, Deadline, RetryBudget, call_with_retry
from gateway.schemas import ChatRequest


def create_app(keys: dict[str, KeyRecord], clock=None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        kw = {"clock": clock} if clock else {}
        app.state.keys = keys
        app.state.limiters = {t.id: TenantLimiter(t, **kw) for t in TENANTS.values()}
        app.state.provider = FakeProvider("fake-a")       # real routing arrives on Day 18
        app.state.retry_budgets = {"fake-a": RetryBudget()}  # one budget per provider
        app.state.cooldowns = Cooldowns(**kw)
        app.state.clock = clock or time.monotonic
        yield

    app = FastAPI(lifespan=lifespan)

    @app.exception_handler(GatewayError)
    async def gateway_error(request: Request, exc: GatewayError):
        return JSONResponse({"error": {"type": exc.type, "message": exc.message}},
                            status_code=exc.status, headers=exc.headers)

    def principal(request: Request, authorization: str | None = Header(default=None)) -> Principal:
        return authenticate(authorization, request.app.state.keys, TENANTS)

    @app.post("/v1/chat/completions")
    async def chat(req: ChatRequest, request: Request, p: Principal = Depends(principal)):
        require(p, "chat:invoke")
        check_alias(p, req.model)
        limiter = request.app.state.limiters[p.tenant.id]     # tenant from the key only
        limiter.check_rpm()
        # (Day 22: cache lookup goes here)
        reserved = limiter.reserve_tpm(req)
        provider = request.app.state.provider
        deadline = Deadline(3.0, request.app.state.clock)
        log = AttemptLog()                                    # Day 20 writes this to the request log
        reply = await call_with_retry(provider, req, deadline=deadline,
                                      budget=request.app.state.retry_budgets[provider.name],
                                      cooldowns=request.app.state.cooldowns, log=log)
        limiter.settle_tpm(reserved, reply.input_tokens + reply.output_tokens)
        return {"model": req.model, "content": reply.text,
                "usage": {"input_tokens": reply.input_tokens, "output_tokens": reply.output_tokens},
                "reserved_tokens": reserved}

    @app.get("/v1/stats")
    async def stats(request: Request, p: Principal = Depends(principal)):
        require(p, "stats:read")
        lim = request.app.state.limiters[p.tenant.id]
        return {"tenant": p.tenant.id,
                "rpm_tokens_left": round(lim.rpm.tokens, 2),
                "tpm_tokens_left": round(lim.tpm.tokens, 2)}

    return app
