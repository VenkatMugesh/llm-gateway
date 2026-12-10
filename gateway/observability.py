import json
import logging
import math
import re
import time
import uuid
from collections import defaultdict, deque
from contextvars import ContextVar
from dataclasses import asdict, dataclass, field

from gateway.retry import AttemptLog

request_id_var: ContextVar[str] = ContextVar("request_id", default="-")
_SAFE_ID = re.compile(r"^[A-Za-z0-9_-]{8,64}$")
request_log = logging.getLogger("gateway.request")


# ---------- request id on every log record ----------

_base_factory = logging.getLogRecordFactory()


def _factory(*args, **kwargs):
    record = _base_factory(*args, **kwargs)
    record.request_id = request_id_var.get()      # every record, from every logger, gets it
    return record


if getattr(logging.getLogRecordFactory(), "__name__", "") != "_factory":
    logging.setLogRecordFactory(_factory)


class JsonFormatter(logging.Formatter):
    """One JSON object per line. Request log lines put their fields at the top level."""
    def format(self, record: logging.LogRecord) -> str:
        out = {"ts": round(record.created, 3), "level": record.levelname, "logger": record.name,
               "request_id": getattr(record, "request_id", "-"), "msg": record.getMessage()}
        out.update(getattr(record, "fields", {}))
        return json.dumps(out, default=str)


def setup_logging(level: int = logging.INFO) -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger("gateway")
    root.handlers = [handler]
    root.setLevel(level)
    root.propagate = False


def new_request_id(incoming: str | None) -> str:
    """Keep a caller's id if it is safe to log; otherwise make one."""
    if incoming and _SAFE_ID.match(incoming):
        return incoming
    return uuid.uuid4().hex


# ---------- the one log line per request ----------

@dataclass
class RequestRecord:
    request_id: str
    method: str = ""
    path: str = ""
    tenant: str | None = None
    key_id: str | None = None
    alias: str | None = None
    stream: bool = False
    status: int | None = None
    served_by: str | None = None
    latency_ms: float | None = None
    ttft_ms: float | None = None
    input_tokens: int = 0
    output_tokens: int = 0
    usage_source: str | None = None             # "reported" or "estimated"
    cost_usd: float = 0.0
    finish: str | None = None                   # stop, length, stream_error, client_left
    cache: str | None = None                    # off, miss, hit_exact, hit_semantic, coalesced
    cache_similarity: float | None = None       # best cosine seen (semantic lookups only)
    saved_usd: float = 0.0                      # cost of the original call, on a hit
    log: AttemptLog = field(default_factory=AttemptLog)

    def fields(self) -> dict:
        d = asdict(self)
        d.pop("log")
        d.update(retries=self.log.retries, errors=self.log.errors, attempts=self.log.attempts)
        return d


def cost_usd(price_in: float, price_out: float, input_tokens: int, output_tokens: int) -> float:
    """Prices are $ per million tokens."""
    return (input_tokens * price_in + output_tokens * price_out) / 1_000_000


# ---------- aggregates: per provider and per tenant ----------

def nearest_rank(sorted_values: list[float], p: float) -> float | None:
    if not sorted_values:
        return None
    rank = math.ceil(p / 100 * len(sorted_values))     # 1-based
    return sorted_values[max(rank, 1) - 1]


class Metrics:
    """Last `window` successful attempt latencies per (provider, kind); kind is
    'complete' (whole reply) or 'stream_ttft' (time to first event). Errors are counted, not
    mixed into latency: a timeout's 1,500 ms is the budget, not the provider's speed."""

    def __init__(self, window: int = 1000):
        self.latency: dict[tuple[str, str], deque[float]] = defaultdict(lambda: deque(maxlen=window))
        self.outcomes: dict[str, deque[bool]] = defaultdict(lambda: deque(maxlen=window))
        self.tenant_cost: dict[str, float] = defaultdict(float)
        self.tenant_requests: dict[str, int] = defaultdict(int)
        self.tenant_cache: dict[str, dict] = defaultdict(lambda: {"hits": 0, "misses": 0, "saved_usd": 0.0})

    def observe(self, rec: RequestRecord) -> None:
        kind = "stream_ttft" if rec.stream else "complete"
        for a in rec.log.attempts:
            ok = a["outcome"] == "ok"
            self.outcomes[a["provider"]].append(ok)
            if ok:
                self.latency[(a["provider"], kind)].append(a["ms"])
        if rec.tenant:
            self.tenant_requests[rec.tenant] += 1
            self.tenant_cost[rec.tenant] += rec.cost_usd
            c = self.tenant_cache[rec.tenant]
            if rec.cache in ("hit_exact", "hit_semantic", "coalesced"):
                c["hits"] += 1
                c["saved_usd"] += rec.saved_usd
            elif rec.cache == "miss":
                c["misses"] += 1

    def cache_stats(self, tenant: str) -> dict:
        c = self.tenant_cache[tenant]
        looked_up = c["hits"] + c["misses"]          # "off" requests are not in the hit rate
        return {"hits": c["hits"], "misses": c["misses"],
                "hit_rate": round(c["hits"] / looked_up, 3) if looked_up else None,
                "saved_usd": round(c["saved_usd"], 8)}

    def provider_stats(self) -> dict:
        out: dict[str, dict] = {}
        for (provider, kind), values in self.latency.items():
            v = sorted(values)
            out.setdefault(provider, {})[kind] = {
                "n": len(v), "p50_ms": nearest_rank(v, 50), "p95_ms": nearest_rank(v, 95)}
        for provider, oks in self.outcomes.items():
            out.setdefault(provider, {})["error_rate"] = round(1 - sum(oks) / len(oks), 3)
        return out


# ---------- ASGI middleware: id in, header out, one line at the very end ----------

class RequestContext:
    """Pure ASGI middleware (not BaseHTTPMiddleware) so it sees the true end of a streamed
    response, including a client disconnect, and the final status for every path."""

    def __init__(self, app, metrics: Metrics):
        self.app = app
        self.metrics = metrics

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        headers = dict(scope.get("headers") or [])
        rid = new_request_id(headers.get(b"x-request-id", b"").decode("latin-1") or None)
        token = request_id_var.set(rid)
        rec = RequestRecord(request_id=rid, method=scope["method"], path=scope["path"])
        started = time.perf_counter()
        scope.setdefault("state", {}).update(record=rec, started=started)

        async def send_with_id(message):
            if message["type"] == "http.response.start":
                rec.status = message["status"]
                message.setdefault("headers", []).append((b"x-request-id", rid.encode()))
            await send(message)

        try:
            await self.app(scope, receive, send_with_id)
        except BaseException:
            if rec.status is None:
                rec.status = 500                     # crashed before any response
            raise
        finally:
            rec.latency_ms = round((time.perf_counter() - started) * 1000, 1)
            self.metrics.observe(rec)
            request_log.info("request", extra={"fields": rec.fields()})
            request_id_var.reset(token)
