"""Open-loop load test of the gateway, in process (no network), against simulated providers.

Open loop: request i is sent at time i / rate, whatever happened to earlier requests.
A closed loop (N workers, each waiting for its reply) slows down exactly when the gateway
slows down, so it hides overload (coordinated omission).

Run:  python -m scripts.load_test               (all scenarios, about 3 minutes)
      python -m scripts.load_test overload       (one scenario)
"""
import asyncio
import math
import sys
import time

import httpx

from gateway.app import create_app
from gateway.config import KeyRecord, Tenant, hash_key
from gateway.providers.fake import FakeProvider, SimulatedProvider
from gateway.providers.faults import FaultInjector, Faults

KEY = "gw_load_test_key"
KEYS = {hash_key(KEY): KeyRecord("k_load", "load", "admin")}
# Tenant limits far above the test rate: this test is about providers, not tenant quotas.
TENANTS = {"load": Tenant("load", rpm=1_000_000, tpm=1_000_000_000, aliases=frozenset({"fast"}))}
BODY = {"model": "fast", "messages": [{"role": "user", "content": "Top 3 headlines for a Diwali sale"}],
        "max_tokens": 100}


def nearest_rank(values: list[float], p: float) -> float | None:
    if not values:
        return None
    v = sorted(values)
    return v[max(0, math.ceil(p / 100 * len(v)) - 1)]


async def run_load(app, rate: float, duration_s: float, on_tick=None, setup=None) -> dict:
    results: list[tuple[int, float]] = []            # (status, latency seconds)

    async def one(client: httpx.AsyncClient) -> None:
        t0 = time.perf_counter()
        r = await client.post("/v1/chat/completions", json=BODY,
                              headers={"Authorization": f"Bearer {KEY}"})
        results.append((r.status_code, time.perf_counter() - t0))

    async with app.router.lifespan_context(app):     # ASGITransport does not run the lifespan
        if setup:
            setup(app)
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://gw", timeout=60) as client:
            n = int(rate * duration_s)
            start = time.perf_counter()
            tasks = []
            for i in range(n):
                delay = start + i / rate - time.perf_counter()
                if delay > 0:
                    await asyncio.sleep(delay)
                if on_tick:
                    on_tick(i / rate)                 # lets a scenario change faults mid-run
                tasks.append(asyncio.create_task(one(client)))
            await asyncio.gather(*tasks)
            elapsed = time.perf_counter() - start
            await asyncio.sleep(2.0)                  # let abandoned provider work finish
            router = app.state.router

    ok = [lat for s, lat in results if s == 200]
    counts = {s: sum(1 for x, _ in results if x == s) for s in sorted({s for s, _ in results})}
    return {"sent": len(results), "status": counts, "ok_per_s": round(len(ok) / elapsed, 2),
            "p50_ok_ms": round(1000 * nearest_rank(ok, 50)) if ok else None,
            "p95_ok_ms": round(1000 * nearest_rank(ok, 95)) if ok else None,
            "p95_all_ms": round(1000 * nearest_rank([lat for _, lat in results], 95)),
            "elapsed_s": round(elapsed, 1), "router": router}


def overload(limit: int | None, breaker: bool = True) -> dict:
    """One provider: 5 slots, service 1.0-1.5 s (mean 1.25) -> capacity 5 / 1.25 = 4 per second.
    Attempt budget 2.0 s (above the provider's normal p99 of ~1.5 s), deadline 3 s.
    Arrival 6 per second for 30 s = 180 requests: 1.5x capacity."""
    p = SimulatedProvider("sim", slots=5, service_s=(1.0, 1.5), seed=7)
    app = create_app(KEYS, routes={"fast": [p]}, tenants=TENANTS,
                     attempt_timeouts={"sim": 2.0}, max_in_flight={"sim": limit} if limit else None)
    def no_breaker(app) -> None:                     # isolate queueing from the breaker's effect
        app.state.router.breakers["sim"].threshold = 2.0   # a failure share above 100% never happens

    out = asyncio.run(run_load(app, rate=6, duration_s=30, setup=None if breaker else no_breaker))
    out["provider"] = {"started": p.started, "wasted": p.wasted, "max_queue": p.max_queue}
    out.pop("router")
    return out


def faults() -> dict:
    """Two providers. A starts healthy; from t = 5 s it fails 40% of calls like a 500.
    B is healthy. 20 requests per second for 20 s = 400 requests."""
    a = FaultInjector(FakeProvider("A", mode="slow", delay=0.05), seed=3)
    b = FakeProvider("B", mode="slow", delay=0.05)
    app = create_app(KEYS, routes={"fast": [a, b]}, tenants=TENANTS)

    def tick(t: float) -> None:
        a.faults.error_rate = 0.4 if t >= 5 else 0.0

    out = asyncio.run(run_load(app, rate=20, duration_s=20, on_tick=tick))
    router = out.pop("router")
    out["calls"] = {"A": len(a.inner.calls) + a.injected["error"], "B": len(b.calls),
                    "A_injected_500s": a.injected["error"],
                    "A_breaker": router.breakers["A"].transitions}
    return out


if __name__ == "__main__":
    which = sys.argv[1] if len(sys.argv) > 1 else "all"
    if which in ("all", "overload"):
        print("overload, breaker on, no limit:", overload(None), flush=True)
        for limit in (None, 9, 8, 7, 6):
            print(f"overload, breaker off, admission limit {limit}:", overload(limit, breaker=False),
                  flush=True)
    if which in ("all", "faults"):
        print("faults:", faults(), flush=True)
