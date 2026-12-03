import logging
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from fastapi.testclient import TestClient

from gateway.app import create_app
from gateway.observability import nearest_rank
from gateway.providers.fake import FakeProvider
from tests.test_auth_limits import KEYS, auth, body

PRICE_A = (0.30, 0.60)   # cheap route, USD per 1M tokens (in, out)
PRICE_B = (0.90, 1.80)   # fallback route, 3x the price
N = 100


class Capture(logging.Handler):
    def __init__(self):
        super().__init__()
        self.lines = []

    def emit(self, record):
        if record.name == "gateway.request":
            self.lines.append(record.fields)


def cost(price, tin, tout):
    return (tin * price[0] + tout * price[1]) / 1_000_000


def run(fail_every):
    a = FakeProvider("A", price_in=PRICE_A[0], price_out=PRICE_A[1])
    b = FakeProvider("B", price_in=PRICE_B[0], price_out=PRICE_B[1])
    normal = a.mode
    cap = Capture()
    log = logging.getLogger("gateway")
    log.setLevel(logging.INFO)
    log.addHandler(cap)
    try:
        with TestClient(create_app(KEYS, routes={"fast": [a, b]})) as c:
            for i in range(N):
                a.mode = "down" if fail_every and i % fail_every == 0 else normal
                c.post("/v1/chat/completions", json=body(max_tokens=50),
                       headers=auth("gw_test_lab_app"))
    finally:
        log.removeHandler(cap)

    ok = [x for x in cap.lines if x["status"] == 200]
    total = sum(x["cost_usd"] for x in cap.lines)
    naive = sum(cost(PRICE_A, x["input_tokens"], x["output_tokens"]) for x in ok)
    served = Counter(x["served_by"] for x in ok)
    attempts = sum(len(x["attempts"]) for x in cap.lines)
    retries = sum(x["retries"] for x in cap.lines)
    p95 = nearest_rank([x["latency_ms"] for x in ok], 95)
    a_fail_pct = 100 // fail_every if fail_every else 0
    print(f"a_fail~{a_fail_pct}% requests={len(cap.lines)} ok={len(ok)} served={dict(served)} "
          f"attempts={attempts} retries={retries} "
          f"cost_per_1k_ok=${1000 * total / len(ok):.4f} naive_per_1k=${1000 * naive / len(ok):.4f} "
          f"ratio={total / naive:.2f} p95_ms={p95}")


if __name__ == "__main__":
    for fail_every in (0, 10, 5, 3):   # A fails on 0%, 10%, 20%, ~34% of requests
        run(fail_every)