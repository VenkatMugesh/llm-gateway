import asyncio
import logging

import httpx
import pytest
from fastapi.testclient import TestClient

from gateway.app import create_app
from gateway.cache import CachedReply, ExactStore, SemanticIndex, exact_key
from gateway.config import TENANTS, Tenant
from gateway.providers.base import ProviderBadRequest, ProviderReply
from gateway.providers.fake import FakeProvider
from gateway.schemas import ChatRequest
from tests.test_auth_limits import KEYS, FakeClock, auth
from tests.test_streaming import read_sse

URL = "/v1/chat/completions"


def ask(text="hi there", cache="exact", max_tokens=100, alias="fast", system=None, stream=False):
    msgs = ([{"role": "system", "content": system}] if system else []) + [{"role": "user", "content": text}]
    return {"model": alias, "messages": msgs, "max_tokens": max_tokens, "cache": cache, "stream": stream}


def lines(caplog):
    return [r.fields for r in caplog.records if r.name == "gateway.request"]


@pytest.fixture
def make(caplog):
    caplog.set_level(logging.INFO, logger="gateway")
    def _make(a=None, clock=None, tenants=None, semantic=None, ttl=3600.0):
        a = a or FakeProvider("A")
        app = create_app(KEYS, clock=clock, routes={"fast": [a], "smart": [a]}, tenants=tenants,
                         semantic=semantic, cache_ttl_s=ttl)
        return TestClient(app), a
    return _make


# ---------- exact match ----------

def test_second_identical_request_is_a_hit_and_costs_nothing(make, caplog):
    client, a = make(clock=FakeClock())                   # frozen clock: TPM shows exact charges
    with client as c:
        r1 = c.post(URL, json=ask(), headers=auth("gw_test_lab_app")).json()
        tokens_after_miss = c.app.state.limiters["lab"].tpm.tokens
        r2 = c.post(URL, json=ask(), headers=auth("gw_test_lab_app")).json()
        assert c.app.state.limiters["lab"].tpm.tokens == tokens_after_miss   # hit reserved nothing
    assert a.calls == ["ok"]                                                  # provider called once
    assert (r1["cache"], r2["cache"], r2["served_by"]) == ("miss", "hit_exact", "cache")
    assert r2["content"] == r1["content"] and r2["usage"] == {"input_tokens": 0, "output_tokens": 0}
    miss, hit = lines(caplog)
    assert hit["cost_usd"] == 0.0 and hit["saved_usd"] == miss["cost_usd"] > 0
    assert hit["attempts"] == []                                              # no provider attempt


def test_tenant_id_is_in_the_key(make):
    client, a = make()
    with client as c:
        c.post(URL, json=ask(), headers=auth("gw_test_lab_app"))
        r = c.post(URL, json=ask(), headers=auth("gw_test_zen_app")).json()
    assert r["cache"] == "miss" and a.calls == ["ok", "ok"]                  # zen never sees lab's entry


@pytest.mark.parametrize("change", [{"max_tokens": 50}, {"alias": "smart"}, {"text": "hi there!"}])
def test_anything_that_changes_the_answer_changes_the_key(make, change):
    client, a = make()
    with client as c:
        c.post(URL, json=ask(), headers=auth("gw_test_acme_app"))
        r = c.post(URL, json=ask(**change), headers=auth("gw_test_acme_app")).json()
    assert r["cache"] == "miss" and len(a.calls) == 2


def test_cache_is_opt_in(make, caplog):
    client, a = make()
    with client as c:
        for _ in range(2):
            c.post(URL, json=ask(cache="off"), headers=auth("gw_test_lab_app"))
        stats = c.get("/v1/stats", headers=auth("gw_test_acme_view")).json()
    assert a.calls == ["ok", "ok"]
    assert [l["cache"] for l in lines(caplog)][:2] == ["off", "off"]


def test_hit_rate_and_saved_cost_in_stats(make):
    client, a = make()
    with client as c:
        for _ in range(4):                                # 1 miss, 3 hits
            c.post(URL, json=ask(), headers=auth("gw_test_acme_app"))
        c.post(URL, json=ask(cache="off"), headers=auth("gw_test_acme_app"))   # not in the rate
        s = c.get("/v1/stats", headers=auth("gw_test_acme_view")).json()
    assert (s["cache"]["hits"], s["cache"]["misses"], s["cache"]["hit_rate"]) == (3, 1, 0.75)
    assert s["cache"]["saved_usd"] == pytest.approx(3 * (2 * 0.30 + 3 * 0.60) / 1_000_000)


class LengthProvider(FakeProvider):
    async def complete(self, req):
        self.calls.append("ok")
        return ProviderReply("cut short", "length", 2, 100)


def test_truncated_answer_is_not_cached(make):
    client, a = make(a=LengthProvider("A"))
    with client as c:
        c.post(URL, json=ask(), headers=auth("gw_test_lab_app"))
        r = c.post(URL, json=ask(), headers=auth("gw_test_lab_app")).json()
    assert r["cache"] == "miss" and len(a.calls) == 2


def test_ttl_expiry(make):
    clock = FakeClock()
    client, a = make(clock=clock, ttl=60)
    with client as c:
        c.post(URL, json=ask(), headers=auth("gw_test_lab_app"))
        clock.t += 59
        assert c.post(URL, json=ask(), headers=auth("gw_test_lab_app")).json()["cache"] == "hit_exact"
        clock.t += 1                                      # stored at 1000, now 1060: 60 s old
        assert c.post(URL, json=ask(), headers=auth("gw_test_lab_app")).json()["cache"] == "miss"


def test_lru_eviction_is_per_tenant():
    clock = FakeClock()
    s = ExactStore(ttl_s=3600, max_per_tenant=2, clock=clock)
    e = CachedReply("x", "stop", 1, 1, "A", 0.0)
    s.put("zen", "z1", e)
    s.put("lab", "k1", e)
    s.put("lab", "k2", e)
    s.get("lab", "k1")                                    # k1 used: k2 is now least recent
    assert s.put("lab", "k3", e) == ["k2"]
    assert s.get("zen", "z1") is e                        # lab's churn never evicts zen


def test_key_is_stable_and_ignores_stream_flag():
    base = ChatRequest(**ask())
    assert exact_key("lab", base) == exact_key("lab", ChatRequest(**ask(stream=True)))
    assert exact_key("lab", base) != exact_key("zen", base)


# ---------- single-flight ----------

async def burst(app, n, body):
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
            rs = await asyncio.gather(*[c.post(URL, json=body, headers=auth("gw_test_acme_app"))
                                        for _ in range(n)])
    return rs


def test_identical_misses_make_one_provider_call():
    a = FakeProvider("A", mode="slow", delay=0.2)        # answers after 0.2 s
    app = create_app(KEYS, routes={"fast": [a]})
    rs = asyncio.run(burst(app, 5, ask()))
    kinds = sorted(r.json()["cache"] for r in rs)
    assert kinds == ["coalesced"] * 4 + ["miss"]
    assert a.calls == ["slow"]                            # 5 requests, 1 call


class FailFirst(FakeProvider):
    async def complete(self, req):
        first = not self.calls
        self.calls.append("bad" if first else "ok")
        await asyncio.sleep(0.2 if first else 0)
        if first:
            raise ProviderBadRequest(self.name, "fake 400")
        return ProviderReply("ok", "stop", 2, 3)


def test_followers_do_not_inherit_the_leaders_failure():
    a = FailFirst("A")
    app = create_app(KEYS, routes={"fast": [a]})
    rs = asyncio.run(burst(app, 5, ask()))
    assert sorted(r.status_code for r in rs) == [200, 200, 200, 200, 400]
    assert a.calls.count("bad") == 1 and a.calls.count("ok") == 4         # each follower called itself


# ---------- semantic ----------

class FakeEmbedder:
    def __init__(self, vectors: dict[str, list[float]]):
        self.vectors = vectors
        self.calls: list[str] = []
    async def embed(self, text: str) -> list[float]:
        self.calls.append(text)
        return self.vectors[text]


SEM_TENANTS = {**TENANTS, "acme": Tenant("acme", rpm=20, tpm=6_000, aliases=frozenset({"fast", "smart"}),
                                         semantic_cache=True)}
VECS = {"How do I reset my password?":   [1.0, 0.0, 0.0],
        "How can I reset my password?":  [0.99, 0.141, 0.0],         # cosine ~0.990
        "How do I delete my account?":   [0.0, 1.0, 0.0],            # cosine 0
        "Headline for 20% off umbrellas": [0.0, 0.0, 1.0],
        "Headline for 50% off umbrellas": [0.0, 0.0, 1.0]}            # same vector, different number


def sem(make, tenants=SEM_TENANTS):
    emb = FakeEmbedder(VECS)
    client, a = make(tenants=tenants, semantic=SemanticIndex(emb, threshold=0.95))
    return client, a, emb


def test_paraphrase_is_a_semantic_hit(make, caplog):
    client, a, _ = sem(make)
    with client as c:
        c.post(URL, json=ask("How do I reset my password?", cache="semantic"), headers=auth("gw_test_acme_app"))
        r = c.post(URL, json=ask("How can I reset my password?", cache="semantic"),
                   headers=auth("gw_test_acme_app")).json()
        far = c.post(URL, json=ask("How do I delete my account?", cache="semantic"),
                     headers=auth("gw_test_acme_app")).json()
    assert r["cache"] == "hit_semantic" and r["cache_meta"]["similarity"] == pytest.approx(0.990, abs=1e-3)
    assert far["cache"] == "miss" and len(a.calls) == 2
    assert lines(caplog)[1]["cache_similarity"] == pytest.approx(0.990, abs=1e-3)


def test_number_guard_blocks_same_vector_different_number(make):
    client, a, _ = sem(make)
    with client as c:
        c.post(URL, json=ask("Headline for 20% off umbrellas", cache="semantic"), headers=auth("gw_test_acme_app"))
        r = c.post(URL, json=ask("Headline for 50% off umbrellas", cache="semantic"),
                   headers=auth("gw_test_acme_app")).json()
    assert r["cache"] == "miss" and len(a.calls) == 2      # cosine 1.0, but 20 != 50


def test_semantic_needs_the_tenant_flag(make):
    client, a, emb = sem(make, tenants=TENANTS)            # acme without semantic_cache
    with client as c:
        c.post(URL, json=ask("How do I reset my password?", cache="semantic"), headers=auth("gw_test_acme_app"))
        r = c.post(URL, json=ask("How can I reset my password?", cache="semantic"),
                   headers=auth("gw_test_acme_app")).json()
    assert r["cache"] == "miss" and emb.calls == []        # never even embedded


def test_system_prompt_is_part_of_the_partition(make):
    client, a, _ = sem(make)
    with client as c:
        c.post(URL, json=ask("How do I reset my password?", cache="semantic", system="Answer in English"),
               headers=auth("gw_test_acme_app"))
        r = c.post(URL, json=ask("How can I reset my password?", cache="semantic", system="Answer in Tamil"),
                   headers=auth("gw_test_acme_app")).json()
    assert r["cache"] == "miss"


def test_multi_turn_is_never_semantic(make):
    client, a, emb = sem(make)
    body = ask("How do I reset my password?", cache="semantic")
    body["messages"] = [{"role": "user", "content": "hi"}, {"role": "assistant", "content": "hello"},
                        {"role": "user", "content": "How do I reset my password?"}]
    with client as c:
        c.post(URL, json=body, headers=auth("gw_test_acme_app"))
    assert emb.calls == []


# ---------- streaming ----------

def test_stream_fills_cache_and_hit_replays_as_one_delta(make):
    client, a = make(a=FakeProvider("A", words=3))
    with client as c:
        with c.stream("POST", URL, json=ask(stream=True), headers=auth("gw_test_lab_app")) as r:
            first = read_sse(r)
        with c.stream("POST", URL, json=ask(stream=True), headers=auth("gw_test_lab_app")) as r:
            second = read_sse(r)
        plain = c.post(URL, json=ask(), headers=auth("gw_test_lab_app")).json()   # stream not in key
    assert a.calls == ["ok"]
    assert second == [("message", {"delta": "w0 w1 w2 "}),
                      ("message", {"finish_reason": "stop", "served_by": "cache"}),
                      ("message", "[DONE]")]
    assert plain["cache"] == "hit_exact" and plain["content"] == "w0 w1 w2 "


def test_cut_stream_is_not_cached(make):
    client, a = make(a=FakeProvider("A", script=["cut"]))
    with client as c:
        with c.stream("POST", URL, json=ask(stream=True), headers=auth("gw_test_lab_app")) as r:
            read_sse(r)
        r = c.post(URL, json=ask(), headers=auth("gw_test_lab_app")).json()
    assert r["cache"] == "miss" and a.calls == ["cut", "ok"]


def test_semantic_partition_is_per_tenant(make):
    both = {**SEM_TENANTS, "lab": Tenant("lab", rpm=15, tpm=3_000, aliases=frozenset({"fast"}),
                                         semantic_cache=True)}
    client, a, _ = sem(make, tenants=both)
    with client as c:
        c.post(URL, json=ask("How do I reset my password?", cache="semantic"), headers=auth("gw_test_acme_app"))
        lab = c.post(URL, json=ask("How can I reset my password?", cache="semantic"),
                     headers=auth("gw_test_lab_app")).json()
        acme = c.post(URL, json=ask("How can I reset my password?", cache="semantic"),
                      headers=auth("gw_test_acme_app")).json()
    assert lab["cache"] == "miss"                          # lab never sees acme's answer
    assert acme["cache"] == "hit_semantic"                 # and lab's lookup did not delete acme's vector
