"""Production entrypoint: `uvicorn gateway.main:app`.

Everything that differs between a laptop, CI and a server comes from environment variables,
so the same image runs everywhere. Nothing secret is baked into the image."""
import json
import os

from gateway.app import create_app, default_routes
from gateway.config import KeyRecord, hash_key
from gateway.provider_limits import ProviderLimits


def load_keys() -> dict[str, KeyRecord]:
    """GATEWAY_KEYS_FILE: a JSON list of {"hash", "key_id", "tenant", "role"} (hashes only, never raw keys).
    DEMO_API_KEY: one admin key for tenant "acme", for local demos. Neither set: refuse to start."""
    path = os.environ.get("GATEWAY_KEYS_FILE")
    if path:
        with open(path) as f:
            rows = json.load(f)
        return {r["hash"]: KeyRecord(r["key_id"], r["tenant"], r["role"], r.get("revoked", False))
                for r in rows}
    demo = os.environ.get("DEMO_API_KEY")
    if demo:
        return {hash_key(demo): KeyRecord("k_demo", "acme", "admin")}
    raise RuntimeError("no API keys configured: set GATEWAY_KEYS_FILE or DEMO_API_KEY")


def build_routes() -> dict:
    """With GROQ_API_KEY: two Groq models, each the other's fallback. Without it: fake providers,
    so the demo and CI work with no secrets at all."""
    api_key = os.environ.get("GROQ_API_KEY")
    if not api_key:
        return default_routes()
    from groq import AsyncGroq                    # imported only when used
    from gateway.providers.groq_adapter import GroqProvider
    client = AsyncGroq(api_key=api_key, max_retries=0, timeout=10.0)   # one client; no hidden retries
    price = lambda name: float(os.environ.get(name, "0"))              # $ per 1M tokens, from Groq's pricing page
    fast = GroqProvider("groq-fast", os.environ.get("GROQ_FAST_MODEL", "qwen/qwen3.8-27b"), client,
                        price("GROQ_FAST_PRICE_IN"), price("GROQ_FAST_PRICE_OUT"))
    smart = GroqProvider("groq-smart", os.environ.get("GROQ_SMART_MODEL", "openai/gpt-oss-120b"), client,
                         price("GROQ_SMART_PRICE_IN"), price("GROQ_SMART_PRICE_OUT"))
    return {"fast": [fast, smart], "smart": [smart, fast]}


def provider_settings(routes: dict) -> dict:
    """Provider limiter + admission limit for every real provider. Fakes get none (tests set their own).
    GROQ_RPM / GROQ_TPM: the limits Groq shows for OUR account on each model (free tier: check the console).
    MAX_IN_FLIGHT: calls allowed at one provider at once; above it the gateway sheds with 503."""
    if not os.environ.get("GROQ_API_KEY"):
        return {}
    names = {p.name for providers in routes.values() for p in providers}
    lim = ProviderLimits(rpm=int(os.environ.get("GROQ_RPM", "30")), tpm=int(os.environ.get("GROQ_TPM", "6000")))
    slots = int(os.environ.get("MAX_IN_FLIGHT", "8"))
    return {"provider_limits": {n: lim for n in names}, "max_in_flight": {n: slots for n in names}}


routes = build_routes()
app = create_app(load_keys(), routes=routes, **provider_settings(routes))
