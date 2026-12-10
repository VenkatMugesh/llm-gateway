"""Response cache: exact-match first, optional semantic match, single-flight for misses.

Every key and every partition starts with the tenant id: one tenant can never read, evict,
or time another tenant's entries."""
import asyncio
import hashlib
import json
import math
import re
import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import Callable, Protocol

from gateway.schemas import ChatRequest

CACHE_VERSION = 1          # bump to invalidate every entry (new prompt template, new model, ...)


@dataclass(frozen=True, slots=True)
class CachedReply:
    text: str
    finish_reason: str
    input_tokens: int
    output_tokens: int
    served_by: str          # which provider produced it originally
    cost_usd: float         # what that call cost: counted as "saved" on every hit


@dataclass(frozen=True, slots=True)
class Lookup:
    kind: str               # "hit_exact", "hit_semantic", "miss"
    key: str                # exact key: where a miss will be stored
    entry: CachedReply | None = None
    similarity: float | None = None


def _digest(payload: dict) -> str:
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(raw.encode()).hexdigest()


def exact_key(tenant_id: str, req: ChatRequest) -> str:
    """Everything that can change the answer goes in. `stream` does not: same answer either way."""
    return _digest({"v": CACHE_VERSION, "tenant": tenant_id, "alias": req.model,
                    "max_tokens": req.max_tokens,
                    "messages": [[m.role, m.content] for m in req.messages]})


# ---------- exact store: per-tenant LRU with TTL ----------

class ExactStore:
    def __init__(self, ttl_s: float, max_per_tenant: int, clock: Callable[[], float]):
        self.ttl_s = ttl_s
        self.max_per_tenant = max_per_tenant
        self.clock = clock
        self.data: dict[str, OrderedDict[str, tuple[float, CachedReply]]] = {}

    def get(self, tenant_id: str, key: str) -> CachedReply | None:
        bucket = self.data.get(tenant_id)
        if bucket is None or key not in bucket:
            return None
        stored_at, entry = bucket[key]
        if self.clock() - stored_at >= self.ttl_s:
            del bucket[key]                       # expired: lazy delete on read
            return None
        bucket.move_to_end(key)                   # most recently used goes to the end
        return entry

    def put(self, tenant_id: str, key: str, entry: CachedReply) -> list[str]:
        """Returns the keys evicted to make room (the semantic index drops them too)."""
        bucket = self.data.setdefault(tenant_id, OrderedDict())
        bucket[key] = (self.clock(), entry)
        bucket.move_to_end(key)
        evicted = []
        while len(bucket) > self.max_per_tenant:
            old_key, _ = bucket.popitem(last=False)   # least recently used is at the front
            evicted.append(old_key)
        return evicted


# ---------- semantic index: nearest neighbour inside one partition ----------

class Embedder(Protocol):
    async def embed(self, text: str) -> list[float]: ...


def cosine(a: list[float], b: list[float]) -> float:
    dot = sum(x * y for x, y in zip(a, b))
    na, nb = math.sqrt(sum(x * x for x in a)), math.sqrt(sum(y * y for y in b))
    return 0.0 if na == 0 or nb == 0 else dot / (na * nb)


_NUMBER = re.compile(r"\d+(?:\.\d+)?")


def numbers_of(text: str) -> list[str]:
    return sorted(_NUMBER.findall(text))


def semantic_parts(tenant_id: str, req: ChatRequest) -> tuple[str, str] | None:
    """(partition, text to embed), or None if the request is not eligible.
    Eligible = exactly one user message, no assistant turns (single-turn). Everything except
    the user's words must match exactly, so it goes in the partition, not the embedding."""
    users = [m for m in req.messages if m.role == "user"]
    if len(users) != 1 or any(m.role == "assistant" for m in req.messages):
        return None
    system = [m.content for m in req.messages if m.role == "system"]
    partition = _digest({"v": CACHE_VERSION, "tenant": tenant_id, "alias": req.model,
                         "max_tokens": req.max_tokens, "system": system})
    return partition, users[0].content


class SemanticIndex:
    """Linear scan over one partition. Fine for ~1,000 entries per partition; pgvector
    (an index inside Postgres) replaces this when entries are shared across instances."""

    def __init__(self, embedder: Embedder, threshold: float, max_per_partition: int = 1000):
        self.embedder = embedder
        self.threshold = threshold
        self.max_per_partition = max_per_partition
        self.rows: dict[str, list[tuple[list[float], list[str], str]]] = {}   # vec, numbers, key

    async def search(self, partition: str, text: str) -> tuple[str | None, float | None, list[float]]:
        vec = await self.embedder.embed(text)
        nums = numbers_of(text)
        best_key, best_sim = None, None
        for v, row_nums, key in self.rows.get(partition, []):
            if row_nums != nums:              # guard: "20% off" must never reuse "50% off"
                continue
            s = cosine(vec, v)
            if best_sim is None or s > best_sim:
                best_key, best_sim = key, s
        if best_sim is not None and best_sim >= self.threshold:
            return best_key, best_sim, vec
        return None, best_sim, vec

    def add(self, partition: str, vec: list[float], text: str, key: str) -> None:
        rows = self.rows.setdefault(partition, [])
        rows.append((vec, numbers_of(text), key))
        if len(rows) > self.max_per_partition:
            rows.pop(0)

    def drop(self, partition: str, key: str) -> None:
        self.rows[partition] = [r for r in self.rows.get(partition, []) if r[2] != key]


# ---------- the cache the app talks to ----------

class ResponseCache:
    def __init__(self, ttl_s: float = 3600.0, max_per_tenant: int = 1000,
                 clock: Callable[[], float] = time.monotonic,
                 semantic: SemanticIndex | None = None):
        self.store = ExactStore(ttl_s, max_per_tenant, clock)
        self.semantic = semantic
        self.inflight: dict[str, asyncio.Future] = {}     # exact key -> the leader's result
        self._pending_vec: dict[str, tuple[str, list[float], str]] = {}  # key -> partition, vec, text
        self._partition_of: dict[str, str] = {}           # key -> semantic partition (for eviction)

    async def lookup(self, tenant_id: str, req: ChatRequest, allow_semantic: bool) -> Lookup:
        key = exact_key(tenant_id, req)
        entry = self.store.get(tenant_id, key)
        if entry is not None:
            return Lookup("hit_exact", key, entry, 1.0)
        if not (allow_semantic and req.cache == "semantic" and self.semantic):
            return Lookup("miss", key)
        parts = semantic_parts(tenant_id, req)
        if parts is None:
            return Lookup("miss", key)
        partition, text = parts
        near_key, sim, vec = await self.semantic.search(partition, text)
        if near_key is not None:
            near = self.store.get(tenant_id, near_key)
            if near is not None:
                return Lookup("hit_semantic", key, near, sim)
            self.semantic.drop(partition, near_key)       # entry expired or evicted: stale vector
        self._pending_vec[key] = (partition, vec, text)   # reuse this embedding when we store
        return Lookup("miss", key, similarity=sim)

    def save(self, tenant_id: str, key: str, entry: CachedReply) -> bool:
        """Store only complete, non-empty answers. Returns True if stored."""
        pending = self._pending_vec.pop(key, None)
        if entry.finish_reason != "stop" or not entry.text:
            return False                                  # cut by max_tokens, or empty: don't reuse
        for old in self.store.put(tenant_id, key, entry):
            part = self._partition_of.pop(old, None)
            if part and self.semantic:
                self.semantic.drop(part, old)
        if pending and self.semantic:
            partition, vec, text = pending
            self.semantic.add(partition, vec, text, key)
            self._partition_of[key] = partition
        return True

    def forget_pending(self, key: str) -> None:
        self._pending_vec.pop(key, None)

    # ----- single-flight: one provider call per key, however many identical misses arrive -----

    def follower_of(self, key: str) -> asyncio.Future | None:
        return self.inflight.get(key)

    def lead(self, key: str) -> asyncio.Future:
        fut = asyncio.get_running_loop().create_future()
        self.inflight[key] = fut
        return fut

    def finish(self, key: str, fut: asyncio.Future, entry: CachedReply | None) -> None:
        """Always called by the leader (success, failure or cancel). None = followers call themselves."""
        if self.inflight.get(key) is fut:
            del self.inflight[key]
        if not fut.done():
            fut.set_result(entry)
