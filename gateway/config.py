import hashlib
from dataclasses import dataclass

ROLE_PERMISSIONS: dict[str, frozenset[str]] = {
    "app":    frozenset({"chat:invoke"}),
    "viewer": frozenset({"stats:read"}),
    "admin":  frozenset({"chat:invoke", "stats:read"}),
}


@dataclass(frozen=True, slots=True)
class Tenant:
    id: str
    rpm: int
    tpm: int
    aliases: frozenset[str]
    semantic_cache: bool = False     # off unless measured safe for this tenant's traffic
    priority: str = "normal"         # high (e.g. support), normal, low (batch: never fails over)


@dataclass(frozen=True, slots=True)
class KeyRecord:
    key_id: str          # safe to log, e.g. "k_acme_app"
    tenant_id: str
    role: str
    revoked: bool = False


def hash_key(raw_key: str) -> str:
    return hashlib.sha256(raw_key.encode()).hexdigest()


TENANTS: dict[str, Tenant] = {
    "acme": Tenant("acme", rpm=20, tpm=6_000, aliases=frozenset({"fast", "smart"})),
    "zen":  Tenant("zen",  rpm=10, tpm=4_000, aliases=frozenset({"fast"})),
    "lab":  Tenant("lab",  rpm=15, tpm=3_000, aliases=frozenset({"fast"})),
}
