from dataclasses import dataclass

from gateway.config import ROLE_PERMISSIONS, KeyRecord, Tenant, hash_key
from gateway.errors import Unauthenticated, Forbidden


@dataclass(frozen=True, slots=True)
class Principal:
    """Who is calling: decided only from the API key, never from the body."""
    tenant: Tenant
    key_id: str
    role: str


def authenticate(authorization: str | None, keys: dict[str, KeyRecord],
                 tenants: dict[str, Tenant]) -> Principal:
    if not authorization:
        raise Unauthenticated("missing Authorization header")
    scheme, _, token = authorization.partition(" ")
    if scheme.lower() != "bearer" or not token:
        raise Unauthenticated("expected 'Bearer <key>'")
    record = keys.get(hash_key(token.strip()))
    if record is None or record.revoked:
        raise Unauthenticated("unknown or revoked key")     # same message for both
    return Principal(tenants[record.tenant_id], record.key_id, record.role)


def require(principal: Principal, permission: str) -> None:
    if permission not in ROLE_PERMISSIONS.get(principal.role, frozenset()):
        raise Forbidden(f"role '{principal.role}' lacks '{permission}'")


def check_alias(principal: Principal, alias: str) -> None:
    if alias not in principal.tenant.aliases:
        raise Forbidden(f"tenant '{principal.tenant.id}' may not use '{alias}'")
