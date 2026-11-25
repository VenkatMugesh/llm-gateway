from dataclasses import dataclass


@dataclass(frozen=True)
class Tenant:
    id: str
    rpm: int
    tpm: int
    aliases: frozenset[str]


TENANTS: dict[str, Tenant] = {                   # API key -> tenant
    "key-acme": Tenant("acme", rpm=20, tpm=6_000, aliases=frozenset({"fast"})),
    "key-zen":  Tenant("zen",  rpm=10, tpm=4_000, aliases=frozenset({"fast", "smart"})),
}

ROUTES: dict[str, list[str]] = {                 # alias -> providers, in failover order
    "fast":  ["groq-qwen", "groq-gpt-oss"],
    "smart": ["groq-gpt-oss"],
}

DEADLINE_S = 3.0
ATTEMPT_TIMEOUT_S = 1.5
ADMISSION_LIMIT = 9                              # 5 running + 4 waiting (Day 10, tail-sized)
