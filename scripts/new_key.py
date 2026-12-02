"""Print a new API key (give to the tenant once) and its hash (store in config)."""
import secrets
import sys

from gateway.config import hash_key

tenant = sys.argv[1] if len(sys.argv) > 1 else "acme"
raw = f"gw_live_{secrets.token_urlsafe(32)}"
print("key (show once): ", raw)
print("hash (store):    ", hash_key(raw))
print("key_id (logs):   ", f"k_{tenant}_{raw[8:14]}")
