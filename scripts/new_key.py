"""Print a new API key (give it to the tenant once, never store it) and the keys-file row to store.

    python -m scripts.new_key acme app
"""
import json
import secrets
import sys

from gateway.config import hash_key

tenant = sys.argv[1] if len(sys.argv) > 1 else "acme"
role = sys.argv[2] if len(sys.argv) > 2 else "app"
raw = f"gw_live_{secrets.token_urlsafe(32)}"
digest = hash_key(raw)
print("key (show once):", raw)
print("keys.json row:  ", json.dumps({"hash": digest, "key_id": f"k_{tenant}_{digest[:6]}",   # id from the hash, never key text
                                       "tenant": tenant, "role": role}))
