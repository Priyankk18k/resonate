"""The customer token: a keyed hash, so it cannot be recreated from a customer ID without the key."""

import hashlib
import hmac


def customer_token(key: bytes, customer_id: str) -> str:
    return hmac.new(key, customer_id.encode(), hashlib.sha256).hexdigest()[:32]
