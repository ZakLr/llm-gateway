"""API key hashing. The config and database only ever hold SHA-256 digests."""

from __future__ import annotations

import hashlib
import sys


def hash_key(raw: str) -> str:
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def bearer_token(header: str | None) -> str | None:
    if not header or not header.startswith("Bearer "):
        return None
    return header[len("Bearer "):].strip() or None


if __name__ == "__main__":
    # Prints the value to put in key_sha256 in the TOML config.
    print(hash_key(sys.argv[1]))
