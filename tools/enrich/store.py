"""Content-addressed blobs and a small JSON cache, with atomic writes."""
from __future__ import annotations

import hashlib
import json
import os
import tempfile
from datetime import datetime, timezone


def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")


def atomic_write(path: str, data: bytes):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=os.path.dirname(path), prefix=".tmp-")
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
        os.replace(tmp, path)
    except BaseException:
        if os.path.exists(tmp):
            os.unlink(tmp)
        raise


class Store:
    def __init__(self, root: str):
        self.root = os.path.expanduser(root)
        self.blobs = os.path.join(self.root, "blobs")
        os.makedirs(self.blobs, exist_ok=True)

    def put(self, data: bytes) -> str:
        sha = hashlib.sha256(data).hexdigest()
        p = os.path.join(self.blobs, sha)
        if not os.path.exists(p):
            atomic_write(p, data)
        return sha

    def has(self, sha: str | None) -> bool:
        return bool(sha) and os.path.exists(os.path.join(self.blobs, sha))

    def get(self, sha: str) -> bytes:
        with open(os.path.join(self.blobs, sha), "rb") as fh:
            return fh.read()

    def _cpath(self, ns: str, key: str) -> str:
        return os.path.join(self.root, "cache", ns, hashlib.sha256(key.encode()).hexdigest() + ".json")

    def cache_get(self, ns: str, key: str, blob_fields=()):
        """Cached successful result, or None if absent or any referenced blob is missing."""
        try:
            with open(self._cpath(ns, key), encoding="utf-8") as fh:
                val = json.load(fh)
        except (OSError, ValueError):
            return None
        for f in blob_fields:
            if val.get(f) and not self.has(val[f]):
                return None
        return val

    def cache_put(self, ns: str, key: str, val: dict):
        atomic_write(self._cpath(ns, key), json.dumps(val, sort_keys=True).encode())
