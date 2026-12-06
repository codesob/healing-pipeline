"""Append-only, hash-chained audit log of every automated action.

Each line stores the entry and sha256(prev_hash + canonical entry JSON), so
editing or deleting any earlier line breaks every later hash. Truncating the
*tail* is not detectable from the file alone: record `head()` somewhere
external (the `status` command prints it) if you need that guarantee.
"""
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from .ops import redact

GENESIS = "0" * 64


def _canon(entry: dict) -> str:
    return json.dumps(entry, sort_keys=True, separators=(",", ":"), default=str)


def _hash(prev: str, entry: dict) -> str:
    return hashlib.sha256((prev + _canon(entry)).encode()).hexdigest()


class AuditLog:
    def __init__(self, path: Path):
        self.path = Path(path)

    def _tail(self) -> tuple:
        if not self.path.exists():
            return GENESIS, 0
        lines = [ln for ln in self.path.read_text(encoding="utf-8").splitlines() if ln.strip()]
        if not lines:
            return GENESIS, 0
        last = json.loads(lines[-1])
        return last["hash"], last["entry"]["seq"]

    def head(self) -> str:
        return self._tail()[0]

    def append(self, run: str, action: str, **data) -> dict:
        prev, seq = self._tail()
        safe = json.loads(redact(json.dumps(data, default=str)))  # no PII in the audit trail
        entry = {"seq": seq + 1, "ts": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                 "run": run, "action": action, "data": safe, "prev": prev}
        rec = {"entry": entry, "hash": _hash(prev, entry)}
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.path, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec, sort_keys=True) + "\n")
        return rec

    def verify(self) -> tuple:
        """-> (ok, entries_checked, first_bad_seq or None)"""
        prev, n = GENESIS, 0
        if not self.path.exists():
            return True, 0, None
        for line in self.path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            try:
                rec = json.loads(line)
                e = rec["entry"]
                good = e["prev"] == prev and e["seq"] == n + 1 and rec["hash"] == _hash(prev, e)
            except (ValueError, KeyError, TypeError):
                return False, n, n + 1
            if not good:
                return False, n, n + 1
            prev, n = rec["hash"], n + 1
        return True, n, None
