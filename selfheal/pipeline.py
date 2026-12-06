"""Plain ETL stages: extract -> transform -> verify -> load.

Stages never repair anything. When something is wrong they raise StageError
with a diagnosis (kind + detail); the healer decides what to do about it.
Fixes only change Ctx *configuration*, never the raw source file.
"""
from __future__ import annotations

import csv
import io
import re
import shutil
import sqlite3
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Callable, Optional

SCHEMA = ["order_id", "customer_email", "amount", "order_date", "status"]
ENCODINGS = ["utf-8-sig", "cp1252", "latin-1"]
# Ambiguous dates (02/11/2026) are read day-first. Documented assumption.
DATE_FORMATS = ["%Y-%m-%d", "%d/%m/%Y", "%d-%b-%Y", "%Y/%m/%d"]
STATUSES = {"paid", "pending", "refunded", "cancelled"}
EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


class StageError(Exception):
    def __init__(self, stage: str, kind: str, detail: Optional[dict] = None):
        super().__init__(f"{stage}:{kind} {detail or {}}")
        self.stage, self.kind, self.detail = stage, kind, detail or {}


@dataclass
class Ctx:
    source: Path
    db: Path
    state_dir: Path
    # --- healable configuration (fixes mutate only these) ---
    encoding: str = ENCODINGS[0]
    column_map: dict = field(default_factory=dict)
    coerce: bool = False
    dedupe: bool = False
    quarantine: bool = False
    use_last_good: bool = False
    # --- guardrail / test hooks ---
    max_reject_ratio: float = 0.3
    fault: Optional[Callable[[], None]] = None
    sleep: Callable[[float], None] = time.sleep
    # --- per-run outputs ---
    raw_rows: list = field(default_factory=list)
    rows: list = field(default_factory=list)
    x_rejects: list = field(default_factory=list)
    t_rejects: list = field(default_factory=list)
    dropped_duplicates: int = 0
    degraded: bool = False
    loaded: int = 0

    @property
    def last_good(self) -> Path:
        return self.state_dir / "last_good.csv"

    @property
    def rejects(self) -> list:
        return self.x_rejects + self.t_rejects


class FlakyFault:
    """Test double: the first `n` load attempts hit a locked database."""

    def __init__(self, n: int):
        self.left = n

    def __call__(self) -> None:
        if self.left > 0:
            self.left -= 1
            raise sqlite3.OperationalError("database is locked")


# ---------------------------------------------------------------- extract
def extract(ctx: Ctx) -> None:
    ctx.raw_rows, ctx.x_rejects, ctx.degraded = [], [], False
    path = ctx.source
    if not path.exists():
        if ctx.use_last_good and ctx.last_good.exists():
            path, ctx.degraded = ctx.last_good, True
        else:
            raise StageError("extract", "missing_source", {"path": path.name})
    try:
        text = path.read_bytes().decode(ctx.encoding)
    except UnicodeDecodeError as e:
        raise StageError("extract", "encoding", {"encoding": ctx.encoding, "offset": e.start})

    reader = csv.reader(io.StringIO(text))
    raw_header = [h.strip() for h in (next(reader, None) or [])]
    header = [ctx.column_map.get(h, h) for h in raw_header]
    missing = [c for c in SCHEMA if c not in header]
    if missing:
        raise StageError("extract", "schema_drift", {"missing": missing, "found": raw_header})

    idx = {c: header.index(c) for c in SCHEMA}  # extra columns are ignored
    for lineno, row in enumerate(reader, start=2):
        if not row:
            continue
        if len(row) != len(header):
            ctx.x_rejects.append({"line": lineno, "reason": ["column_count"], "raw": row})
            continue
        ctx.raw_rows.append((lineno, {c: row[i].strip() for c, i in idx.items()}))
    if ctx.x_rejects and not ctx.quarantine:
        raise StageError("extract", "bad_rows", {"reasons": {"column_count": len(ctx.x_rejects)}})


# -------------------------------------------------------------- transform
def _amount(s: str, lenient: bool) -> float:
    return float(re.sub(r"[,$€£\s]", "", s)) if lenient else float(s)


def _date(s: str, lenient: bool) -> str:
    for fmt in (DATE_FORMATS if lenient else DATE_FORMATS[:1]):
        try:
            return datetime.strptime(s, fmt).date().isoformat()
        except ValueError:
            pass
    raise ValueError(s)


def _field(parse, text: str, name: str, coerce: bool):
    """-> (value, problem). problem is (reason, fixable_by_coercion)."""
    try:
        return parse(text, coerce), None
    except ValueError:
        pass
    if not coerce:
        try:
            parse(text, True)
            return None, (f"{name}_format", True)
        except ValueError:
            pass
    return None, (name, False)


def transform(ctx: Ctx) -> None:
    ctx.rows, ctx.t_rejects, ctx.dropped_duplicates = [], [], 0
    fixable_counts: dict = {}
    hard_counts: dict = {}
    good: list = []
    for lineno, r in ctx.raw_rows:
        out, problems = {}, []
        try:
            out["order_id"] = int(r["order_id"])
        except ValueError:
            problems.append(("order_id", False))
        if EMAIL_RE.match(r["customer_email"]):
            out["customer_email"] = r["customer_email"].lower()
        else:
            problems.append(("email", False))
        for name, parse in (("amount", _amount), ("order_date", _date)):
            val, prob = _field(parse, r[name], "date" if name == "order_date" else name, ctx.coerce)
            out[name] = val
            if prob:
                problems.append(prob)
        status = r["status"].lower()
        if status in STATUSES:  # free text is never interpreted, only matched
            out["status"] = status
        else:
            problems.append(("status", False))

        if not problems:
            good.append(out)
        elif all(fix for _, fix in problems):
            for reason, _ in problems:
                fixable_counts[reason] = fixable_counts.get(reason, 0) + 1
        else:
            for reason, _ in problems:
                hard_counts[reason] = hard_counts.get(reason, 0) + 1
            ctx.t_rejects.append({"line": lineno, "reason": [p for p, _ in problems], "raw": r})

    if fixable_counts:  # raised even when quarantine is on: rescue beats discard
        raise StageError("transform", "bad_rows", {"reasons": fixable_counts})
    if ctx.t_rejects and not ctx.quarantine:
        raise StageError("transform", "bad_rows", {"reasons": hard_counts})

    by_id: dict = {}
    for row in good:
        by_id.setdefault(row["order_id"], []).append(row)
    dups = {k: v for k, v in by_id.items() if len(v) > 1}
    if dups and not ctx.dedupe:
        raise StageError("transform", "duplicates", {"count": len(dups), "ids": sorted(dups)[:5]})
    ctx.dropped_duplicates = sum(len(v) - 1 for v in dups.values())
    ctx.rows = [v[-1] for v in by_id.values()]  # last write wins


# ----------------------------------------------------------------- verify
def verify(ctx: Ctx) -> None:
    total = len(ctx.rows) + len(ctx.rejects)
    ratio = len(ctx.rejects) / total if total else 1.0
    if not ctx.rows or ratio > ctx.max_reject_ratio:
        raise StageError("verify", "too_many_rejects",
                         {"rejected": len(ctx.rejects), "total": total, "ratio": round(ratio, 2)})


# ------------------------------------------------------------------- load
def load(ctx: Ctx) -> None:
    try:
        if ctx.fault:
            ctx.fault()
        conn = sqlite3.connect(ctx.db, timeout=0.1)
        try:
            with conn:  # one transaction: all rows or none, so reruns are idempotent
                conn.execute("CREATE TABLE IF NOT EXISTS orders (order_id INTEGER PRIMARY KEY, "
                             "customer_email TEXT, amount REAL, order_date TEXT, status TEXT)")
                conn.executemany(
                    "INSERT OR REPLACE INTO orders VALUES (?,?,?,?,?)",
                    [tuple(r[c] for c in SCHEMA) for r in ctx.rows])
            present = {x[0] for x in conn.execute("SELECT order_id FROM orders")}
        finally:
            conn.close()
    except sqlite3.OperationalError as e:
        raise StageError("load", "transient", {"error": str(e)})

    lost = [r["order_id"] for r in ctx.rows if r["order_id"] not in present]
    if lost:
        raise StageError("load", "verification_failed", {"missing_ids": lost[:5]})
    ctx.loaded = len(ctx.rows)

    ctx.state_dir.mkdir(parents=True, exist_ok=True)
    import json
    with open(ctx.state_dir / "quarantine.jsonl", "w", encoding="utf-8") as f:
        for rej in ctx.rejects:  # raw values kept as inert data for a human to review
            f.write(json.dumps(rej) + "\n")
    if not ctx.degraded:
        shutil.copyfile(ctx.source, ctx.last_good)


STAGES = [("extract", extract), ("transform", transform), ("verify", verify), ("load", load)]
