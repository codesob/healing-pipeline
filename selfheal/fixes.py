"""The tool belt. Each fix has a plan() (is it applicable? -> payload or None)
and an apply() that changes Ctx configuration only. PLAYBOOK is the allowlist:
the planner can only pick fixes listed for the failure kind."""
from __future__ import annotations

import difflib
import re
from dataclasses import dataclass
from typing import Any, Callable, Optional

from .pipeline import ENCODINGS, SCHEMA, Ctx

ALIASES = {"amt": "amount", "total": "amount", "id": "order_id", "email": "customer_email",
           "date": "order_date", "state": "status"}


def _norm(s: str) -> str:
    return re.sub(r"[^a-z0-9]", "", s.lower())


@dataclass(frozen=True)
class Fix:
    name: str
    cost: int
    max_uses: int  # per run: structural loop protection
    plan: Callable[[Ctx, dict, int], Optional[Any]]
    apply: Callable[[Ctx, Any, int], str]


# -- next_encoding ---------------------------------------------------------
def _plan_encoding(ctx, d, uses):
    i = ENCODINGS.index(ctx.encoding)
    return ENCODINGS[i + 1] if i + 1 < len(ENCODINGS) else None


def _apply_encoding(ctx, enc, uses):
    ctx.encoding = enc
    return f"decode as {enc}"


# -- map_columns -----------------------------------------------------------
def _plan_map_columns(ctx, d, uses):
    spare = [h for h in d["found"] if h not in SCHEMA]
    mapping: dict = {}
    for target in d["missing"]:  # pass 1: exact (ignoring case/punctuation) or alias
        for h in spare:
            if h not in mapping and (_norm(h) == _norm(target) or ALIASES.get(_norm(h)) == target):
                mapping[h] = target
                break
    for target in d["missing"]:  # pass 2: conservative fuzzy match for the leftovers
        if target in mapping.values():
            continue
        left = {_norm(h): h for h in spare if h not in mapping}
        hit = difflib.get_close_matches(_norm(target), list(left), n=1, cutoff=0.8)
        if hit:
            mapping[left[hit[0]]] = target
    return mapping if set(mapping.values()) >= set(d["missing"]) else None  # all or nothing


def _apply_map_columns(ctx, mapping, uses):
    ctx.column_map.update(mapping)
    return "rename columns " + ", ".join(f"{k!r}->{v!r}" for k, v in mapping.items())


# -- flags -----------------------------------------------------------------
def _flag(attr, msg, only_if=lambda d: True):
    def plan(ctx, d, uses):
        return None if getattr(ctx, attr) or not only_if(d) else True

    def apply(ctx, _, uses):
        setattr(ctx, attr, True)
        return msg
    return plan, apply


_cq, _aq = _flag("quarantine", "route unfixable rows to quarantine.jsonl (never silently dropped)")
_cc, _ac = _flag("coerce", "lenient parsing for currency symbols / alternate date formats",
                 only_if=lambda d: any(k.endswith("_format") for k in d.get("reasons", {})))
_cd, _ad = _flag("dedupe", "keep the last row per order_id")


def _plan_last_good(ctx, d, uses):
    return None if ctx.use_last_good or not ctx.last_good.exists() else True


def _apply_last_good(ctx, _, uses):
    ctx.use_last_good = True
    return "serve last known-good snapshot (result is DEGRADED / possibly stale)"


def _apply_retry(ctx, _, uses):
    ctx.sleep(0.05 * 2 ** uses)
    return f"exponential backoff, retry #{uses + 1}"


FIXES = {f.name: f for f in [
    Fix("next_encoding", 2, 2, _plan_encoding, _apply_encoding),
    Fix("map_columns", 2, 1, _plan_map_columns, _apply_map_columns),
    Fix("coerce_types", 2, 1, _cc, _ac),
    Fix("quarantine_bad_rows", 2, 1, _cq, _aq),
    Fix("dedupe", 2, 1, _cd, _ad),
    Fix("use_last_good", 2, 1, _plan_last_good, _apply_last_good),
    Fix("retry_backoff", 1, 3, lambda c, d, u: True, _apply_retry),
]}

# failure kind -> allowed fixes, in order of preference. Empty = a human decides.
PLAYBOOK = {
    "missing_source": ["use_last_good"],
    "encoding": ["next_encoding"],
    "schema_drift": ["map_columns"],
    "bad_rows": ["coerce_types", "quarantine_bad_rows"],
    "duplicates": ["dedupe"],
    "transient": ["retry_backoff"],
    "too_many_rejects": [],
    "verification_failed": [],
}
