"""Command line: run / status / verify-audit / reset-breaker.

Exit codes (for schedulers and CI):
  0 ok   1 config/usage error   2 escalated (needs a human)
  3 ok but degraded (stale snapshot)   4 skipped (another run active, or breaker open)
"""
from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path

from . import config
from .audit import AuditLog
from .healer import Healer
from .ops import CircuitBreaker, NullNotifier, WebhookNotifier
from .pipeline import Ctx

OK, CONFIG_ERROR, ESCALATED, DEGRADED, SKIPPED = 0, 1, 2, 3, 4


def _healer(s: config.Settings) -> Healer:
    notifier = WebhookNotifier(s.webhook_url) if s.webhook_url else NullNotifier()
    return Healer(s.state_dir, max_steps=s.max_steps, budget=s.budget, notifier=notifier,
                  breaker_threshold=s.breaker_threshold, lock_ttl=s.lock_ttl)


def cmd_run(s: config.Settings, args) -> int:
    ctx = Ctx(source=s.source, db=s.db, state_dir=s.state_dir, max_reject_ratio=s.max_reject_ratio)
    r = _healer(s).run(ctx)
    if args.json:
        print(json.dumps({"run_id": r.run_id, "ok": r.ok, "skipped": r.skipped, "steps": r.steps,
                          "loaded": r.loaded, "quarantined": r.quarantined, "degraded": r.degraded,
                          "escalation": r.escalation, "healed": [h["fix"] for h in r.healed]}))
    else:
        state = "SKIPPED" if r.skipped else "OK" if r.ok else "ESCALATED"
        print(f"run {r.run_id}: {state}  loaded={r.loaded} quarantined={r.quarantined} "
              f"heals={r.steps} degraded={r.degraded}")
        for h in r.healed:
            print(f"  healed [{h['stage']}:{h['kind']}] {h['fix']}")
        if r.escalation:
            print(f"  reason: {r.escalation['reason']}")
    if r.skipped:
        return SKIPPED
    if not r.ok:
        return ESCALATED
    return DEGRADED if r.degraded else OK


def cmd_status(s: config.Settings, args) -> int:
    audit_ok, n, bad = AuditLog(s.state_dir / "audit.log").verify()
    br = CircuitBreaker(s.state_dir / "breaker.json", s.breaker_threshold).state()
    manifests = sorted((s.state_dir / "manifests").glob("*.json"), key=lambda p: p.stat().st_mtime)
    last = json.loads(manifests[-1].read_text(encoding="utf-8")) if manifests else None
    print(f"circuit breaker : {'OPEN' if br['open'] else 'closed'} "
          f"({br['consecutive_failures']} consecutive failures)")
    print(f"run lock        : {'held' if (s.state_dir / 'run.lock').exists() else 'free'}")
    print(f"audit chain     : {'valid' if audit_ok else f'BROKEN at entry {bad}'} ({n} entries)")
    print(f"audit head      : {AuditLog(s.state_dir / 'audit.log').head()}")
    print(f"last run        : {last['run_id'] + ' ' + last['status'] if last else 'none'}")
    return OK if audit_ok else ESCALATED


def cmd_verify(s: config.Settings, args) -> int:
    ok, n, bad = AuditLog(s.state_dir / "audit.log").verify()
    print(f"audit log valid: {n} entries" if ok else f"AUDIT LOG TAMPERED at entry {bad}")
    return OK if ok else ESCALATED


def cmd_reset(s: config.Settings, args) -> int:
    CircuitBreaker(s.state_dir / "breaker.json", s.breaker_threshold).reset()
    AuditLog(s.state_dir / "audit.log").append("manual", "breaker_reset", by="cli")
    print("circuit breaker reset")
    return OK


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="selfheal", description="Self-healing data pipeline")
    p.add_argument("-c", "--config", default="pipeline.toml", help="path to pipeline.toml")
    p.add_argument("-v", "--verbose", action="store_true", help="log trace events to stderr")
    sub = p.add_subparsers(dest="cmd", required=True)
    run = sub.add_parser("run", help="run the pipeline once")
    run.add_argument("--json", action="store_true", help="machine-readable output")
    run.set_defaults(fn=cmd_run)
    sub.add_parser("status", help="breaker, lock, audit chain, last run").set_defaults(fn=cmd_status)
    sub.add_parser("verify-audit", help="check the audit hash chain").set_defaults(fn=cmd_verify)
    sub.add_parser("reset-breaker", help="close the circuit breaker after review").set_defaults(fn=cmd_reset)
    args = p.parse_args(argv)

    logging.basicConfig(level=logging.INFO if args.verbose else logging.WARNING,
                        stream=sys.stderr, format="%(message)s")
    try:
        settings = config.load(args.config)
        return args.fn(settings, args)
    except (config.ConfigError, ValueError) as e:
        print(f"config error: {e}", file=sys.stderr)
        return CONFIG_ERROR


if __name__ == "__main__":
    sys.exit(main())
