"""The agent loop: Perceive -> Plan -> Act -> Observe -> Reflect, with stop rules.

Perceive  a stage raises StageError (the diagnosis)
Plan      a planner picks ONE fix from the allowlisted, currently-applicable ones
Act       the fix changes pipeline configuration (and is written to the audit log)
Observe   the stage is re-run
Reflect   when the stage passes, the fix that worked is written to memory

Stop rules: goal met, max steps, cost budget, human STOP file, no applicable fix.
Around the loop: single-run lock, circuit breaker, audit trail, run manifest,
metrics and alerting. Anything the loop cannot fix is escalated, never guessed at.
"""
from __future__ import annotations

import hashlib
import json
import logging
import time
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from .audit import AuditLog
from .fixes import FIXES, PLAYBOOK
from .memory import Memory
from .ops import (CircuitBreaker, Metrics, NullNotifier, RunLock, atomic_write, redact)
from .pipeline import STAGES, Ctx, StageError

log = logging.getLogger("selfheal")


class Escalation(Exception):
    def __init__(self, reason: str, incident: Optional[dict] = None):
        super().__init__(reason)
        self.reason, self.incident = reason, incident or {}


class RulePlanner:
    """Deterministic planner: first candidate wins (memory-preferred first).
    An LLM planner can replace this; its answer is still validated by the Healer."""

    def propose(self, incident: dict, candidates: list, history: list) -> Optional[str]:
        return candidates[0] if candidates else None


@dataclass
class RunResult:
    run_id: str = ""
    ok: bool = False
    skipped: bool = False  # True when the run never started (locked / breaker open)
    steps: int = 0
    cost: int = 0
    healed: list = field(default_factory=list)
    escalation: Optional[dict] = None
    loaded: int = 0
    quarantined: int = 0
    duplicates_dropped: int = 0
    degraded: bool = False
    duration_s: float = 0.0


def _sha256(path: Path) -> Optional[str]:
    try:
        return hashlib.sha256(path.read_bytes()).hexdigest()
    except OSError:
        return None


class Healer:
    def __init__(self, state_dir, planner=None, max_steps: int = 12, budget: int = 20,
                 notifier=None, breaker_threshold: int = 3, lock_ttl: int = 3600):
        self.state_dir = Path(state_dir)
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.planner = planner or RulePlanner()
        self.max_steps, self.budget = max_steps, budget
        self.notifier = notifier or NullNotifier()
        self.trace_path = self.state_dir / "trace.jsonl"
        self.stop_file = self.state_dir / "STOP"
        self.audit = AuditLog(self.state_dir / "audit.log")
        self.breaker = CircuitBreaker(self.state_dir / "breaker.json", breaker_threshold)
        self.lock = RunLock(self.state_dir / "run.lock", lock_ttl)
        self.run_id = ""

    # ------------------------------------------------------------ plumbing
    def _trace(self, phase: str, **data) -> None:
        line = redact(json.dumps({"ts": round(time.time(), 3), "run": self.run_id,
                                  "phase": phase, **data}, default=str))
        with open(self.trace_path, "a", encoding="utf-8") as f:
            f.write(line + "\n")
        log.info(line)

    def _notify(self, event: dict) -> None:
        try:  # alerting must never break (or mask the outcome of) a run
            self.notifier.send({"run": self.run_id, **event})
        except Exception as e:  # noqa: BLE001
            self._trace("notify_failed", error=type(e).__name__)

    def _escalate(self, reason: str, incident: Optional[dict] = None):
        self.audit.append(self.run_id, "escalation", reason=reason, incident=incident or {})
        self._trace("escalate", reason=reason, incident=incident)
        raise Escalation(reason, incident)

    # ----------------------------------------------------------------- run
    def run(self, ctx: Ctx) -> RunResult:
        self.run_id = uuid.uuid4().hex[:8]
        if not self.lock.acquire():  # touch no state: another run owns it
            return RunResult(run_id=self.run_id, skipped=True,
                             escalation={"reason": "already_running"})
        try:
            return self._run_locked(ctx)
        finally:
            self.lock.release()

    def _run_locked(self, ctx: Ctx) -> RunResult:
        started = time.time()
        self.memory = Memory(self.state_dir / "memory.json")  # reload under the lock
        self.metrics = Metrics(self.state_dir)
        self.steps = self.cost = 0
        self.uses: dict = {}
        self.history: list = []
        self.pending: list = []
        self.result = r = RunResult(run_id=self.run_id)

        if self.breaker.is_open():
            r.skipped, r.escalation = True, {"reason": "circuit_open"}
            self.audit.append(self.run_id, "run_skipped", reason="circuit_open")
            self.metrics.inc("runs_total", {"status": "skipped"})
            self._notify({"event": "circuit_open", "action": "run `selfheal reset-breaker` after review"})
            self.metrics.save()
            return r

        source_sha = _sha256(ctx.source)
        cfg = self.memory.config_for(ctx.source.name)  # start from last known-good structure
        ctx.encoding = cfg.get("encoding", ctx.encoding)
        ctx.column_map.update(cfg.get("column_map", {}))
        self.audit.append(self.run_id, "run_start", source=ctx.source.name, source_sha256=source_sha)
        self._trace("start", source=ctx.source.name, preapplied=cfg)

        try:
            for name, fn in STAGES:
                while True:
                    if self.stop_file.exists():
                        self._escalate("human_stop")
                    t0 = time.time()
                    try:
                        fn(ctx)
                    except StageError as err:
                        self._heal(ctx, err)
                        continue
                    self.metrics.set(f"stage_duration_seconds_{name}", round(time.time() - t0, 4))
                    self._reflect(name)
                    break
            r.ok = True
            self.memory.save_config(ctx.source.name,
                                    {"encoding": ctx.encoding, "column_map": dict(ctx.column_map)})
        except Escalation as esc:
            r.escalation = {"reason": esc.reason, **esc.incident}
        finally:
            r.steps, r.cost = self.steps, self.cost
            r.loaded, r.quarantined = ctx.loaded, len(ctx.rejects)
            r.duplicates_dropped, r.degraded = ctx.dropped_duplicates, ctx.degraded
            r.duration_s = round(time.time() - started, 3)
            self._finish(ctx, r, started, source_sha)
        return r

    def _finish(self, ctx: Ctx, r: RunResult, started: float, source_sha: Optional[str]) -> None:
        status = "ok" if r.ok and not r.degraded else "degraded" if r.ok else "escalated"
        self.audit.append(self.run_id, "run_end", status=status, steps=r.steps, cost=r.cost,
                          loaded=r.loaded, quarantined=r.quarantined)
        manifest = {
            "run_id": self.run_id, "status": status,
            "started": datetime.fromtimestamp(started, timezone.utc).isoformat(timespec="seconds"),
            "duration_s": r.duration_s, "source": ctx.source.name, "source_sha256": source_sha,
            "config_used": {"encoding": ctx.encoding, "column_map": ctx.column_map,
                            "coerce": ctx.coerce, "dedupe": ctx.dedupe, "quarantine": ctx.quarantine},
            "result": asdict(r),
        }
        atomic_write(self.state_dir / "manifests" / f"{self.run_id}.json",
                     redact(json.dumps(manifest, indent=1, default=str)))

        self.metrics.inc("runs_total", {"status": status})
        self.metrics.set("last_run_timestamp_seconds", round(time.time()))
        self.metrics.set("last_run_duration_seconds", r.duration_s)
        self.metrics.set("last_run_rows_loaded", r.loaded)
        self.metrics.set("last_run_rows_quarantined", r.quarantined)
        if r.escalation:
            self.metrics.inc("escalations_total", {"reason": r.escalation["reason"]})
        self.metrics.save()
        self._trace("end", ok=r.ok, status=status, steps=r.steps, cost=r.cost)
        self.memory.save()

        if not (r.escalation or {}).get("reason") == "human_stop":  # a human stop is not a failure
            was_open = self.breaker.is_open()
            self.breaker.record(r.ok)
            if self.breaker.is_open() and not was_open:
                self.audit.append(self.run_id, "circuit_opened",
                                  consecutive_failures=self.breaker.state()["consecutive_failures"])
                self._notify({"event": "circuit_opened"})
        if r.escalation:
            self._notify({"event": "escalation", **r.escalation})
        elif r.degraded:
            self._notify({"event": "degraded", "detail": "served from last-good snapshot"})

    # ---------------------------------------------- perceive -> plan -> act
    def _heal(self, ctx: Ctx, err: StageError) -> None:
        inc = {"stage": err.stage, "kind": err.kind, "detail": err.detail}
        self._trace("perceive", **inc)
        self.memory.remember_incident({"run": self.run_id, **inc})
        self.metrics.inc("incidents_total", {"stage": err.stage, "kind": err.kind})

        if self.steps >= self.max_steps:
            self._escalate("max_steps", inc)

        allowed = PLAYBOOK.get(err.kind, [])
        learned = [f for f in self.memory.preferred(err.stage, err.kind) if f in allowed]
        ordered = learned + [f for f in allowed if f not in learned]
        candidates = {}
        for name in ordered:
            fix = FIXES[name]
            if self.uses.get(name, 0) >= fix.max_uses:
                continue
            payload = fix.plan(ctx, err.detail, self.uses.get(name, 0))
            if payload is not None:
                candidates[name] = payload
        if not candidates:
            self._escalate("no_applicable_fix", inc)

        choice = self.planner.propose(inc, list(candidates), self.history[-10:])
        if choice not in candidates:  # wrong tool call -> reject, fall back to rules
            self._trace("plan_rejected", proposed=choice, allowed=list(candidates))
            self.metrics.inc("plan_rejected_total")
            choice = next(iter(candidates))
        fix = FIXES[choice]
        if self.cost + fix.cost > self.budget:
            self._escalate("budget_exceeded", inc)
        self._trace("plan", fix=choice, memory_hit=choice in learned)

        desc = fix.apply(ctx, candidates[choice], self.uses.get(choice, 0))
        self.uses[choice] = self.uses.get(choice, 0) + 1
        self.steps += 1
        self.cost += fix.cost
        self.metrics.inc("heals_total", {"fix": choice})
        self.audit.append(self.run_id, "fix_applied", fix=choice, change=desc, **inc)
        self._trace("act", fix=choice, change=desc)
        self.pending.append((err.stage, err.kind, choice))
        entry = {**inc, "fix": choice, "change": desc}
        self.result.healed.append(entry)
        self.history = (self.history + [entry])[-10:]  # bounded context

    # --------------------------------------------------------------- reflect
    def _reflect(self, stage: str) -> None:
        worked = [p for p in self.pending if p[0] == stage]
        for st, kind, fix in worked:
            self.memory.record_success(st, kind, fix)
        self.pending = [p for p in self.pending if p[0] != stage]
        self._trace("reflect", stage=stage, goal_met=True, fixes_that_worked=[w[2] for w in worked])
