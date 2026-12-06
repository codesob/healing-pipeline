"""The agent loop: Perceive -> Plan -> Act -> Observe -> Reflect, with stop rules.

Perceive  a stage raises StageError (the diagnosis)
Plan      a planner picks ONE fix from the allowlisted, currently-applicable ones
Act       the fix changes pipeline configuration
Observe   the stage is re-run
Reflect   when the stage passes, the fix that worked is written to memory

Stop rules: goal met, max steps, cost budget, human STOP file, no applicable fix.
Anything the loop cannot fix is escalated to a human, never guessed at.
"""
from __future__ import annotations

import json
import re
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

from .fixes import FIXES, PLAYBOOK
from .memory import Memory
from .pipeline import STAGES, Ctx, StageError

EMAIL = re.compile(r"[^@\s\"',]+@[^@\s\"',]+\.[^@\s\"',]+")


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
    ok: bool = False
    steps: int = 0
    cost: int = 0
    healed: list = field(default_factory=list)
    escalation: Optional[dict] = None
    loaded: int = 0
    quarantined: int = 0
    duplicates_dropped: int = 0
    degraded: bool = False


class Healer:
    def __init__(self, state_dir, planner=None, max_steps: int = 12, budget: int = 20):
        self.state_dir = Path(state_dir)
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.memory = Memory(self.state_dir / "memory.json")
        self.planner = planner or RulePlanner()
        self.max_steps, self.budget = max_steps, budget
        self.trace_path = self.state_dir / "trace.jsonl"
        self.stop_file = self.state_dir / "STOP"

    # ------------------------------------------------------------ plumbing
    def _trace(self, phase: str, **data) -> None:
        line = json.dumps({"ts": round(time.time(), 3), "run": self.run_id, "phase": phase, **data},
                          default=str)
        line = EMAIL.sub("<email>", line)  # guardrail: no PII in logs
        with open(self.trace_path, "a", encoding="utf-8") as f:
            f.write(line + "\n")

    def _escalate(self, reason: str, incident: Optional[dict] = None):
        rec = {"run": self.run_id, "reason": reason, "incident": incident or {}}
        with open(self.state_dir / "escalations.jsonl", "a", encoding="utf-8") as f:
            f.write(EMAIL.sub("<email>", json.dumps(rec, default=str)) + "\n")
        self._trace("escalate", reason=reason, incident=incident)
        raise Escalation(reason, incident)

    # ----------------------------------------------------------------- run
    def run(self, ctx: Ctx) -> RunResult:
        self.run_id = uuid.uuid4().hex[:8]
        self.steps = self.cost = 0
        self.uses: dict = {}
        self.history: list = []
        self.pending: list = []
        self.result = RunResult()

        cfg = self.memory.config_for(ctx.source.name)  # start from last known-good structure
        ctx.encoding = cfg.get("encoding", ctx.encoding)
        ctx.column_map.update(cfg.get("column_map", {}))
        self._trace("start", source=ctx.source.name, preapplied=cfg)

        try:
            for name, fn in STAGES:
                while True:
                    if self.stop_file.exists():
                        self._escalate("human_stop")
                    try:
                        fn(ctx)
                    except StageError as err:
                        self._heal(ctx, err)
                        continue
                    self._reflect(name)
                    break
            self.result.ok = True
            self.memory.save_config(ctx.source.name,
                                    {"encoding": ctx.encoding, "column_map": dict(ctx.column_map)})
        except Escalation as esc:
            self.result.escalation = {"reason": esc.reason, **esc.incident}
        finally:
            r = self.result
            r.steps, r.cost = self.steps, self.cost
            r.loaded, r.quarantined = ctx.loaded, len(ctx.rejects)
            r.duplicates_dropped, r.degraded = ctx.dropped_duplicates, ctx.degraded
            self._trace("end", ok=r.ok, steps=r.steps, cost=r.cost)
            self.memory.save()
        return self.result

    # ---------------------------------------------- perceive -> plan -> act
    def _heal(self, ctx: Ctx, err: StageError) -> None:
        inc = {"stage": err.stage, "kind": err.kind, "detail": err.detail}
        self._trace("perceive", **inc)
        self.memory.remember_incident({"run": self.run_id, **inc})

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
            choice = next(iter(candidates))
        fix = FIXES[choice]
        if self.cost + fix.cost > self.budget:
            self._escalate("budget_exceeded", inc)
        self._trace("plan", fix=choice, memory_hit=choice in learned)

        desc = fix.apply(ctx, candidates[choice], self.uses.get(choice, 0))
        self.uses[choice] = self.uses.get(choice, 0) + 1
        self.steps += 1
        self.cost += fix.cost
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
