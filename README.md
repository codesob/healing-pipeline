# Self-Healing Data Pipeline

An order-ingest ETL (CSV -> validate -> SQLite) wrapped in the agent loop from the mind map.
Pure standard library, Python 3.10+.

```
python demo.py                      # 4 runs: messy, repeat, source missing, garbage
python -m unittest discover -s tests
```

## Mind map -> code

| Mind map                         | Here |
|----------------------------------|------|
| Agent loop Perceive/Plan/Act/Observe/Reflect | `healer.py`: `_heal` (perceive, plan, act), stage re-run (observe), `_reflect` |
| Tools & protocols (clear tool names) | `fixes.py`: `FIXES` + `PLAYBOOK` allowlist per failure kind |
| Reasoning patterns (plan, retry + feedback) | `Planner.propose()`; `RulePlanner` is the default, swap in an LLM |
| Memory: episodic / procedural    | `memory.py`: incidents, which fix worked, known-good encoding + column map |
| Observability                    | `state/trace.jsonl`, one event per phase |
| Guardrails                       | allowlist, reject-ratio gate, quarantine, PII redaction, read-only source |
| Stop rule                        | goal met, `max_steps`, cost `budget`, `state/STOP` file |

## Failure modes -> fixes

| Failure mode            | Defence |
|-------------------------|---------|
| Infinite loops          | `max_steps`, per-fix `max_uses`; a fix that no longer applies ends in escalation |
| Wrong tool calls        | planner output must be in the applicable allowlist, else rejected and logged (`plan_rejected`) |
| Context overflow        | planner sees only the last 10 history entries |
| Runaway cost            | per-fix cost units against a run budget |
| Prompt injection        | cell values are only matched or parsed, never interpreted; bad ones go to `quarantine.jsonl` |

## What it heals, and what it will not

Heals: wrong encoding, renamed/reordered columns, currency/date formats, duplicate keys,
unparseable rows (quarantined), locked DB (backoff), missing source (last-good snapshot, flagged `degraded`).
Escalates to a human: more than 30% rows rejected, no applicable fix, fix budget used up, load verification failed.

## Design choices worth knowing

- Fixes change **config**, never the raw file. Reruns are idempotent (single transaction, `INSERT OR REPLACE`).
- Memory pre-applies only *structural* config (encoding, column map). Data-policy fixes (coerce, dedupe, quarantine)
  fire again every run so data-quality drift stays visible in the trace.
- Ambiguous dates like `02/11/2026` are read day-first. Change `DATE_FORMATS` if your source is US-style.
- Memory-pre-applied encoding is a guess; if a source later switches encodings without a decode error
  (e.g. back to UTF-8 with only ASCII), nothing flags it. Add a content check if that matters.
