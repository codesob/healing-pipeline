# Self-Healing Data Pipeline

An order-ingest ETL (CSV -> validate -> SQLite) wrapped in the agent loop from the AI-agent mind map,
hardened for unattended production use. Pure standard library, Python 3.11+, zero dependencies.

```
python demo.py                                    # 4 runs: messy, repeat, source missing, garbage
python -m unittest discover -s tests              # 36 tests
cp pipeline.example.toml pipeline.toml
python -m selfheal -c pipeline.toml run           # or: pip install . && selfheal run
python -m selfheal -c pipeline.toml status
```

Operations guide: [RUNBOOK.md](RUNBOOK.md).

## How it works

```
 run -> lock -> breaker open? -> [extract -> transform -> verify -> load]
                                     |  StageError (diagnosis)
                                     v
              Perceive -> Plan (allowlisted fix) -> Act (config only) -> re-run (Observe) -> Reflect (memory)
                                     |  cannot fix / limit hit
                                     v
                       escalate: audit entry, alert webhook, non-zero exit, breaker count
```

| Mind map | Code |
|----------|------|
| Agent loop | `healer.py`: `_heal`, stage re-run, `_reflect` |
| Tools & protocols | `fixes.py`: `FIXES` + `PLAYBOOK` allowlist per failure kind |
| Reasoning | `Planner.propose()`; `RulePlanner` default, an LLM can replace it (still validated) |
| Memory | `memory.py`: incidents, which fix worked, known-good encoding + column map |
| Observability | `trace.jsonl`, `metrics.prom`, per-run manifests |
| Guardrails | allowlist, reject-ratio gate, quarantine, PII redaction, read-only source |
| Stop rule | goal met, `max_steps`, `budget`, `state/STOP` file |

## Failure modes -> defences

| Failure mode | Defence |
|---|---|
| Infinite loops | `max_steps`, per-fix `max_uses`; an exhausted fix ends in escalation |
| Wrong tool calls | planner output must be in the applicable allowlist, else rejected (`plan_rejected`) |
| Context overflow | planner sees only the last 10 history entries |
| Runaway cost | per-fix cost units against a run budget |
| Prompt injection | cell values are matched or parsed, never interpreted; bad ones go to `quarantine.jsonl` |
| Crash-looping the same failure | circuit breaker opens after N consecutive failed runs; a human resets it |
| Overlapping runs | exclusive lock with stale-lock reclaim |

## Enterprise features

- **Tamper-evident audit log** (`audit.py`): every run start, applied fix, escalation and breaker reset is a
  hash-chained entry. `selfheal verify-audit` detects edited or deleted entries.
- **Run manifests**: per run, source SHA-256, config used, every fix, outcome. This is the lineage record.
- **Metrics**: counters and gauges written as a Prometheus textfile (`runs_total`, `heals_total`, `incidents_total`, ...).
- **Alerting**: JSON webhook on escalation, degraded run, and breaker open. https only (http for localhost).
  A failed alert is logged and never breaks the run.
- **Strict config**: TOML, unknown keys and out-of-range values rejected, secrets via `SELFHEAL_WEBHOOK_URL`.
- **Scheduler-friendly exit codes**: 0 ok, 1 config, 2 escalated, 3 degraded, 4 skipped.
- **Crash safety**: atomic state writes; load is a single transaction with `INSERT OR REPLACE`, so reruns are idempotent.
- **PII**: emails are redacted from the trace, audit log, manifests and alerts. The quarantine file keeps raw
  values on purpose, so a human can fix them: protect that directory accordingly.
- **CI**: GitHub Actions on Linux and Windows, Python 3.11 to 3.13.

## Design choices and limits

- Fixes change **config**, never the raw file.
- Memory pre-applies only *structural* config (encoding, column map). Data-policy fixes (coerce, dedupe, quarantine)
  fire every run so data-quality drift stays visible.
- Ambiguous dates like `02/11/2026` are read day-first. Change `DATE_FORMATS` for US-style sources.
- A remembered encoding is a guess: a source that silently changes encoding without a decode error is not flagged.
- The audit chain cannot detect truncation of its tail on its own; record the `audit head` externally.
- State lives on the local filesystem and the lock is a file lock, so one state dir should be used by one host.
  Multi-host deployments need a shared lock and a shared audit sink.
- Not included: SQLite is the only target, and the pipeline is the order-ingest example. To adapt it, replace the
  stages in `pipeline.py` and the playbook in `fixes.py`; the healer, audit, metrics and CLI are generic.
