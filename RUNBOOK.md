# Runbook

Schedule `selfheal -c pipeline.toml run` from cron, Airflow, Task Scheduler, etc. and alert on the exit code.

| Exit | Meaning | Action |
|------|---------|--------|
| 0 | Loaded cleanly (possibly after self-healing) | None. Review `heals_total` trends weekly. |
| 3 | Loaded from the last-good snapshot, data may be stale | Find out why the source is missing; downstream consumers should be told. |
| 2 | Escalated: the loop could not or would not fix it | See table below. |
| 4 | Skipped: another run holds the lock, or the breaker is open | If breaker: investigate, then `selfheal reset-breaker`. |
| 1 | Config error | Fix `pipeline.toml`. Nothing ran. |

## Escalation reasons (`state/manifests/<run>.json` -> `result.escalation`)

| reason | Cause | What to do |
|--------|-------|------------|
| `no_applicable_fix` | Playbook has no fix for this failure, or its fixes are used up (for example `too_many_rejects`, a DB locked for more than 3 retries, a missing source with no snapshot) | Read `kind` and `detail`. Fix the source or the database, then re-run. |
| `max_steps` / `budget_exceeded` | The file needed more repairs than the limits allow | Treat the source as badly broken. Inspect before raising limits. |
| `human_stop` | `state/STOP` exists | Delete the file to resume. Does not count toward the breaker. |
| `circuit_open` (exit 4) | N consecutive failed runs | Check `selfheal status`, find the root cause, then `selfheal reset-breaker` (audited). |

## Investigating

- `selfheal status`: breaker, lock, audit-chain validity, last run.
- `state/manifests/<run>.json`: source SHA-256, config used, every fix, outcome.
- `state/audit.log`: tamper-evident chain of every automated action. `selfheal verify-audit` checks it.
  Copy the `audit head` from `status` to an external system periodically; that is what makes tail truncation detectable.
- `state/quarantine.jsonl`: rows set aside from the last run. Review them; nothing is silently dropped.
- `state/metrics.prom`: point the node_exporter textfile collector at it. Useful alerts:
  `selfheal_runs_total{status="escalated"}` increasing, `selfheal_last_run_timestamp_seconds` older than the schedule,
  `selfheal_last_run_rows_quarantined` spiking.

## Stuck lock

A crashed run leaves `state/run.lock`. It is reclaimed automatically after `lock.ttl_seconds` (default 1 h).
If you are sure nothing is running, delete the file.

## Stale snapshots

`use_last_good` serves old data and marks the run degraded. It trades freshness for availability. If your consumers
cannot tolerate stale data, remove `use_last_good` from `missing_source` in `PLAYBOOK` (`fixes.py`) so it escalates instead.
