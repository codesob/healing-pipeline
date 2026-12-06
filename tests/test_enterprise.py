import contextlib
import io
import json
import os
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from selfheal import Healer  # noqa: E402
from selfheal import cli, config  # noqa: E402
from selfheal.audit import AuditLog  # noqa: E402
from selfheal.ops import RunLock, WebhookNotifier  # noqa: E402
from test_selfheal import GOOD, HDR, Base  # noqa: E402


class TestAudit(Base):
    def test_chain_valid_after_run_and_detects_tampering(self):
        self.write("Order ID,E-mail,amt,orderDate,status\n" + "\n".join(GOOD))
        self.run_pipeline()
        log = AuditLog(self.state / "audit.log")
        ok, n, _ = log.verify()
        self.assertTrue(ok)
        self.assertEqual(n, 3)  # run_start, fix_applied (map_columns), run_end

        lines = (self.state / "audit.log").read_text().splitlines()
        rec = json.loads(lines[1])
        rec["entry"]["data"]["fix"] = "something_else"
        lines[1] = json.dumps(rec, sort_keys=True)
        (self.state / "audit.log").write_text("\n".join(lines) + "\n")
        ok, _, bad = log.verify()
        self.assertFalse(ok)
        self.assertEqual(bad, 2)

    def test_deleted_middle_entry_detected(self):
        self.write(HDR + "\n".join(GOOD))
        self.run_pipeline()
        self.run_pipeline()
        p = self.state / "audit.log"
        lines = p.read_text().splitlines()
        del lines[1]
        p.write_text("\n".join(lines) + "\n")
        self.assertFalse(AuditLog(p).verify()[0])

    def test_audit_has_no_emails(self):
        self.write(HDR + "\n".join(GOOD) + "\n70,leak@example.com,N/A,2026-11-01,paid")
        self.run_pipeline()
        self.assertNotIn("@example.com", (self.state / "audit.log").read_text())


class TestManifestAndMetrics(Base):
    def test_manifest_records_source_hash_and_outcome(self):
        import hashlib
        self.write(HDR + "\n".join(GOOD))
        res = self.run_pipeline()
        m = json.loads((self.state / "manifests" / f"{res.run_id}.json").read_text())
        self.assertEqual(m["source_sha256"], hashlib.sha256(self.src.read_bytes()).hexdigest())
        self.assertEqual((m["status"], m["result"]["loaded"]), ("ok", 20))

    def test_metrics_accumulate_across_runs_in_prometheus_format(self):
        self.write(HDR + "\n".join(GOOD))
        self.run_pipeline()
        self.run_pipeline()
        prom = (self.state / "metrics.prom").read_text()
        self.assertIn("# TYPE selfheal_runs_total counter", prom)
        self.assertIn('selfheal_runs_total{status="ok"} 2', prom)
        self.assertIn("selfheal_last_run_rows_loaded 20", prom)


class TestLock(Base):
    def test_second_run_is_skipped_while_locked(self):
        self.write(HDR + "\n".join(GOOD))
        lock = RunLock(self.state / "run.lock")
        self.assertTrue(lock.acquire())
        res = self.run_pipeline()
        self.assertTrue(res.skipped)
        self.assertEqual(res.escalation["reason"], "already_running")
        self.assertFalse(self.db.exists())
        lock.release()
        self.assertTrue(self.run_pipeline().ok)

    def test_stale_lock_is_reclaimed(self):
        p = self.state / "run.lock"
        self.state.mkdir(parents=True)
        p.write_text("999")
        old = time.time() - 7200
        os.utime(p, (old, old))
        self.assertTrue(RunLock(p, ttl=3600).acquire())

    def test_lock_released_after_failure(self):
        res = self.run_pipeline()  # missing source -> escalation
        self.assertFalse(res.ok)
        self.assertFalse((self.state / "run.lock").exists())


class TestBreaker(Base):
    def test_opens_after_threshold_then_resets(self):
        h = Healer(self.state, breaker_threshold=2)
        self.assertFalse(h.run(self.ctx()).ok)
        self.assertFalse(h.run(self.ctx()).ok)
        third = h.run(self.ctx())
        self.assertTrue(third.skipped)
        self.assertEqual(third.escalation["reason"], "circuit_open")

        self.write(HDR + "\n".join(GOOD))
        self.assertTrue(h.run(self.ctx()).skipped)  # still open even though data is fine now
        h.breaker.reset()
        self.assertTrue(h.run(self.ctx()).ok)
        self.assertEqual(h.breaker.state()["consecutive_failures"], 0)

    def test_success_resets_failure_count(self):
        h = Healer(self.state, breaker_threshold=2)
        h.run(self.ctx())
        self.write(HDR + "\n".join(GOOD))
        h.run(self.ctx())
        self.assertEqual(h.breaker.state()["consecutive_failures"], 0)

    def test_human_stop_does_not_count_as_failure(self):
        self.write(HDR + "\n".join(GOOD))
        self.state.mkdir(parents=True)
        (self.state / "STOP").write_text("")
        h = Healer(self.state, breaker_threshold=1)
        h.run(self.ctx())
        self.assertFalse(h.breaker.is_open())


class _Hook(BaseHTTPRequestHandler):
    received = []

    def do_POST(self):
        _Hook.received.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
        self.send_response(204)
        self.end_headers()

    def log_message(self, *a):
        pass


class TestAlerts(Base):
    def test_webhook_receives_escalation(self):
        _Hook.received = []
        srv = HTTPServer(("127.0.0.1", 0), _Hook)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            n = WebhookNotifier(f"http://127.0.0.1:{srv.server_port}/hook")
            self.run_pipeline(Healer(self.state, notifier=n))  # missing source -> escalate
        finally:
            srv.shutdown()
            srv.server_close()
        events = [e["event"] for e in _Hook.received]
        self.assertIn("escalation", events)
        self.assertEqual(_Hook.received[0]["reason"], "no_applicable_fix")

    def test_dead_webhook_does_not_break_run(self):
        self.write(HDR + "\n".join(GOOD))
        n = WebhookNotifier("http://127.0.0.1:9/nope", timeout=0.2)
        res = self.run_pipeline(Healer(self.state, notifier=n))
        self.assertTrue(res.ok)

    def test_dead_webhook_on_escalation_is_logged_not_raised(self):
        n = WebhookNotifier("http://127.0.0.1:9/nope", timeout=0.2)
        res = self.run_pipeline(Healer(self.state, notifier=n))
        self.assertFalse(res.ok)
        self.assertIn("notify_failed", (self.state / "trace.jsonl").read_text())

    def test_plain_http_to_remote_host_rejected(self):
        with self.assertRaises(ValueError):
            WebhookNotifier("http://example.com/hook")


class TestConfigAndCli(Base):
    def cfg(self, body):
        p = self.dir / "pipeline.toml"
        p.write_text(body, encoding="utf-8")
        return str(p)

    BASE = '[source]\npath="in.csv"\n[target]\ndb="w.db"\n'

    def run_cli(self, *argv):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = cli.main(list(argv))
        return code, out.getvalue(), err.getvalue()

    def test_defaults_and_relative_paths(self):
        s = config.load(self.cfg(self.BASE))
        self.assertEqual(s.source, self.dir.resolve() / "in.csv")
        self.assertEqual((s.max_steps, s.budget, s.breaker_threshold), (12, 20, 3))

    def test_unknown_key_and_bad_values_rejected(self):
        for body in (self.BASE + "[guardrails]\nmax_stepz=3\n",
                     self.BASE + "[guardrails]\nmax_reject_ratio=2\n",
                     self.BASE + "[guardrails]\nbudget=0\n",
                     self.BASE + "[nope]\nx=1\n",
                     '[source]\npath="in.csv"\n'):
            with self.assertRaises(config.ConfigError, msg=body):
                config.load(self.cfg(body))

    def test_env_overrides_webhook(self):
        os.environ["SELFHEAL_WEBHOOK_URL"] = "https://hooks.example.com/x"
        try:
            self.assertEqual(config.load(self.cfg(self.BASE)).webhook_url, "https://hooks.example.com/x")
        finally:
            del os.environ["SELFHEAL_WEBHOOK_URL"]

    def test_exit_codes(self):
        cfg = self.cfg(self.BASE + "[breaker]\nthreshold=1\n")
        self.assertEqual(self.run_cli("-c", cfg, "run")[0], cli.ESCALATED)  # no source
        self.assertEqual(self.run_cli("-c", cfg, "run")[0], cli.SKIPPED)    # breaker open
        self.assertEqual(self.run_cli("-c", cfg, "reset-breaker")[0], cli.OK)
        self.write(HDR + "\n".join(GOOD))
        code, out, _ = self.run_cli("-c", cfg, "run", "--json")
        self.assertEqual(code, cli.OK)
        self.assertEqual(json.loads(out)["loaded"], 20)
        self.src.unlink()
        self.assertEqual(self.run_cli("-c", cfg, "run")[0], cli.DEGRADED)   # last-good snapshot
        self.assertEqual(self.run_cli("-c", str(self.dir / "missing.toml"), "run")[0], cli.CONFIG_ERROR)

    def test_status_and_verify_audit(self):
        cfg = self.cfg(self.BASE)
        self.write(HDR + "\n".join(GOOD))
        self.run_cli("-c", cfg, "run")
        code, out, _ = self.run_cli("-c", cfg, "status")
        self.assertEqual(code, cli.OK)
        self.assertIn("audit chain     : valid", out)
        log = self.dir / "state" / "audit.log"
        log.write_text(log.read_text().replace('"ok"', '"OK"', 1))
        self.assertEqual(self.run_cli("-c", cfg, "verify-audit")[0], cli.ESCALATED)


if __name__ == "__main__":
    unittest.main()
