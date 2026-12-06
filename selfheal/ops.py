"""Operational plumbing: atomic writes, PII redaction, single-run lock,
circuit breaker, Prometheus-style metrics, and alert notifiers."""
from __future__ import annotations

import json
import os
import re
import time
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Optional

EMAIL = re.compile(r"[^@\s\"',]+@[^@\s\"',]+\.[^@\s\"',]+")


def redact(text: str) -> str:
    return EMAIL.sub("<email>", text)


def atomic_write(path: Path, text: str) -> None:
    """Write-then-rename so a crash never leaves a half-written state file."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


class RunLock:
    """One run at a time per state dir. A lock older than `ttl` seconds is
    treated as left behind by a crashed run and reclaimed."""

    def __init__(self, path: Path, ttl: int = 3600):
        self.path, self.ttl = Path(path), ttl

    def acquire(self) -> bool:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        for _ in range(2):
            try:
                fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            except FileExistsError:
                try:
                    if time.time() - self.path.stat().st_mtime <= self.ttl:
                        return False
                    self.path.unlink()  # stale: reclaim and retry once
                except FileNotFoundError:
                    pass
                continue
            with os.fdopen(fd, "w") as f:
                f.write(str(os.getpid()))
            return True
        return False

    def release(self) -> None:
        try:
            self.path.unlink()
        except FileNotFoundError:
            pass


class CircuitBreaker:
    """After `threshold` consecutive failed runs, auto-healing stops until a
    human resets it: repeated failure means the playbook is not enough."""

    def __init__(self, path: Path, threshold: int = 3):
        self.path, self.threshold = Path(path), threshold

    def state(self) -> dict:
        if self.path.exists():
            return json.loads(self.path.read_text(encoding="utf-8"))
        return {"consecutive_failures": 0, "open": False}

    def is_open(self) -> bool:
        return self.state()["open"]

    def record(self, success: bool) -> None:
        s = self.state()
        s["consecutive_failures"] = 0 if success else s["consecutive_failures"] + 1
        s["open"] = s["consecutive_failures"] >= self.threshold
        atomic_write(self.path, json.dumps(s))

    def reset(self) -> None:
        atomic_write(self.path, json.dumps({"consecutive_failures": 0, "open": False}))


class Metrics:
    """Counters and gauges persisted across runs and exported as a Prometheus
    textfile (point node_exporter's textfile collector at metrics.prom)."""

    PREFIX = "selfheal_"

    def __init__(self, state_dir: Path):
        self.dir = Path(state_dir)
        p = self.dir / "metrics.json"
        self.data = json.loads(p.read_text(encoding="utf-8")) if p.exists() else {"c": {}, "g": {}}

    @staticmethod
    def _key(name: str, labels: Optional[dict]) -> str:
        if not labels:
            return name
        inner = ",".join(f'{k}="{v}"' for k, v in sorted(labels.items()))
        return f"{name}{{{inner}}}"

    def inc(self, name: str, labels: Optional[dict] = None, by: float = 1) -> None:
        k = self._key(name, labels)
        self.data["c"][k] = self.data["c"].get(k, 0) + by

    def set(self, name: str, value: float) -> None:
        self.data["g"][name] = value

    def save(self) -> None:
        atomic_write(self.dir / "metrics.json", json.dumps(self.data, indent=1))
        lines = []
        for kind, ptype in (("c", "counter"), ("g", "gauge")):
            seen = set()
            for key in sorted(self.data[kind]):
                base = key.split("{")[0]
                if base not in seen:
                    lines.append(f"# TYPE {self.PREFIX}{base} {ptype}")
                    seen.add(base)
                lines.append(f"{self.PREFIX}{key} {self.data[kind][key]}")
        atomic_write(self.dir / "metrics.prom", "\n".join(lines) + "\n")


class NullNotifier:
    def send(self, event: dict) -> None:
        pass


class WebhookNotifier:
    """POSTs a JSON event. https only (http allowed for localhost, for tests).
    Delivery failures are the caller's to swallow: alerting must never break a run."""

    def __init__(self, url: str, timeout: float = 5.0):
        u = urllib.parse.urlparse(url)
        local = u.hostname in ("localhost", "127.0.0.1", "::1")
        if u.scheme != "https" and not (u.scheme == "http" and local):
            raise ValueError("webhook must be https (http allowed only for localhost)")
        self.url, self.timeout = url, timeout

    def send(self, event: dict) -> None:
        body = redact(json.dumps(event, default=str)).encode()
        req = urllib.request.Request(self.url, data=body, method="POST",
                                     headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=self.timeout):  # noqa: S310 (scheme checked above)
            pass
