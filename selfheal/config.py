"""Strict, validated TOML configuration. Unknown keys are errors (typos should
not silently fall back to defaults). Secrets come from the environment."""
from __future__ import annotations

import os
import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

ALLOWED = {
    "source": {"path"},
    "target": {"db"},
    "state": {"dir"},
    "guardrails": {"max_reject_ratio", "max_steps", "budget"},
    "breaker": {"threshold"},
    "lock": {"ttl_seconds"},
    "alerts": {"webhook_url"},  # prefer env SELFHEAL_WEBHOOK_URL: URLs often embed secrets
}


class ConfigError(ValueError):
    pass


@dataclass
class Settings:
    source: Path
    db: Path
    state_dir: Path
    max_reject_ratio: float = 0.3
    max_steps: int = 12
    budget: int = 20
    breaker_threshold: int = 3
    lock_ttl: int = 3600
    webhook_url: Optional[str] = None


def load(path) -> Settings:
    path = Path(path)
    try:
        raw = tomllib.loads(path.read_text(encoding="utf-8"))
    except OSError as e:
        raise ConfigError(f"cannot read {path}: {e.strerror}")
    except tomllib.TOMLDecodeError as e:
        raise ConfigError(f"invalid TOML in {path}: {e}")

    for section, body in raw.items():
        if section not in ALLOWED or not isinstance(body, dict):
            raise ConfigError(f"unknown section [{section}]")
        extra = set(body) - ALLOWED[section]
        if extra:
            raise ConfigError(f"unknown key(s) in [{section}]: {', '.join(sorted(extra))}")

    def get(section, key, default=None, required=False):
        if key in raw.get(section, {}):
            return raw[section][key]
        if required:
            raise ConfigError(f"missing required [{section}] {key}")
        return default

    base = path.resolve().parent  # relative paths are relative to the config file
    s = Settings(
        source=base / get("source", "path", required=True),
        db=base / get("target", "db", required=True),
        state_dir=base / get("state", "dir", "state"),
        max_reject_ratio=get("guardrails", "max_reject_ratio", 0.3),
        max_steps=get("guardrails", "max_steps", 12),
        budget=get("guardrails", "budget", 20),
        breaker_threshold=get("breaker", "threshold", 3),
        lock_ttl=get("lock", "ttl_seconds", 3600),
        webhook_url=os.environ.get("SELFHEAL_WEBHOOK_URL") or get("alerts", "webhook_url") or None,
    )
    if not (isinstance(s.max_reject_ratio, (int, float)) and 0 <= s.max_reject_ratio <= 1):
        raise ConfigError("guardrails.max_reject_ratio must be between 0 and 1")
    for name in ("max_steps", "budget", "breaker_threshold", "lock_ttl"):
        v = getattr(s, name)
        if not isinstance(v, int) or isinstance(v, bool) or v < 1:
            raise ConfigError(f"{name} must be a positive integer")
    return s
