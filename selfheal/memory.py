"""Persistent memory: episodic (incidents), procedural (which fix worked),
and known-good *structural* config per source (encoding, column map).

Data-policy flags (coerce / dedupe / quarantine) are deliberately NOT
remembered: they re-trigger an incident every run so quality drift stays visible."""
from __future__ import annotations

import json
from pathlib import Path


class Memory:
    def __init__(self, path: Path):
        self.path = Path(path)
        self.data = {"hits": {}, "configs": {}, "incidents": []}
        if self.path.exists():
            self.data.update(json.loads(self.path.read_text(encoding="utf-8")))

    def preferred(self, stage: str, kind: str) -> list:
        hits = self.data["hits"].get(f"{stage}:{kind}", {})
        return sorted(hits, key=hits.get, reverse=True)

    def record_success(self, stage: str, kind: str, fix: str) -> None:
        h = self.data["hits"].setdefault(f"{stage}:{kind}", {})
        h[fix] = h.get(fix, 0) + 1

    def remember_incident(self, entry: dict) -> None:
        self.data["incidents"] = (self.data["incidents"] + [entry])[-50:]

    def config_for(self, source: str) -> dict:
        return self.data["configs"].get(source, {})

    def save_config(self, source: str, cfg: dict) -> None:
        self.data["configs"][source] = cfg

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text(json.dumps(self.data, indent=1), encoding="utf-8")
