"""Single-writer JSON state (API watermarks, processed-file hashes). In Azure this would be a control table."""

from __future__ import annotations

import json
from pathlib import Path


class State:
    def __init__(self, path: Path):
        self.path = Path(path)
        self.d: dict = {}
        if self.path.exists():
            try:
                self.d = json.loads(self.path.read_text())
            except ValueError as e:     # refuse to continue: silently resetting watermarks would re-ingest or skip data
                raise RuntimeError(f"corrupt state file {self.path}") from e

    def get(self, *keys, default=None):
        cur = self.d
        for k in keys:
            if not isinstance(cur, dict) or k not in cur:
                return default
            cur = cur[k]
        return cur

    def set(self, *keys_and_value) -> None:
        *keys, value = keys_and_value
        cur = self.d
        for k in keys[:-1]:
            cur = cur.setdefault(k, {})
        cur[keys[-1]] = value

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.d, indent=1, sort_keys=True))
        tmp.replace(self.path)
