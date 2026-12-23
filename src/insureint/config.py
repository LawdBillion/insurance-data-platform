"""Environment-driven settings. Thresholds are illustrative, not regulatory or actuarial parameters."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    data_dir: Path = field(default_factory=lambda: Path(os.environ.get("INS_DATA_DIR", "data")))
    api_url: str = field(default_factory=lambda: os.environ.get("SOURCE_API_URL", "http://127.0.0.1:8002"))
    api_key: str = field(default_factory=lambda: os.environ.get("SOURCE_API_KEY", "dev-source-key"))
    warehouse_url_override: str | None = field(default_factory=lambda: os.environ.get("WAREHOUSE_URL"))
    page_size: int = 200
    recon_tolerance: float = 0.01          # ZAR: differences at or below this are treated as rounding
    as_of_override: str | None = field(default_factory=lambda: os.environ.get("INS_AS_OF"))

    @property
    def warehouse_url(self) -> str:
        return self.warehouse_url_override or f"sqlite:///{self.data_dir / 'warehouse.db'}"

    @property
    def sim_dir(self) -> Path: return self.data_dir / "sim"
    @property
    def inbox(self) -> Path: return self.sim_dir / "inbox"
    @property
    def raw_dir(self) -> Path: return self.data_dir / "raw"
    @property
    def silver_dir(self) -> Path: return self.data_dir / "silver"
    @property
    def quarantine_dir(self) -> Path: return self.data_dir / "quarantine"
    @property
    def state_file(self) -> Path: return self.data_dir / "state" / "pipeline_state.json"
    @property
    def exports(self) -> Path: return self.data_dir / "exports"
