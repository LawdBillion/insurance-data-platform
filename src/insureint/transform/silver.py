"""Silver layer: latest clean state per business key, as Parquet (one file per entity), plus the rejects quarantine.

Upsert rules
  versioned entities (have `updated_at`): the row with the greatest updated_at wins; a LATE-ARRIVING OLDER version never
      overwrites a newer one (counted as `stale`); an identical re-delivery is `unchanged`.
  immutable facts (payments, ledger): first delivery wins; re-delivery is `unchanged`.
Writes are atomic (temp file + rename) and idempotent, so replaying a batch after a crash converges to the same state.
Silver is stored as Parquet: at this volume a rewrite per batch is simple and exact.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

from insureint.transform.clean import KEYS, VERSIONED


@dataclass
class UpsertStats:
    inserted: int = 0
    updated: int = 0
    unchanged: int = 0
    stale: int = 0


def _row_hash(df: pd.DataFrame, cols: list[str]) -> list[str]:
    """Stable per-row digest; missing values (None/NaN/NaT) all hash as empty so a parquet round-trip never looks like a change."""
    return [hashlib.sha1("|".join("" if pd.isna(v) else str(v) for v in row).encode()).hexdigest() for row in df[cols].itertuples(index=False)]


class SilverStore:
    def __init__(self, root: Path, quarantine: Path):
        self.root, self.quarantine = Path(root), Path(quarantine)

    def path(self, entity: str) -> Path:
        return self.root / f"{entity}.parquet"

    def read(self, entity: str) -> pd.DataFrame:
        p = self.path(entity)
        return pd.read_parquet(p) if p.exists() else pd.DataFrame()

    def _write(self, p: Path, df: pd.DataFrame) -> None:
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_suffix(".tmp")
        df.to_parquet(tmp, index=False)
        tmp.replace(p)

    def upsert(self, entity: str, new: pd.DataFrame) -> UpsertStats:
        st = UpsertStats()
        if new.empty:
            return st
        key = KEYS[entity]
        cur = self.read(entity)
        if cur.empty:
            self._write(self.path(entity), new.reset_index(drop=True))
            st.inserted = len(new)
            return st
        cols = [c for c in new.columns if c != "updated_at"]
        cur_idx = cur.set_index(key)
        cur_hash = dict(zip(cur[key], _row_hash(cur, cols), strict=True))
        cur_upd = dict(zip(cur[key], cur["updated_at"], strict=True)) if "updated_at" in cur.columns else {}
        keep_new = []
        for r, h in zip(new.itertuples(index=False), _row_hash(new, cols), strict=True):
            k = getattr(r, key)
            if k not in cur_idx.index:
                st.inserted += 1; keep_new.append(True)
            elif h == cur_hash[k]:
                st.unchanged += 1; keep_new.append(False)
            elif entity in VERSIONED and pd.Timestamp(r.updated_at) < pd.Timestamp(cur_upd[k]):
                st.stale += 1; keep_new.append(False)
            elif entity in VERSIONED:
                st.updated += 1; keep_new.append(True)
            else:
                st.unchanged += 1; keep_new.append(False)        # immutable fact: first delivery wins
        take = new[keep_new]
        if len(take):
            merged = pd.concat([cur[~cur[key].isin(take[key])], take], ignore_index=True)
            self._write(self.path(entity), merged.sort_values(key).reset_index(drop=True))
        return st

    # ------------------------------------------------------------------ quarantine
    def add_rejects(self, run_id: str, rej: pd.DataFrame) -> None:
        if rej.empty:
            return
        p = self.quarantine / "rejects.parquet"
        rej = rej.assign(run_id=run_id, rejected_at=pd.Timestamp.now(tz="UTC"))
        if p.exists():
            old = pd.read_parquet(p)
            # replaying the same raw batch must not double-count: replace rows of the same (entity, batch_id, row_no)
            k = lambda d: d["entity"].astype(str) + "|" + d["batch_id"].astype(str) + "|" + d["row_no"].astype(str)  # noqa: E731
            old = old[~k(old).isin(set(k(rej)))]
            rej = pd.concat([old, rej], ignore_index=True)
        self._write(p, rej)

    def rejects(self) -> pd.DataFrame:
        p = self.quarantine / "rejects.parquet"
        return pd.read_parquet(p) if p.exists() else pd.DataFrame(columns=["entity", "batch_id", "row_no", "record_key", "reasons", "raw_json", "run_id", "rejected_at"])
