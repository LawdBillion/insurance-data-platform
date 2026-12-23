"""Raw zone: data exactly as received, immutable, auditable.

raw/<entity>/batch_id=<id>/{data.jsonl | original file, _manifest.json (counts, sha256, watermarks), _PROCESSED}
A batch is built in a temp directory and published with one atomic rename. `_PROCESSED` is written only after silver has
absorbed the batch, so a crash between "landed" and "processed" is recovered by simply re-running (batches are replayed).
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with Path(path).open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


@dataclass
class Batch:
    entity: str
    path: Path
    manifest: dict

    @property
    def batch_id(self) -> str: return self.manifest["batch_id"]
    @property
    def fmt(self) -> str: return self.manifest["format"]
    @property
    def file(self) -> Path: return self.path / self.manifest["files"][0]["name"]


class RawLanding:
    def __init__(self, raw_dir: Path):
        self.raw_dir = Path(raw_dir)

    def _commit(self, entity: str, tmp: Path, manifest: dict) -> Batch:
        for f in manifest["files"]:
            f["bytes"] = (tmp / f["name"]).stat().st_size
            f["sha256"] = sha256_file(tmp / f["name"])
        (tmp / "_manifest.json").write_text(json.dumps(manifest, indent=1))
        final = self.raw_dir / entity / f"batch_id={manifest['batch_id']}"
        final.parent.mkdir(parents=True, exist_ok=True)
        os.replace(tmp, final)
        return Batch(entity, final, manifest)

    @staticmethod
    def _id(now: datetime) -> str:
        return f"{now:%Y%m%dT%H%M%S}_{uuid.uuid4().hex[:6]}"

    def land_records(self, *, source: str, entity: str, records: Iterable[dict], watermark_field: str | None = None,
                     watermark_from: str | None = None, requests: int = 0, retries: int = 0) -> Batch | None:
        now = datetime.now(UTC)
        bid = self._id(now)
        tmp = self.raw_dir / entity / "_tmp" / bid
        tmp.mkdir(parents=True)
        n, wm = 0, None
        try:
            with (tmp / "data.jsonl").open("w", encoding="utf-8") as fh:
                for rec in records:
                    fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
                    n += 1
                    v = rec.get(watermark_field) if watermark_field else None
                    if isinstance(v, str) and (wm is None or v > wm):
                        wm = v
        except BaseException:
            shutil.rmtree(tmp, ignore_errors=True)
            raise
        if n == 0:
            shutil.rmtree(tmp, ignore_errors=True)
            return None
        mf = {"source": source, "entity": entity, "batch_id": bid, "format": "jsonl", "ingested_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
              "record_count": n, "watermark_from": watermark_from, "watermark_to": wm, "api_requests": requests, "api_retries": retries,
              "files": [{"name": "data.jsonl"}]}
        return self._commit(entity, tmp, mf)

    def land_file(self, *, source: str, entity: str, file_path: Path, fmt: str, record_count: int) -> Batch:
        now = datetime.now(UTC)
        bid = self._id(now)
        tmp = self.raw_dir / entity / "_tmp" / bid
        tmp.mkdir(parents=True)
        shutil.copyfile(file_path, tmp / Path(file_path).name)
        mf = {"source": source, "entity": entity, "batch_id": bid, "format": fmt, "ingested_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
              "record_count": record_count, "origin_file": Path(file_path).name, "files": [{"name": Path(file_path).name}]}
        return self._commit(entity, tmp, mf)

    def pending(self, entity: str) -> list[Batch]:
        out = []
        for mf in (self.raw_dir / entity).glob("batch_id=*/_manifest.json"):
            if not (mf.parent / "_PROCESSED").exists():
                out.append(Batch(entity, mf.parent, json.loads(mf.read_text())))
        return sorted(out, key=lambda b: (b.manifest["ingested_at"], b.batch_id))

    def all_batches(self, entity: str) -> list[Batch]:
        return sorted((Batch(entity, m.parent, json.loads(m.read_text())) for m in (self.raw_dir / entity).glob("batch_id=*/_manifest.json")),
                      key=lambda b: (b.manifest["ingested_at"], b.batch_id))

    @staticmethod
    def mark_processed(batch: Batch, run_id: str) -> None:
        (batch.path / "_PROCESSED").write_text(run_id)

    @staticmethod
    def load_frame(batch: Batch) -> pd.DataFrame:
        """Raw values, nothing interpreted (everything is a string/object). Bad JSON lines are returned as `_bad_line` rows."""
        if batch.fmt == "csv":
            df = pd.read_csv(batch.file, dtype=str, keep_default_na=False, na_values=[""], encoding="utf-8")
        else:
            rows = []
            with batch.file.open(encoding="utf-8") as fh:
                for i, line in enumerate(fh):
                    if not line.strip():
                        continue
                    try:
                        obj = json.loads(line)
                        rows.append(obj if isinstance(obj, dict) else {"_bad_line": line.strip()[:500]})
                    except ValueError:
                        rows.append({"_bad_line": line.strip()[:500]})
            df = pd.DataFrame(rows)
        df["_batch_id"] = batch.batch_id
        return df
