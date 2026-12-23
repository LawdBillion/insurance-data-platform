"""Ingestion: API change feeds (paginated, retried, watermarked) and file drops (hash-tracked, schema-checked).

Delivery semantics: AT-LEAST-ONCE. The API watermark advances only after the raw batch is committed; the `updated_since`
filter is inclusive so boundary rows are re-delivered and absorbed by the idempotent silver merge. A file is recorded as
processed (by SHA-256) only after it has landed, so a crash never loses a file; a renamed copy of the same bytes is skipped.
"""

from __future__ import annotations

import csv
import json
import logging
import shutil
from dataclasses import dataclass, field
from pathlib import Path

import httpx

from insureint.config import Settings
from insureint.constants import SOURCES
from insureint.ingestion.http_client import CallStats, RetryPolicy, paginate
from insureint.ingestion.landing import RawLanding, sha256_file
from insureint.ingestion.state import State

log = logging.getLogger(__name__)
API_PATH = {"customers": "/v1/customers", "brokers": "/v1/brokers", "risk_assessments": "/v1/risk-assessments"}


@dataclass
class IngestResult:
    entity: str
    batches: int = 0
    records: int = 0
    skipped_files: int = 0
    quarantined_files: list[str] = field(default_factory=list)
    requests: int = 0
    retries: int = 0


def ingest_api(settings: Settings, state: State, landing: RawLanding, entity: str, client: httpx.Client | None = None,
               policy: RetryPolicy | None = None) -> IngestResult:
    res = IngestResult(entity)
    own = client is None
    client = client or httpx.Client(base_url=settings.api_url, timeout=15)
    wm = state.get("watermarks", entity)
    stats = CallStats()
    try:
        def records():
            for page in paginate(client, API_PATH[entity], params={"updated_since": wm} if wm else None, page_size=settings.page_size,
                                 headers={"X-API-Key": settings.api_key}, policy=policy or RetryPolicy(base_delay=0.2, max_delay=2), stats=stats):
                yield from page
        batch = landing.land_records(source=f"api:{API_PATH[entity]}", entity=entity, records=records(), watermark_field="updated_at",
                                     watermark_from=wm, requests=stats.requests, retries=stats.retries)
    finally:
        if own:
            client.close()
    res.requests, res.retries = stats.requests, stats.retries
    if batch is not None:
        res.batches, res.records = 1, batch.manifest["record_count"]
        if batch.manifest["watermark_to"]:
            state.set("watermarks", entity, batch.manifest["watermark_to"])     # only AFTER the batch is committed
            state.save()
    return res


def _check_file(path: Path, entity: str) -> tuple[bool, str, int]:
    """-> (ok, reason, record_count). Verifies the delivery has the columns the contract requires."""
    spec = SOURCES[entity]
    try:
        if spec["format"] == "csv":
            with path.open(newline="", encoding="utf-8") as fh:
                rd = csv.reader(fh)
                header = next(rd, None)
                n = sum(1 for _ in rd)
            if header is None:
                return False, "empty file", 0
            missing = [c for c in spec["required"] if c not in header]
        else:
            n, keys = 0, set()
            with path.open(encoding="utf-8") as fh:
                for line in fh:
                    if line.strip():
                        n += 1
                        if n <= 50:
                            try:
                                o = json.loads(line)
                                keys |= set(o) if isinstance(o, dict) else set()
                            except ValueError:
                                pass
            if n == 0:
                return False, "empty file", 0
            missing = [c for c in spec["required"] if c not in keys]
        return (False, f"missing required columns: {', '.join(missing)}", n) if missing else (True, "", n)
    except (UnicodeDecodeError, OSError, csv.Error) as e:
        return False, f"unreadable: {type(e).__name__}", 0


def ingest_files(settings: Settings, state: State, landing: RawLanding, entity: str) -> IngestResult:
    spec = SOURCES[entity]
    res = IngestResult(entity)
    seen = state.get("files", entity, default={}) or {}
    for f in sorted(settings.inbox.glob(spec["glob"]), key=lambda p: (p.stat().st_mtime, p.name)):
        digest = sha256_file(f)
        if digest in seen:
            res.skipped_files += 1
            continue
        ok, why, n = _check_file(f, entity)
        if not ok:
            q = settings.quarantine_dir / "files" / entity
            q.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(f, q / f.name)
            (q / f"{f.name}.reason.txt").write_text(why)
            seen[digest] = {"file": f.name, "status": "QUARANTINED", "reason": why}
            res.quarantined_files.append(f"{f.name}: {why}")
        else:
            landing.land_file(source=f"file:{f.name}", entity=entity, file_path=f, fmt=spec["format"], record_count=n)
            seen[digest] = {"file": f.name, "status": "LANDED", "records": n}
            res.batches += 1
            res.records += n
        state.set("files", entity, seen)
        state.save()
    return res
