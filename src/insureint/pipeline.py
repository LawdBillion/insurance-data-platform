"""Orchestration: ingest -> standardise/validate (silver) -> warehouse load -> reconciliation -> financial reports -> data-quality.

A run is incremental: API sources resume from their watermark, file sources skip files already seen (by SHA-256), and only raw
batches not yet marked `_PROCESSED` are transformed. Every step is idempotent, so a failed run is simply re-run: batches that
did not finish are replayed from the immutable raw zone. A failed STEP stops the run and is recorded in `pipeline_runs`.
"""

from __future__ import annotations

import json
import logging
import time
import uuid
from datetime import UTC, date, datetime
from pathlib import Path

import httpx
import pandas as pd

from insureint.config import Settings
from insureint.constants import SOURCES
from insureint.ingestion.landing import RawLanding
from insureint.ingestion.sources import ingest_api, ingest_files
from insureint.ingestion.state import State
from insureint.quality import rules as Q
from insureint.transform import recon as R
from insureint.transform.clean import CLEANERS, KEYS
from insureint.transform.silver import SilverStore
from insureint.warehouse import reports as REP
from insureint.warehouse.db import Warehouse, dq_results, pipeline_runs

log = logging.getLogger(__name__)
ORDER = ["brokers", "customers", "policies", "claims", "premium_payments", "claim_ledger", "risk_assessments"]


def resolve_as_of(settings: Settings, explicit: date | str | None = None) -> date:
    if explicit:
        return explicit if isinstance(explicit, date) else date.fromisoformat(explicit)
    if settings.as_of_override:
        return date.fromisoformat(settings.as_of_override)
    sf = settings.sim_dir / "state.json"
    if sf.exists():
        return date.fromisoformat(json.loads(sf.read_text())["as_of"])
    return date.today()


class Pipeline:
    def __init__(self, settings: Settings, warehouse: Warehouse | None = None, api_client: httpx.Client | None = None):
        self.s = settings
        self.wh = warehouse or Warehouse.from_url(settings.warehouse_url)
        self.landing = RawLanding(settings.raw_dir)
        self.silver = SilverStore(settings.silver_dir, settings.quarantine_dir)
        self.api_client = api_client

    # ------------------------------------------------------------------ steps
    def ingest(self, state: State) -> dict:
        out = {}
        for e in ORDER:
            if SOURCES[e]["kind"] == "api":
                r = ingest_api(self.s, state, self.landing, e, client=self.api_client)
            else:
                r = ingest_files(self.s, state, self.landing, e)
            out[e] = {"batches": r.batches, "records": r.records, "skipped_files": r.skipped_files, "quarantined_files": r.quarantined_files,
                      "api_requests": r.requests, "api_retries": r.retries}
        return out

    def transform(self, run_id: str, as_of: date) -> dict:
        out = {}
        for e in ORDER:
            tot = {"rows_in": 0, "rejected": 0, "duplicates": 0, "accepted": 0, "inserted": 0, "updated": 0, "unchanged": 0, "stale": 0, "fixes": {}}
            for b in self.landing.pending(e):
                df = self.landing.load_frame(b)
                c = CLEANERS[e](df, as_of) if e == "customers" else CLEANERS[e](df)
                assert c.rows_in == len(c.clean) + len(c.rejects) + c.duplicates_dropped, f"row accounting broke for {e} batch {b.batch_id}"
                self.silver.add_rejects(run_id, c.rejects)
                up = self.silver.upsert(e, c.clean)
                self.landing.mark_processed(b, run_id)       # only after silver has absorbed the batch
                tot["rows_in"] += c.rows_in
                tot["rejected"] += len(c.rejects)
                tot["duplicates"] += c.duplicates_dropped
                tot["accepted"] += len(c.clean)
                for k in ("inserted", "updated", "unchanged", "stale"):
                    tot[k] += getattr(up, k)
                for k, v in c.fixes.items():
                    tot["fixes"][k] = tot["fixes"].get(k, 0) + v
            out[e] = tot
        return out

    def silver_frames(self) -> dict[str, pd.DataFrame]:
        return {e: self.silver.read(e) for e in ORDER}

    def reconcile(self, silver: dict, as_of: date) -> dict:
        tol = self.s.recon_tolerance
        cl_exc, cl_tie = R.claims_vs_ledger(silver["claims"], silver["claim_ledger"], tol)
        cp_exc = R.claims_vs_policy(silver["claims"], silver["policies"], tol)
        pr_exc, unpaid, pr_tie = R.premium_recon(silver["policies"], silver["premium_payments"], as_of, tol)
        return {"claims_ledger_exceptions": cl_exc, "claims_ledger_tie": cl_tie, "claims_policy_exceptions": cp_exc,
                "premium_exceptions": pr_exc, "premium_tie": pr_tie, "unpaid": unpaid}

    def write_recon(self, recon: dict) -> None:
        self.wh.write_table("recon_claims_ledger_exceptions", recon["claims_ledger_exceptions"])
        self.wh.write_table("recon_claims_policy_exceptions", recon["claims_policy_exceptions"])
        self.wh.write_table("recon_premium_exceptions", recon["premium_exceptions"])
        rows = [{"reconciliation": "claims_vs_ledger", "metric": k, "value": json.dumps(v) if isinstance(v, dict) else str(v)} for k, v in recon["claims_ledger_tie"].items()]
        rows += [{"reconciliation": "premium", "metric": k, "value": json.dumps(v) if isinstance(v, dict) else str(v)} for k, v in recon["premium_tie"].items()]
        self.wh.write_table("recon_summary", pd.DataFrame(rows))
        exp = self.s.exports
        exp.mkdir(parents=True, exist_ok=True)
        for n in ("claims_ledger_exceptions", "claims_policy_exceptions", "premium_exceptions"):
            recon[n].to_csv(exp / f"recon_{n}.csv", index=False)

    # ------------------------------------------------------------------ run
    def run(self, as_of: date | str | None = None, run_id: str | None = None) -> dict:
        t0 = time.perf_counter()
        started = datetime.now(UTC)
        run_id = run_id or f"{started:%Y%m%dT%H%M%S}_{uuid.uuid4().hex[:4]}"
        as_of = resolve_as_of(self.s, as_of)
        detail: dict = {"run_id": run_id, "as_of": as_of.isoformat()}
        status, step = "SUCCESS", "init"
        try:
            state = State(self.s.state_file)
            step = "ingest"; detail["ingest"] = self.ingest(state)
            step = "transform"; detail["transform"] = self.transform(run_id, as_of)
            silver = self.silver_frames()
            step = "load"
            ls = self.wh.load(silver)
            detail["load"] = {"scd2": {"new": ls.scd_new, "changed": ls.scd_changed, "unchanged": ls.scd_unchanged}, "rows": ls.loaded, "orphans": ls.orphans}
            step = "reconcile"
            recon = self.reconcile(silver, as_of)
            self.write_recon(recon)
            detail["reconciliation"] = {"claims_vs_ledger": recon["claims_ledger_tie"], "premium": recon["premium_tie"],
                                        "claims_vs_policy": recon["claims_policy_exceptions"]["category"].value_counts().to_dict()}
            step = "reports"
            reports = REP.build_reports(self.wh, as_of)
            REP.write_reports(self.wh, reports, self.s.exports)
            detail["reports"] = {k: len(v) for k, v in reports.items()}
            step = "data_quality"
            ctx = Q.Ctx(silver, detail["transform"], recon, as_of)
            res = Q.evaluate(ctx, run_id, pd.Timestamp(started).tz_convert(None))
            self.wh.append(dq_results, res)
            sc = Q.scorecard(res)
            detail["data_quality"] = {"status": Q.overall_status(res), "score": float(sc.iloc[-1]["score"]) if len(sc) else None,
                                      "rules": {k: int(v) for k, v in res["status"].value_counts().items()}}
        except Exception as e:   # noqa: BLE001
            log.exception("pipeline failed in step %s", step)
            status, detail["error"] = "FAILED", f"{step}: {type(e).__name__}: {e}"
        secs = round(time.perf_counter() - t0, 2)
        self.wh.append(pipeline_runs, pd.DataFrame([{"run_id": run_id, "started_at": pd.Timestamp(started).tz_convert(None), "finished_at": pd.Timestamp(datetime.now(UTC)).tz_convert(None),
                                                      "status": status, "as_of": as_of, "seconds": secs, "detail": json.dumps(detail, default=str)}]))
        detail["status"], detail["seconds"] = status, secs
        return detail


__all__ = ["Pipeline", "resolve_as_of", "KEYS", "Path"]
