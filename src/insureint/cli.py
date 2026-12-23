"""`ins` command line.

  ins generate         create the simulated source systems (day 0) + ground-truth manifest
  ins source-api       run the simulated REST API (customers, brokers, risk assessments) with optional fault injection
  ins run              one pipeline run: ingest -> silver -> warehouse -> reconcile -> reports -> data quality
  ins advance-month    simulate a month of source activity (then `ins run` again to see incremental processing + SCD2)
  ins recon | report | dq | quarantine | runs | sql | status
  ins demo             self-contained walkthrough, including injected-vs-detected
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date
from pathlib import Path

import pandas as pd

from insureint import truth as TR
from insureint.config import Settings
from insureint.pipeline import Pipeline
from insureint.quality import rules as Q
from insureint.report_html import render
from insureint.sim.api import make_server, start_background
from insureint.sim.generate import advance_month, generate
from insureint.transform.silver import SilverStore
from insureint.warehouse.db import Warehouse

ROOT = Path(__file__).resolve().parents[2]


def _show(df: pd.DataFrame, n: int = 40) -> None:
    print(df.head(n).to_string(index=False) if len(df) else "(none)")


def cmd_generate(a, s: Settings) -> None:
    t = generate(s.sim_dir, a.customers, a.seed, date.fromisoformat(a.as_of) if a.as_of else None)
    print(f"generated sources under {s.sim_dir} (as-of {t['_meta']['as_of']}); injected problems recorded in {s.sim_dir / 'ground_truth.json'}")


def cmd_source_api(a, s: Settings) -> None:
    srv = make_server(s.sim_dir / "api_store.db", s.api_key, a.host, a.port, a.fail_every, a.rate_limit_every)
    print(f"source API on http://{a.host}:{srv.server_address[1]}  (X-API-Key required; fail_every={a.fail_every}, rate_limit_every={a.rate_limit_every})")
    srv.serve_forever()


def cmd_run(a, s: Settings) -> None:
    d = Pipeline(s).run(as_of=a.as_of)
    print(json.dumps({k: d[k] for k in ("run_id", "status", "seconds", "as_of") if k in d}))
    if d["status"] != "SUCCESS":
        print(d.get("error"))
        sys.exit(1)
    print("ingested :", {e: v["records"] for e, v in d["ingest"].items()})
    print("silver   :", {e: f"in={v['rows_in']} rej={v['rejected']} dup={v['duplicates']} new={v['inserted']} upd={v['updated']} unch={v['unchanged']} stale={v['stale']}" for e, v in d["transform"].items()})
    print("warehouse:", d["load"]["scd2"], "orphans:", d["load"]["orphans"])
    print("recon    : claims-vs-ledger unexplained", d["reconciliation"]["claims_vs_ledger"]["unexplained"], "| premium unexplained", d["reconciliation"]["premium"]["unexplained"])
    print("quality  :", d["data_quality"])


def cmd_advance(a, s: Settings) -> None:
    print(json.dumps(advance_month(s.sim_dir)))


def cmd_recon(a, s: Settings) -> None:
    wh = Warehouse.from_url(s.warehouse_url)
    print("== tie-outs")
    _show(wh.read("recon_summary"), 60)
    for t in ("recon_claims_ledger_exceptions", "recon_claims_policy_exceptions", "recon_premium_exceptions"):
        df = wh.read(t)
        print(f"\n== {t}: {len(df)} rows")
        if len(df):
            print(df["category"].value_counts().to_string())
            if a.detail:
                _show(df, a.limit)


def cmd_report(a, s: Settings) -> None:
    wh = Warehouse.from_url(s.warehouse_url)
    out = Path(a.out or s.exports / "report.html")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(render(wh))
    print(f"wrote {out}")
    for t in ("rpt_loss_ratio_product", "rpt_arrears_ageing", "rpt_broker_commission"):
        if t in wh.tables():
            print(f"\n== {t}")
            _show(wh.read(t), 15)


def cmd_dq(a, s: Settings) -> None:
    wh = Warehouse.from_url(s.warehouse_url)
    allr = wh.read("dq_results")
    if allr.empty:
        sys.exit("no data-quality results yet - run `ins run`")
    last = allr.sort_values("run_at")["run_id"].iloc[-1]
    cur = allr[allr["run_id"] == last]
    print(f"run {last}\n")
    _show(Q.scorecard(cur))
    print("\nrules not passing:")
    _show(cur[cur["status"] != "PASS"].sort_values(["status", "pass_rate"])[["rule_id", "checked", "failed", "pass_rate", "status", "sample"]], 60)
    if a.trend:
        print("\ntrend:")
        _show(Q.trend(allr))
    o = Q.overall_status(cur)
    print(f"\noverall: {o}")
    sys.exit({"PASS": 0, "WARN": 1, "FAIL": 2}[o])


def cmd_quarantine(a, s: Settings) -> None:
    rej = SilverStore(s.silver_dir, s.quarantine_dir).rejects()
    if rej.empty:
        print("(nothing quarantined)")
        return
    rows = [(r.entity, reason) for r in rej.itertuples() for reason in r.reasons.split(",")]
    _show(pd.DataFrame(rows, columns=["entity", "reason"]).value_counts().rename("records").reset_index(), 60)
    if a.detail:
        _show(rej[["entity", "record_key", "reasons", "batch_id"]], a.limit)
    qf = s.quarantine_dir / "files"
    if qf.exists():
        print("\nquarantined FILES:", [str(p.relative_to(qf)) for p in qf.rglob("*.reason.txt")])


def cmd_runs(a, s: Settings) -> None:
    r = Warehouse.from_url(s.warehouse_url).read("pipeline_runs").sort_values("started_at")
    _show(r[["run_id", "status", "as_of", "seconds"]])


def cmd_sql(a, s: Settings) -> None:
    for name, df in Warehouse.from_url(s.warehouse_url).run_sql_file(Path(a.file or ROOT / "sql" / "analytics.sql")):
        print(f"\n== {name}")
        _show(df, 25)


def cmd_status(a, s: Settings) -> None:
    wh = Warehouse.from_url(s.warehouse_url)
    print(json.dumps({t: wh.count(t) for t in wh.tables()}, indent=1))


def cmd_demo(a, s: Settings) -> None:
    import shutil
    if s.data_dir.exists() and a.fresh:
        shutil.rmtree(s.data_dir)
    print(f"1. generate {a.customers} customers of SYNTHETIC source data with injected problems")
    t = generate(s.sim_dir, a.customers, a.seed, date.fromisoformat(a.as_of) if a.as_of else None)
    srv, url = start_background(s.sim_dir / "api_store.db", s.api_key, fail_every=11, rate_limit_every=17)
    s = Settings(data_dir=s.data_dir, api_url=url, api_key=s.api_key, warehouse_url_override=s.warehouse_url_override)
    print(f"2. source API started at {url} (fails every 11th request, rate-limits every 17th); run the pipeline")
    p = Pipeline(s)
    d = p.run()
    if d["status"] != "SUCCESS":
        sys.exit(d.get("error"))
    ing = d["ingest"]
    print("   ingested:", {e: v["records"] for e, v in ing.items()}, "| API retries:", sum(v["api_retries"] for v in ing.values()))
    print("\n3. injected problems vs what the pipeline surfaced")
    cmp = TR.compare(t, d, p.wh, p.silver.rejects())
    _show(cmp[["entity", "problem", "injected", "detected", "match", "surfaced_in"]], 60)
    print(f"   {int(cmp['match'].sum())}/{len(cmp)} problem types detected with exactly the injected count")
    print("\n4. reconciliation tie-outs (unexplained must be 0)")
    print("   claims vs ledger:", {k: v for k, v in d["reconciliation"]["claims_vs_ledger"].items() if k != "by_category"})
    print("   premium         :", {k: v for k, v in d["reconciliation"]["premium"].items() if k in ("expected_total", "received_total_known_policies", "difference", "unexplained", "arrears_total", "overpaid_total")})
    print("\n5. data quality:", d["data_quality"])
    print("\n6. advance one month of source activity, run again (incremental)")
    print("  ", advance_month(s.sim_dir))
    d2 = p.run()
    print("   ingested:", {e: v["records"] for e, v in d2["ingest"].items()})
    print("   customers SCD2:", d2["load"]["scd2"], "| unexplained recon:", d2["reconciliation"]["claims_vs_ledger"]["unexplained"], d2["reconciliation"]["premium"]["unexplained"])
    print("   data quality:", d2["data_quality"])
    out = s.exports / "report.html"
    out.write_text(render(p.wh))
    print(f"\n7. report written: {out}")
    srv.shutdown()


def main(argv: list[str] | None = None) -> None:
    import logging
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(name)s: %(message)s")
    p = argparse.ArgumentParser(prog="ins", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--data-dir")
    sub = p.add_subparsers(dest="cmd", required=True)
    x = sub.add_parser("generate"); x.add_argument("--customers", type=int, default=1000); x.add_argument("--seed", type=int, default=42)
    x.add_argument("--as-of"); x.set_defaults(fn=cmd_generate)
    x = sub.add_parser("source-api"); x.add_argument("--host", default="127.0.0.1"); x.add_argument("--port", type=int, default=8002)
    x.add_argument("--fail-every", type=int, default=0); x.add_argument("--rate-limit-every", type=int, default=0); x.set_defaults(fn=cmd_source_api)
    x = sub.add_parser("run"); x.add_argument("--as-of"); x.set_defaults(fn=cmd_run)
    sub.add_parser("advance-month").set_defaults(fn=cmd_advance)
    x = sub.add_parser("recon"); x.add_argument("--detail", action="store_true"); x.add_argument("--limit", type=int, default=15); x.set_defaults(fn=cmd_recon)
    x = sub.add_parser("report"); x.add_argument("--out"); x.set_defaults(fn=cmd_report)
    x = sub.add_parser("dq"); x.add_argument("--trend", action="store_true"); x.set_defaults(fn=cmd_dq)
    x = sub.add_parser("quarantine"); x.add_argument("--detail", action="store_true"); x.add_argument("--limit", type=int, default=20); x.set_defaults(fn=cmd_quarantine)
    sub.add_parser("runs").set_defaults(fn=cmd_runs)
    x = sub.add_parser("sql"); x.add_argument("--file"); x.set_defaults(fn=cmd_sql)
    sub.add_parser("status").set_defaults(fn=cmd_status)
    x = sub.add_parser("demo"); x.add_argument("--customers", type=int, default=1000); x.add_argument("--seed", type=int, default=42)
    x.add_argument("--as-of"); x.add_argument("--fresh", action="store_true"); x.set_defaults(fn=cmd_demo)
    a = p.parse_args(argv)
    s = Settings(data_dir=Path(a.data_dir)) if a.data_dir else Settings()
    a.fn(a, s)


if __name__ == "__main__":
    main()
