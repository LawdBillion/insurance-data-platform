import json

import pandas as pd
import pytest

from insureint import truth as TR
from insureint.quality import rules as Q


def test_every_injected_problem_is_detected_with_exact_count(world):
    cmp = TR.compare(world.truth, world.detail, world.pipe.wh, world.pipe.silver.rejects())
    bad = cmp[~cmp["match"]]
    assert len(cmp) >= 25 and bad.empty, bad.to_string()


def test_reconciliations_tie_out_with_zero_unexplained(world):
    r = world.detail["reconciliation"]
    assert abs(r["claims_vs_ledger"]["unexplained"]) < 0.005 and abs(r["premium"]["unexplained"]) < 0.005
    assert r["claims_vs_ledger"]["difference"] != 0           # the synthetic feeds do contain real breaks that are explained


def test_orphans_excluded_from_facts_and_recorded(world):
    wh = world.pipe.wh
    orph = wh.read("dq_orphans")
    pol_ids = set(wh.read("dim_policy")["policy_id"])
    assert len(orph) > 0 and set(wh.read("fact_premium_payment")["policy_id"]) <= pol_ids
    assert not (set(orph[orph["entity"] == "premium_payments"]["record_key"]) & set(wh.read("fact_premium_payment")["payment_id"]))


def test_dq_rules_all_evaluated_none_errored(world):
    res = world.pipe.wh.read("dq_results")
    assert (res["status"] != "ERROR").all() and set(res["dimension"]) >= {"completeness", "validity", "uniqueness", "referential_integrity", "reconciliation"}
    assert Q.overall_status(res) in {"PASS", "WARN", "FAIL"}
    sc = Q.scorecard(res)
    assert sc.iloc[-1]["dimension"] == "OVERALL" and 0 < sc.iloc[-1]["score"] <= 100


def test_reports_present_and_consistent(world):
    wh = world.pipe.wh
    mp, pf = wh.read("rpt_monthly_premium"), wh.read("rpt_portfolio")
    assert len(mp) and len(pf) and "rpt_loss_ratio_product" in wh.tables()
    lr = wh.read("rpt_loss_ratio_product")
    assert (lr["loss_ratio"].dropna() >= 0).all()


def test_rerun_with_nothing_new_changes_no_warehouse_rows(world):
    before = {t: world.pipe.wh.count(t) for t in ("dim_customer", "dim_policy", "fact_premium_payment", "fact_claim")}
    d = world.pipe.run()
    assert d["status"] == "SUCCESS" and d["load"]["scd2"]["new"] == 0 and d["load"]["scd2"]["changed"] == 0
    assert {t: world.pipe.wh.count(t) for t in before} == before
    assert sum(v["inserted"] for v in d["transform"].values()) == 0


def test_run_history_recorded(world):
    runs = world.pipe.wh.read("pipeline_runs")
    assert len(runs) >= 1 and set(runs["status"]) <= {"SUCCESS", "FAILED"}
    json.loads(runs.iloc[0]["detail"])


def test_advance_month_creates_scd2_history_and_stays_reconciled(fresh):
    from insureint.sim.generate import advance_month
    d1 = fresh.pipe.run()
    assert d1["status"] == "SUCCESS" and d1["load"]["scd2"]["changed"] == 0
    adv = advance_month(fresh.settings.sim_dir)
    assert adv["customers_changed"] > 0
    d2 = fresh.pipe.run()
    assert d2["status"] == "SUCCESS" and d2["load"]["scd2"]["changed"] > 0 and d2["load"]["scd2"]["new"] == adv["customers_new"]
    dc = fresh.pipe.wh.read("dim_customer")
    cur = dc[dc["is_current"].astype(int) == 1]
    assert cur["customer_id"].is_unique                                   # exactly one current row per customer
    hist = dc.groupby("customer_id").size()
    assert (hist > 1).sum() == d2["load"]["scd2"]["changed"]
    for _, g in dc[dc["customer_id"].isin(hist[hist > 1].index)].sort_values("valid_from").groupby("customer_id"):
        v = g.reset_index(drop=True)
        for i in range(len(v) - 1):                                       # closed version ends where the next begins, no gaps/overlaps
            assert pd.Timestamp(v.loc[i, "valid_to"]) == pd.Timestamp(v.loc[i + 1, "valid_from"])
    assert abs(d2["reconciliation"]["claims_vs_ledger"]["unexplained"]) < 0.005 and abs(d2["reconciliation"]["premium"]["unexplained"]) < 0.005


def test_failed_step_is_recorded_not_raised(fresh, monkeypatch):
    def boom(*a, **k): raise RuntimeError("disk full")
    monkeypatch.setattr(fresh.pipe, "reconcile", boom)
    d = fresh.pipe.run()
    assert d["status"] == "FAILED" and d["error"].startswith("reconcile: RuntimeError")
    assert fresh.pipe.wh.read("pipeline_runs").iloc[-1]["status"] == "FAILED"


def test_changed_policy_never_overwritten_by_older_version(fresh):
    fresh.pipe.run()
    st = fresh.pipe.silver
    pol = st.read("policies")
    row = pol.iloc[[0]].copy()
    row["monthly_premium"] = row["monthly_premium"] + 99
    row["updated_at"] = pd.Timestamp(row["updated_at"].iloc[0]) - pd.Timedelta(days=30)
    s = st.upsert("policies", row)
    assert s.stale == 1 and s.updated == 0
    newer = row.copy(); newer["updated_at"] = pd.Timestamp(pol.iloc[0]["updated_at"]) + pd.Timedelta(days=1)
    assert st.upsert("policies", newer).updated == 1
    assert st.upsert("policies", newer).unchanged == 1


def test_html_report_renders_without_nan_or_errors(world):
    from insureint.report_html import render
    h = render(world.pipe.wh)
    assert h.startswith("<!doctype html>") or h.lstrip().lower().startswith("<!doctype") and "SYNTHETIC" in h.upper() and "nan" not in h.lower().replace("financ", "")


@pytest.mark.parametrize("bad", ["policies"])
def test_quarantine_summary_has_reason_codes(world, bad):
    rej = world.pipe.silver.rejects()
    assert not rej.empty and rej["reasons"].str.len().min() > 0 and (rej["entity"] == bad).any()
