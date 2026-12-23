"""Data-quality rules, scorecard and trend.

Each rule reports `checked`, `failed`, a pass rate and a status against two thresholds:
    PASS  pass_rate >= warn_below      WARN  fail_below <= pass_rate < warn_below      FAIL  pass_rate < fail_below
Dimensions: completeness, validity, intake (rejects at ingestion), uniqueness, referential_integrity, consistency, reconciliation,
timeliness. Results are appended to `dq_results` every run, so the scorecard has history (trend).

Thresholds are illustrative. With the injected problem rates of the simulated feeds several rules WARN/FAIL on purpose: that is the
monitoring doing its job, not a bug. Not implemented: volume-anomaly detection (needs weeks of history to be meaningful) and
column-distribution drift.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date

import pandas as pd

from insureint.constants import risk_band

DIMENSIONS = ["completeness", "validity", "intake", "uniqueness", "referential_integrity", "consistency", "reconciliation", "timeliness"]


@dataclass
class Ctx:
    silver: dict[str, pd.DataFrame]
    run_stats: dict[str, dict]            # entity -> {rows_in, rejected, duplicates}
    recon: dict
    as_of: date


@dataclass
class Rule:
    id: str
    entity: str
    dimension: str
    description: str
    fn: Callable[[Ctx], tuple[int, int, list[str]] | None]
    warn_below: float = 0.99
    fail_below: float = 0.95


def _sample(ids, n=5) -> list[str]:
    return [str(x) for x in list(ids)[:n]]


def _ri(child: str, col: str, parent: str, pcol: str, key: str):
    def fn(c: Ctx):
        ch, pa = c.silver[child], c.silver[parent]
        if ch.empty:
            return 0, 0, []
        bad = ch[~ch[col].isin(set(pa[pcol]))]
        return len(ch), len(bad), _sample(bad[key])
    return fn


def _completeness(entity: str, col: str):
    def fn(c: Ctx):
        df = c.silver[entity]
        bad = df[df[col].isna()]
        return len(df), len(bad), _sample(bad[{"customers": "customer_id", "policies": "policy_id"}[entity]])
    return fn


def _valid_after_clean(col: str, raw: str):
    def fn(c: Ctx):
        df = c.silver["customers"]
        has = df[df[raw].notna()]
        bad = has[has[col].isna()]
        return len(has), len(bad), _sample(bad["customer_id"])
    return fn


def _intake(entity: str, field_: str):
    def fn(c: Ctx):
        s = c.run_stats.get(entity)
        if not s or s["rows_in"] == 0:
            return None
        return (s["rows_in"], s["rejected"], []) if field_ == "rejected" else (s["rows_in"] - s["rejected"], s["duplicates"], [])
    return fn


def _approved_le_claimed(c: Ctx):
    cl = c.silver["claims"]
    bad = cl[cl["amount_approved"] > cl["amount_claimed"] + 0.01]
    return len(cl), len(bad), _sample(bad["claim_id"])


def _band_matches(c: Ctx):
    r = c.silver["risk_assessments"]
    bad = r[[risk_band(s) != b for s, b in zip(r["risk_score"], r["risk_band"], strict=True)]]
    return len(r), len(bad), _sample(bad["assessment_id"])


def _recon_ledger(c: Ctx):
    exc = c.recon["claims_ledger_exceptions"]
    return len(c.silver["claims"]), len(exc), _sample(exc["claim_id"])


def _recon_policy(c: Ctx):
    exc = c.recon["claims_policy_exceptions"]
    return len(c.silver["claims"]), int(exc["claim_id"].nunique()), _sample(exc["claim_id"].unique())


def _recon_dups(c: Ctx):
    p = c.silver["premium_payments"]
    succ = int((p["status"] == "SUCCESS").sum())
    return succ, c.recon["premium_tie"]["duplicate_period_payments"], []


def _recon_arrears(c: Ctx):
    t = c.recon["premium_tie"]
    return t["policies_checked"], t["policies_in_arrears"], []


def _fresh(entity: str, col: str, max_age_days: int):
    def fn(c: Ctx):
        df = c.silver[entity]
        if df.empty:
            return 1, 1, ["no data"]
        latest = pd.Timestamp(df[col].max())
        age = (pd.Timestamp(c.as_of) - latest.tz_localize(None) if latest.tzinfo else pd.Timestamp(c.as_of) - latest).days
        return 1, int(age > max_age_days), [f"latest {latest:%Y-%m-%d}, {age} days before as-of"]
    return fn


RULES: list[Rule] = [
    Rule("completeness.customers.province", "customers", "completeness", "customer province present after standardisation", _completeness("customers", "province")),
    Rule("completeness.customers.phone", "customers", "completeness", "customer phone present after standardisation", _completeness("customers", "phone")),
    Rule("validity.customers.email", "customers", "validity", "e-mail syntactically valid (when supplied)", _valid_after_clean("email", "email_raw")),
    Rule("validity.customers.phone", "customers", "validity", "phone standardisable to +27 format (when supplied)", _valid_after_clean("phone", "phone_raw")),
    Rule("validity.customers.province", "customers", "validity", "province recognised (when supplied)", _valid_after_clean("province", "province_raw")),
    *[Rule(f"intake.{e}.reject_rate", e, "intake", f"records accepted at intake ({e}); rejects are quarantined with reasons", _intake(e, "rejected"))
      for e in ("customers", "brokers", "policies", "claims", "premium_payments", "claim_ledger", "risk_assessments")],
    *[Rule(f"uniqueness.{e}.duplicates", e, "uniqueness", f"no duplicate/superseded rows in the delivery ({e})", _intake(e, "duplicates"))
      for e in ("customers", "policies", "claims", "premium_payments")],
    Rule("ri.customers.broker", "customers", "referential_integrity", "customer.broker_id exists in brokers", _ri("customers", "broker_id", "brokers", "broker_id", "customer_id"), 0.999, 0.99),
    Rule("ri.policies.customer", "policies", "referential_integrity", "policy.customer_id exists in customers", _ri("policies", "customer_id", "customers", "customer_id", "policy_id"), 0.999, 0.99),
    Rule("ri.claims.policy", "claims", "referential_integrity", "claim.policy_id exists in policies", _ri("claims", "policy_id", "policies", "policy_id", "claim_id"), 0.999, 0.99),
    Rule("ri.premium_payments.policy", "premium_payments", "referential_integrity", "payment.policy_id exists in policies", _ri("premium_payments", "policy_id", "policies", "policy_id", "payment_id"), 0.999, 0.99),
    Rule("ri.claim_ledger.claim", "claim_ledger", "referential_integrity", "ledger.claim_id exists in claims", _ri("claim_ledger", "claim_id", "claims", "claim_id", "ledger_id"), 0.999, 0.99),
    Rule("ri.risk_assessments.policy", "risk_assessments", "referential_integrity", "assessment.policy_id exists in policies", _ri("risk_assessments", "policy_id", "policies", "policy_id", "assessment_id"), 0.999, 0.99),
    Rule("consistency.claims.approved_le_claimed", "claims", "consistency", "approved amount does not exceed claimed amount", _approved_le_claimed, 0.995, 0.98),
    Rule("consistency.risk.band_matches_score", "risk_assessments", "consistency", "risk band agrees with the underwriting score bands", _band_matches, 0.995, 0.98),
    Rule("reconciliation.claims_vs_ledger", "claims", "reconciliation", "claims-system paid equals finance-ledger postings per claim", _recon_ledger, 0.99, 0.97),
    Rule("reconciliation.claims_vs_policy", "claims", "reconciliation", "claim within cover period, within sum insured, paid <= approved", _recon_policy, 0.99, 0.97),
    Rule("reconciliation.premium_duplicate_period", "premium_payments", "reconciliation", "at most one successful payment per policy and period", _recon_dups, 0.999, 0.99),
    Rule("reconciliation.premium_arrears", "policies", "reconciliation", "policies with no premium arrears (business KPI)", _recon_arrears, 0.90, 0.80),
    Rule("timeliness.claims_feed", "claims", "timeliness", "latest claim update within 45 days of the as-of date", _fresh("claims", "updated_at", 45), 1.0, 0.0),
    Rule("timeliness.premium_feed", "premium_payments", "timeliness", "latest premium payment within 35 days of the as-of date", _fresh("premium_payments", "payment_date", 35), 1.0, 0.0),
]


def evaluate(ctx: Ctx, run_id: str, run_at: pd.Timestamp, rules: list[Rule] | None = None) -> pd.DataFrame:
    rows = []
    for r in rules or RULES:
        try:
            res = r.fn(ctx)
        except Exception as e:   # noqa: BLE001 - a broken rule must be visible, not silently skipped
            rows.append({"run_id": run_id, "rule_id": r.id, "run_at": run_at, "entity": r.entity, "dimension": r.dimension, "description": r.description,
                         "checked": 0, "failed": 0, "pass_rate": None, "warn_below": r.warn_below, "fail_below": r.fail_below, "status": "ERROR",
                         "sample": f"{type(e).__name__}: {e}"[:300]})
            continue
        if res is None:
            continue
        checked, failed, sample = res
        pr = 1.0 if checked == 0 else round(1 - failed / checked, 6)
        status = "PASS" if pr >= r.warn_below else "WARN" if pr >= r.fail_below else "FAIL"
        rows.append({"run_id": run_id, "rule_id": r.id, "run_at": run_at, "entity": r.entity, "dimension": r.dimension, "description": r.description,
                     "checked": int(checked), "failed": int(failed), "pass_rate": pr, "warn_below": r.warn_below, "fail_below": r.fail_below,
                     "status": status, "sample": ", ".join(sample)})
    return pd.DataFrame(rows)


def scorecard(results: pd.DataFrame) -> pd.DataFrame:
    """Per dimension: mean pass rate x 100 and rule status counts; last row = overall (mean of dimension scores)."""
    ok = results[results["status"] != "ERROR"]
    rows = []
    for d in DIMENSIONS:
        g = ok[ok["dimension"] == d]
        if g.empty:
            continue
        rows.append({"dimension": d, "rules": len(g), "score": round(100 * g["pass_rate"].mean(), 2), "pass": int((g["status"] == "PASS").sum()),
                     "warn": int((g["status"] == "WARN").sum()), "fail": int((g["status"] == "FAIL").sum())})
    sc = pd.DataFrame(rows)
    if len(sc):
        sc = pd.concat([sc, pd.DataFrame([{"dimension": "OVERALL", "rules": int(sc["rules"].sum()), "score": round(sc["score"].mean(), 2),
                                           "pass": int(sc["pass"].sum()), "warn": int(sc["warn"].sum()), "fail": int(sc["fail"].sum())}])], ignore_index=True)
    return sc


def overall_status(results: pd.DataFrame) -> str:
    s = set(results["status"])
    return "FAIL" if ("FAIL" in s or "ERROR" in s) else "WARN" if "WARN" in s else "PASS"


def trend(history: pd.DataFrame) -> pd.DataFrame:
    """One row per run: overall score and rule status counts."""
    rows = []
    for rid, g in history.groupby("run_id"):
        sc = scorecard(g)
        rows.append({"run_id": rid, "run_at": g["run_at"].max(), "score": sc.iloc[-1]["score"] if len(sc) else None,
                     "pass": int((g.status == "PASS").sum()), "warn": int((g.status == "WARN").sum()), "fail": int((g.status == "FAIL").sum())})
    return pd.DataFrame(rows).sort_values("run_at").reset_index(drop=True) if rows else pd.DataFrame()


__all__ = ["RULES", "Ctx", "Rule", "evaluate", "scorecard", "overall_status", "trend", "field"]
