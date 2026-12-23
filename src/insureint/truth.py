"""Injected-vs-detected comparison for the SYNTHETIC feeds.

`generate` records exactly how many problems of each kind it injected (sim/ground_truth.json). After the FIRST pipeline run this
module looks up how many the pipeline surfaced, from the place each problem is meant to surface (quarantine reasons, orphan table,
reconciliation exceptions, data-quality rule failures, duplicate counters). Equality is a self-test of the checks on synthetic
data - it proves the rules fire, not how well they would do on a real insurer's data.
"""

from __future__ import annotations

import json

import pandas as pd


def compare(truth: dict, detail: dict, wh, rejects: pd.DataFrame) -> pd.DataFrame:
    orphans = wh.read("dq_orphans")
    dq = wh.read("dq_results", f"run_id = '{detail['run_id']}'").set_index("rule_id")
    cl_led = detail["reconciliation"]["claims_vs_ledger"]["by_category"]
    cl_pol = detail["reconciliation"]["claims_vs_policy"]
    prem = detail["reconciliation"]["premium"]["by_category"]
    tr = detail["transform"]

    def rej(entity: str, reason: str) -> int:
        r = rejects[rejects["entity"] == entity]
        return int(sum(reason in x.split(",") for x in r["reasons"]))

    def orph(entity: str) -> int:
        return int((orphans["entity"] == entity).sum())

    def dqf(rule: str) -> int:
        return int(dq.at[rule, "failed"]) if rule in dq.index else -1

    where = {
        ("customers", "invalid_email"): ("DQ rule validity.customers.email", dqf("validity.customers.email")),
        ("customers", "unknown_broker"): ("orphans (customers -> dim_broker)", orph("customers")),
        ("customers", "missing_name"): ("quarantine: missing_name", rej("customers", "missing_name")),
        ("customers", "invalid_dob"): ("quarantine: invalid_dob", rej("customers", "invalid_dob")),
        ("customers", "stale_duplicate"): ("superseded versions in delivery", tr["customers"]["duplicates"]),
        ("policies", "unknown_customer"): ("orphans (policies -> dim_customer)", orph("policies")),
        ("policies", "end_before_start"): ("quarantine: end_before_start", rej("policies", "end_before_start")),
        ("policies", "non_positive_premium"): ("quarantine: non_positive_premium", rej("policies", "non_positive_premium")),
        ("policies", "invalid_product"): ("quarantine: invalid_product", rej("policies", "invalid_product")),
        ("policies", "duplicate_row"): ("duplicate rows dropped", tr["policies"]["duplicates"]),
        ("claims", "unknown_policy"): ("recon claims-vs-policy: UNKNOWN_POLICY", cl_pol.get("UNKNOWN_POLICY", 0)),
        ("claims", "loss_outside_cover"): ("recon claims-vs-policy: LOSS_OUTSIDE_COVER", cl_pol.get("LOSS_OUTSIDE_COVER", 0)),
        ("claims", "exceeds_sum_insured"): ("recon claims-vs-policy: EXCEEDS_SUM_INSURED", cl_pol.get("EXCEEDS_SUM_INSURED", 0)),
        ("claims", "paid_exceeds_approved"): ("recon claims-vs-policy: PAID_EXCEEDS_APPROVED", cl_pol.get("PAID_EXCEEDS_APPROVED", 0)),
        ("claims", "approved_exceeds_claimed"): ("DQ rule consistency.claims.approved_le_claimed", dqf("consistency.claims.approved_le_claimed")),
        ("claims", "loss_after_report"): ("quarantine: loss_after_report", rej("claims", "loss_after_report")),
        ("claims", "negative_amount"): ("quarantine: negative_amount", rej("claims", "negative_amount")),
        ("claims", "duplicate_row"): ("duplicate rows dropped", tr["claims"]["duplicates"]),
        ("claims", "ledger_mismatch"): ("recon claims-vs-ledger: AMOUNT_MISMATCH", cl_led.get("AMOUNT_MISMATCH", 0)),
        ("claims", "missing_ledger"): ("recon claims-vs-ledger: MISSING_IN_LEDGER", cl_led.get("MISSING_IN_LEDGER", 0)),
        ("claims", "ledger_orphan"): ("recon claims-vs-ledger: LEDGER_ORPHAN", cl_led.get("LEDGER_ORPHAN", 0)),
        ("premium_payments", "unknown_policy"): ("orphans (payments -> dim_policy)", orph("premium_payments")),
        ("premium_payments", "negative_amount"): ("quarantine: non_positive_amount", rej("premium_payments", "non_positive_amount")),
        ("premium_payments", "duplicate_payment_id"): ("duplicate rows dropped", tr["premium_payments"]["duplicates"]),
        ("premium_payments", "duplicate_period"): ("recon premium: DUPLICATE_PERIOD", prem.get("DUPLICATE_PERIOD", 0)),
        ("risk_assessments", "score_out_of_range"): ("quarantine: score_out_of_range", rej("risk_assessments", "score_out_of_range")),
        ("risk_assessments", "band_mismatch"): ("DQ rule consistency.risk.band_matches_score", dqf("consistency.risk.band_matches_score")),
    }
    rows = []
    for (entity, label), (where_, detected) in where.items():
        inj = int(truth.get(entity, {}).get(label, 0))
        rows.append({"entity": entity, "problem": label, "injected": inj, "detected": int(detected), "surfaced_in": where_, "match": inj == int(detected)})
    return pd.DataFrame(rows)


def load_truth(sim_dir) -> dict:
    return json.loads((sim_dir / "ground_truth.json").read_text())
