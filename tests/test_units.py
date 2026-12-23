from datetime import date

import pandas as pd

from insureint.constants import risk_band
from insureint.quality import rules as Q
from insureint.sim.generate import add_months, generate
from insureint.transform import recon as R


def test_risk_band_boundaries():
    assert [risk_band(x) for x in (0, 33.9, 34, 66.9, 67, 100)] == ["LOW", "LOW", "MEDIUM", "MEDIUM", "HIGH", "HIGH"]


def test_add_months_clamps_month_end():
    assert add_months(date(2026, 1, 31), 1) == date(2026, 2, 28) and add_months(date(2026, 11, 30), 3) == date(2027, 2, 28)


def test_claims_vs_ledger_categories_and_tieout():
    claims = pd.DataFrame({"claim_id": ["CL1", "CL2", "CL3", "CL4"], "policy_id": ["P"] * 4, "status": ["PAID"] * 4, "amount_paid": [100.0, 200.0, 300.0, 0.0]})
    ledger = pd.DataFrame({"ledger_id": ["G1", "G2", "G3", "G4"], "claim_id": ["CL1", "CL2", "CL2", "CL9"], "amount": [100.0, 150.0, 20.0, 55.0]})
    exc, tie = R.claims_vs_ledger(claims, ledger)
    cats = dict(zip(exc["claim_id"], exc["category"], strict=True))
    assert cats == {"CL2": "AMOUNT_MISMATCH", "CL3": "MISSING_IN_LEDGER", "CL9": "LEDGER_ORPHAN"}
    assert tie["unexplained"] == 0 and tie["difference"] == round(600 - 325, 2)


def test_claims_vs_ledger_tolerance_absorbs_rounding():
    exc, _ = R.claims_vs_ledger(pd.DataFrame({"claim_id": ["CL1"], "policy_id": ["P"], "status": ["PAID"], "amount_paid": [100.00]}),
                                pd.DataFrame({"ledger_id": ["G1"], "claim_id": ["CL1"], "amount": [100.005]}), tol=0.01)
    assert exc.empty


def test_claims_vs_policy_rules():
    pol = pd.DataFrame({"policy_id": ["P1"], "start_date": [date(2026, 1, 1)], "end_date": [date(2026, 12, 31)], "sum_insured": [1000.0]})
    cl = pd.DataFrame({"claim_id": ["a", "b", "c", "d", "e"], "policy_id": ["P1", "P1", "P1", "P1", "PX"],
                       "loss_date": [date(2025, 12, 31), date(2026, 3, 1), date(2026, 3, 1), date(2026, 3, 1), date(2026, 3, 1)],
                       "amount_claimed": [10.0, 5000.0, 10.0, 10.0, 10.0], "amount_approved": [10.0, 10.0, 10.0, 10.0, 10.0], "amount_paid": [0.0, 0.0, 50.0, 0.0, 0.0]})
    out = R.claims_vs_policy(cl, pol)
    got = dict(zip(out["claim_id"], out["category"], strict=True))
    assert got == {"a": "LOSS_OUTSIDE_COVER", "b": "EXCEEDS_SUM_INSURED", "c": "PAID_EXCEEDS_APPROVED", "e": "UNKNOWN_POLICY"}


def _prem_inputs(pay):
    pol = pd.DataFrame({"policy_id": ["P1"], "start_date": [date(2026, 1, 1)], "end_date": [date(2027, 1, 1)], "monthly_premium": [100.0], "status": ["ACTIVE"], "product": ["MOTOR"], "broker_id": ["B001"]})
    return pol, pd.DataFrame(pay, columns=["payment_id", "policy_id", "payment_date", "amount", "method", "status", "period"])


def test_premium_recon_arrears_duplicates_and_tieout():
    pay = [("A", "P1", date(2026, 1, 1), 100.0, "DEBIT_ORDER", "SUCCESS", "2026-01"), ("B", "P1", date(2026, 2, 1), 100.0, "DEBIT_ORDER", "SUCCESS", "2026-02"),
           ("C", "P1", date(2026, 2, 2), 100.0, "DEBIT_ORDER", "SUCCESS", "2026-02"), ("D", "P9", date(2026, 2, 2), 50.0, "EFT", "SUCCESS", "2026-02")]
    pol, p = _prem_inputs(pay)
    exc, unpaid, tie = R.premium_recon(pol, p, date(2026, 3, 31))
    cats = set(exc["category"])
    assert {"DUPLICATE_PERIOD", "PAYMENT_UNKNOWN_POLICY"} <= cats and abs(tie["unexplained"]) < 0.005


def _ctx(**silver):
    return Q.Ctx(silver, {}, {}, date(2026, 6, 30))


def test_dq_status_thresholds_and_error_visibility():
    ok = Q.Rule("t.ok", "x", "validity", "d", lambda c: (100, 0, []), 0.99, 0.9)
    warn = Q.Rule("t.warn", "x", "validity", "d", lambda c: (100, 5, ["a"]), 0.99, 0.9)
    fail = Q.Rule("t.fail", "x", "validity", "d", lambda c: (100, 30, ["b"]), 0.99, 0.9)
    broken = Q.Rule("t.err", "x", "validity", "d", lambda c: 1 / 0, 0.99, 0.9)
    res = Q.evaluate(_ctx(), "r1", pd.Timestamp("2026-06-30"), [ok, warn, fail, broken])
    assert dict(zip(res["rule_id"], res["status"], strict=True)) == {"t.ok": "PASS", "t.warn": "WARN", "t.fail": "FAIL", "t.err": "ERROR"}
    assert Q.overall_status(res) == "FAIL" and Q.overall_status(res[res["status"] == "PASS"]) == "PASS"
    assert Q.overall_status(res[res["status"].isin(["PASS", "WARN"])]) == "WARN"
    assert "ZeroDivisionError" in res[res["rule_id"] == "t.err"].iloc[0]["sample"]


def test_dq_trend_one_row_per_run():
    r1 = Q.evaluate(_ctx(), "r1", pd.Timestamp("2026-06-01"), [Q.Rule("a", "x", "validity", "d", lambda c: (10, 0, []), 0.9, 0.5)])
    r2 = Q.evaluate(_ctx(), "r2", pd.Timestamp("2026-07-01"), [Q.Rule("a", "x", "validity", "d", lambda c: (10, 4, []), 0.9, 0.5)])
    t = Q.trend(pd.concat([r1, r2]))
    assert len(t) == 2


def test_generator_is_deterministic_and_labels_truth(tmp_path):
    a = generate(tmp_path / "a", 80, 5, date(2026, 6, 30))
    b = generate(tmp_path / "b", 80, 5, date(2026, 6, 30))
    assert a == b
    pa = sorted((tmp_path / "a" / "inbox").glob("policies_*.csv"))[0].read_bytes()
    assert pa == sorted((tmp_path / "b" / "inbox").glob("policies_*.csv"))[0].read_bytes()
    assert sum(sum(v.values()) for k, v in a.items() if k != "_meta") > 0
