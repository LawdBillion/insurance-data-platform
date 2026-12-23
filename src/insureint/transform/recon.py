"""Reconciliations (pure functions over the SILVER frames, so orphans and rejects-adjacent rows are visible).

1. claims vs finance ledger   per claim: amount_paid in the claims system must equal the sum of ledger postings
     MATCH | AMOUNT_MISMATCH | MISSING_IN_LEDGER | LEDGER_ORPHAN (ledger posting for a claim the claims system does not have)
2. claims vs policy           UNKNOWN_POLICY | LOSS_OUTSIDE_COVER (loss_date outside start..end) | EXCEEDS_SUM_INSURED | PAID_EXCEEDS_APPROVED
3. premiums                   expected (installments due x monthly premium) vs received (SUCCESS payments), per policy
     ARREARS | OVERPAID | DUPLICATE_PERIOD (two SUCCESS payments for one policy+period) | PAYMENT_UNKNOWN_POLICY

Every reconciliation ends with a TIE-OUT: total on side A, total on side B, difference, and how much of the difference the listed
exceptions explain. Unexplained must be 0.00 - if it is not, the reconciliation logic itself is wrong.

Known limitation: the policy feed carries a status but no cancellation/lapse date. For LAPSED/CANCELLED policies the premium
expectation therefore runs only to the last billing period seen in the payment feed; a claim after an (unknown) cancellation
date cannot be detected.
"""

from __future__ import annotations

from datetime import date, timedelta

import pandas as pd

from insureint.sim.generate import add_months


def claims_vs_ledger(claims: pd.DataFrame, ledger: pd.DataFrame, tol: float = 0.01) -> tuple[pd.DataFrame, dict]:
    led = ledger.groupby("claim_id").agg(ledger_total=("amount", "sum"), ledger_rows=("ledger_id", "count")).reset_index() if len(ledger) else \
        pd.DataFrame(columns=["claim_id", "ledger_total", "ledger_rows"])
    m = claims[["claim_id", "policy_id", "status", "amount_paid"]].merge(led, on="claim_id", how="outer", indicator="src")
    rows = []
    for r in m.itertuples():
        in_claims, in_ledger = r.src in ("both", "left_only"), r.src in ("both", "right_only")
        paid = 0.0 if pd.isna(r.amount_paid) else float(r.amount_paid)
        lt = 0.0 if pd.isna(r.ledger_total) else float(r.ledger_total)
        if not in_claims:
            cat = "LEDGER_ORPHAN"
        elif paid > tol and not in_ledger:
            cat = "MISSING_IN_LEDGER"
        elif abs(paid - lt) > tol:
            cat = "AMOUNT_MISMATCH"
        else:
            continue
        rows.append({"claim_id": r.claim_id, "category": cat, "claims_system_paid": round(paid, 2), "ledger_total": round(lt, 2),
                     "difference": round(paid - lt, 2)})
    exc = pd.DataFrame(rows, columns=["claim_id", "category", "claims_system_paid", "ledger_total", "difference"])
    a, b = round(float(claims["amount_paid"].sum()), 2), round(float(ledger["amount"].sum()) if len(ledger) else 0.0, 2)
    explained = round(float(exc["difference"].sum()), 2)
    return exc, {"claims_system_paid_total": a, "ledger_total": b, "difference": round(a - b, 2), "explained_by_exceptions": explained,
                 "unexplained": round(a - b - explained, 2), "claims_checked": int(len(claims)), "exceptions": int(len(exc)),
                 "by_category": exc["category"].value_counts().to_dict()}


def claims_vs_policy(claims: pd.DataFrame, policies: pd.DataFrame, tol: float = 0.01) -> pd.DataFrame:
    p = policies.set_index("policy_id")
    rows = []
    for c in claims.itertuples():
        if c.policy_id not in p.index:
            rows.append((c.claim_id, "UNKNOWN_POLICY", c.policy_id, None))
            continue
        pol = p.loc[c.policy_id]
        if c.loss_date < pol["start_date"] or c.loss_date > pol["end_date"]:
            rows.append((c.claim_id, "LOSS_OUTSIDE_COVER", c.policy_id, f"loss {c.loss_date} vs cover {pol['start_date']}..{pol['end_date']}"))
        if c.amount_claimed > pol["sum_insured"] + tol:
            rows.append((c.claim_id, "EXCEEDS_SUM_INSURED", c.policy_id, f"claimed {c.amount_claimed:.2f} > insured {pol['sum_insured']:.2f}"))
        if c.amount_paid > c.amount_approved + tol:
            rows.append((c.claim_id, "PAID_EXCEEDS_APPROVED", c.policy_id, f"paid {c.amount_paid:.2f} > approved {c.amount_approved:.2f}"))
    return pd.DataFrame(rows, columns=["claim_id", "category", "policy_id", "detail"])


def due_installments(pol: pd.Series, last_payment: date | None, as_of: date) -> list[date]:
    """Installment due dates (monthly from start). Terminal-status policies are assessed only to the last billing period seen."""
    stop = pol["end_date"] if pol["status"] in ("ACTIVE", "EXPIRED") else (last_payment or pol["start_date"])
    stop = min(stop, as_of)
    out, k = [], 0
    while True:
        d = add_months(pol["start_date"], k)
        if d > stop:
            return out
        out.append(d)
        k += 1


def premium_recon(policies: pd.DataFrame, payments: pd.DataFrame, as_of: date, tol: float = 0.01) -> tuple[pd.DataFrame, pd.DataFrame, dict]:
    """-> (exceptions, unpaid installments [for ageing], tie-out)."""
    pay = payments[payments["payment_date"] <= as_of]
    succ = pay[pay["status"] == "SUCCESS"]
    last = pay.groupby("policy_id")["payment_date"].max().to_dict()
    received = succ.groupby("policy_id")["amount"].sum().to_dict()
    paid_periods = succ.groupby("policy_id")["period"].apply(set).to_dict()
    exc, unpaid, tot_exp = [], [], 0.0
    for p in policies.to_dict("records"):
        dues = due_installments(p, last.get(p["policy_id"]), as_of)
        expected = round(len(dues) * p["monthly_premium"], 2)
        got = round(received.get(p["policy_id"], 0.0), 2)
        tot_exp += expected
        diff = round(expected - got, 2)
        if diff > tol:
            exc.append({"policy_id": p["policy_id"], "category": "ARREARS", "expected": expected, "received": got, "difference": diff})
        elif diff < -tol:
            exc.append({"policy_id": p["policy_id"], "category": "OVERPAID", "expected": expected, "received": got, "difference": diff})
        done = paid_periods.get(p["policy_id"], set())
        for d in dues:
            if f"{d:%Y-%m}" not in done:
                unpaid.append({"policy_id": p["policy_id"], "product": p["product"], "broker_id": p["broker_id"], "due_date": d,
                               "amount": p["monthly_premium"], "days_overdue": (as_of - d).days})
    ex = pd.DataFrame(exc, columns=["policy_id", "category", "expected", "received", "difference"])
    d1 = succ[succ.duplicated(["policy_id", "period"], keep="first")]
    dup = pd.DataFrame({"policy_id": d1["policy_id"], "category": "DUPLICATE_PERIOD", "expected": None, "received": d1["amount"], "difference": None})
    known = set(policies["policy_id"])
    orphan = pay[~pay["policy_id"].isin(known)]
    orp = pd.DataFrame({"policy_id": orphan["policy_id"], "category": "PAYMENT_UNKNOWN_POLICY", "expected": None, "received": orphan["amount"],
                        "difference": None})
    exc_all = pd.concat([ex, dup, orp], ignore_index=True)
    rec_known = round(float(succ[succ["policy_id"].isin(known)]["amount"].sum()), 2)
    arrears = round(float(ex.loc[ex.category == "ARREARS", "difference"].sum()), 2)
    over = round(float(ex.loc[ex.category == "OVERPAID", "difference"].sum()), 2)
    tie = {"expected_total": round(tot_exp, 2), "received_total_known_policies": rec_known, "difference": round(tot_exp - rec_known, 2),
           "explained_by_arrears_and_overpaid": round(arrears + over, 2), "unexplained": round(tot_exp - rec_known - arrears - over, 2),
           "arrears_total": arrears, "overpaid_total": over, "duplicate_period_payments": int(len(dup)), "orphan_payments": int(len(orp)),
           "policies_checked": int(len(policies)), "policies_in_arrears": int((ex.category == "ARREARS").sum()),
           "by_category": exc_all["category"].value_counts().to_dict()}
    return exc_all, pd.DataFrame(unpaid, columns=["policy_id", "product", "broker_id", "due_date", "amount", "days_overdue"]), tie


def ageing(unpaid: pd.DataFrame) -> pd.DataFrame:
    bins = [(-10**6, 30, "0-30 days"), (30, 60, "31-60 days"), (60, 90, "61-90 days"), (90, 10**6, "90+ days")]
    rows = []
    for lo, hi, label in bins:
        s = unpaid[(unpaid["days_overdue"] > lo) & (unpaid["days_overdue"] <= hi)] if len(unpaid) else unpaid
        rows.append({"bucket": label, "unpaid_installments": int(len(s)), "amount": round(float(s["amount"].sum()), 2) if len(s) else 0.0,
                     "policies": int(s["policy_id"].nunique()) if len(s) else 0})
    return pd.DataFrame(rows)


__all__ = ["claims_vs_ledger", "claims_vs_policy", "premium_recon", "ageing", "date", "timedelta"]
