"""Financial reporting, computed FROM THE WAREHOUSE tables (facts + dimensions), written back as rpt_* tables and CSV/HTML exports.

Definitions - deliberately simple and stated, NOT actuarial or IFRS 17 measures:
  premium_billed     installments that fell due in the month x monthly premium (a due-schedule proxy for earned premium)
  premium_collected  SUCCESS payments dated in the month (FAILED/REVERSED payments collect nothing)
  collection_rate    collected / billed
  claims paid        amount_paid on the current claim version          reserve = outstanding amount per the claims system
  incurred           paid + reserve                                    loss_ratio = cumulative incurred / cumulative billed premium
  commission         broker commission_rate x premium collected (current rate; rate changes are not versioned in this simulation)
Premium by customer province uses the SCD2 customer dimension AS-OF each payment date (a customer who moved is counted in the
province they lived in when they paid).
"""

from __future__ import annotations

from datetime import date

import pandas as pd

from insureint.sim.generate import add_months
from insureint.transform.recon import ageing, due_installments


def _d(s: pd.Series) -> pd.Series:
    return pd.to_datetime(s)


def build_reports(wh, as_of: date) -> dict[str, pd.DataFrame]:
    pol, pay = wh.read("dim_policy"), wh.read("fact_premium_payment")
    claims, brk = wh.read("fact_claim"), wh.read("dim_broker")
    cust = wh.read("dim_customer")
    out: dict[str, pd.DataFrame] = {}
    if pol.empty:
        return out
    for c in ("start_date", "end_date"):
        pol[c] = pd.to_datetime(pol[c]).dt.date
    pay["payment_date"] = pd.to_datetime(pay["payment_date"]).dt.date
    pay = pay[pay["payment_date"] <= as_of]
    last = pay.groupby("policy_id")["payment_date"].max().to_dict()

    # ---- billed installments (the due schedule)
    inst = []
    for p in pol.to_dict("records"):
        for d in due_installments(p, last.get(p["policy_id"]), as_of):
            inst.append({"policy_id": p["policy_id"], "product": p["product"], "broker_id": p["broker_id"], "customer_id": p["customer_id"],
                         "month": f"{d:%Y-%m}", "billed": p["monthly_premium"]})
    inst = pd.DataFrame(inst, columns=["policy_id", "product", "broker_id", "customer_id", "month", "billed"])
    succ = pay[pay["status"] == "SUCCESS"].copy()
    succ["month"] = [f"{d:%Y-%m}" for d in succ["payment_date"]]
    nonsucc = pay[pay["status"] != "SUCCESS"].copy()
    nonsucc["month"] = [f"{d:%Y-%m}" for d in nonsucc["payment_date"]]

    mp = inst.groupby("month")["billed"].sum().to_frame().join(succ.groupby("month")["amount"].sum().rename("collected"), how="outer") \
        .join(nonsucc.groupby("month")["amount"].sum().rename("failed_or_reversed"), how="outer").fillna(0.0).reset_index()
    mp["collection_rate"] = (mp["collected"] / mp["billed"].where(mp["billed"] > 0)).round(4)
    out["rpt_monthly_premium"] = mp.rename(columns={"billed": "premium_billed", "collected": "premium_collected"}).round(2)

    # ---- claims
    if not claims.empty:
        cl = claims.merge(pol[["policy_id", "product", "broker_id"]], on="policy_id", how="left")
        cl["month"] = [f"{pd.Timestamp(d):%Y-%m}" for d in cl["reported_date"]]
        agg = {"claims": ("claim_id", "count"), "claimed": ("amount_claimed", "sum"), "approved": ("amount_approved", "sum"),
               "paid": ("amount_paid", "sum"), "reserve": ("reserve", "sum")}
        cm = cl.groupby("month").agg(**agg).reset_index()
        cm["incurred"] = cm["paid"] + cm["reserve"]
        out["rpt_claims_monthly"] = cm.round(2)
        cs = cl.groupby("status").agg(claims=("claim_id", "count"), claimed=("amount_claimed", "sum"), paid=("amount_paid", "sum"),
                                      reserve=("reserve", "sum")).reset_index()
        out["rpt_claims_by_status"] = cs.round(2)
    else:
        cl = pd.DataFrame(columns=["product", "broker_id", "amount_paid", "reserve"])

    # ---- loss ratios
    def loss_ratio(key: str) -> pd.DataFrame:
        b = inst.groupby(key)["billed"].sum().rename("premium_billed")
        inc = (cl.assign(incurred=cl["amount_paid"] + cl["reserve"]).groupby(key).agg(claims=("claim_id", "count"), paid=("amount_paid", "sum"),
                                                                                      reserve=("reserve", "sum"), incurred=("incurred", "sum"))
               if len(cl) else pd.DataFrame(columns=["claims", "paid", "reserve", "incurred"]))
        df = pd.concat([b, inc], axis=1).fillna(0.0).reset_index()
        df["loss_ratio"] = (df["incurred"] / df["premium_billed"].where(df["premium_billed"] > 0)).round(4)
        money = [c for c in df.columns if c not in ("loss_ratio", "claims", key)]
        df[money] = df[money].round(2)
        return df
    out["rpt_loss_ratio_product"] = loss_ratio("product")
    out["rpt_loss_ratio_broker"] = loss_ratio("broker_id")

    # ---- commission
    if not brk.empty:
        bc = succ.merge(pol[["policy_id", "broker_id"]], on="policy_id", how="left").groupby("broker_id")["amount"].sum().rename("premium_collected").reset_index()
        bc = brk[["broker_id", "name", "commission_rate"]].merge(bc, on="broker_id", how="left").fillna({"premium_collected": 0.0})
        bc["commission"] = (bc["premium_collected"] * bc["commission_rate"]).round(2)
        out["rpt_broker_commission"] = bc.round(2)

    # ---- portfolio
    po = pol.groupby(["product", "status"]).agg(policies=("policy_id", "count"), sum_insured=("sum_insured", "sum"),
                                                 monthly_premium=("monthly_premium", "sum")).reset_index()
    out["rpt_portfolio"] = po.round(2)

    # ---- arrears ageing (unpaid installments)
    paid_periods = succ.groupby("policy_id")["month"].apply(set).to_dict()
    un = inst[[m not in paid_periods.get(p, set()) for p, m in zip(inst["policy_id"], inst["month"], strict=True)]].copy()
    un["days_overdue"] = [(as_of - date(int(m[:4]), int(m[5:7]), 1)).days for m in un["month"]]
    out["rpt_arrears_ageing"] = ageing(un.rename(columns={"billed": "amount"}))

    # ---- premium by province, SCD2 as-of the payment date
    if not cust.empty and not succ.empty:
        sp = succ.merge(pol[["policy_id", "customer_id"]], on="policy_id", how="left")
        sp["pd"] = pd.to_datetime(sp["payment_date"])
        cu = cust.copy()
        cu["valid_from"], cu["valid_to"] = pd.to_datetime(cu["valid_from"]), pd.to_datetime(cu["valid_to"])
        m = sp.merge(cu[["customer_id", "province", "valid_from", "valid_to"]], on="customer_id", how="left")
        hit = m[(m["pd"] >= m["valid_from"]) & (m["valid_to"].isna() | (m["pd"] < m["valid_to"]))]
        miss = m[~m["payment_id"].isin(hit["payment_id"])].sort_values("valid_from").drop_duplicates("payment_id")   # before first version: earliest
        allp = pd.concat([hit, miss])
        out["rpt_premium_by_province"] = allp.groupby("province", dropna=False)["amount"].agg(["count", "sum"]).rename(
            columns={"count": "payments", "sum": "premium_collected"}).reset_index().round(2)
    return out


def write_reports(wh, reports: dict[str, pd.DataFrame], export_dir) -> None:
    export_dir.mkdir(parents=True, exist_ok=True)
    for name, df in reports.items():
        wh.write_table(name, df)
        df.to_csv(export_dir / f"{name}.csv", index=False)


__all__ = ["build_reports", "write_reports", "add_months"]
