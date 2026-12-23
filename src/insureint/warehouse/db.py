"""Warehouse (PostgreSQL in Docker, SQLite for local runs/tests): star schema, SCD Type 2 customer dimension, orphan tracking.

  dim_broker         type 1 (rebuilt from silver each run)
  dim_customer       type 2: a new row (surrogate key, valid_from/valid_to, is_current) whenever a tracked attribute changes
  dim_policy         type 1
  fact_premium_payment, fact_claim, fact_claim_ledger, fact_risk_assessment
  dq_orphans         rows excluded from a fact because their parent is missing (self-heals when the parent arrives)
  pipeline_runs, dq_results (append-only history), and rpt_* / recon_* (recomputed each run) are written by other modules

No foreign-key constraints are declared: referential integrity is MEASURED (dq_orphans, DQ rules) and bad rows are kept out of
facts, rather than failing a bulk load - a deliberate warehouse-loading trade-off, stated in the README.
All timestamps are stored as naive UTC for portability between SQLite and PostgreSQL.
"""

from __future__ import annotations

import hashlib
import logging
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path

import pandas as pd
from sqlalchemy import (
    BigInteger,
    Boolean,
    Column,
    Date,
    DateTime,
    Float,
    Index,
    Integer,
    MetaData,
    Numeric,
    String,
    Table,
    Text,
    create_engine,
    inspect,
    select,
    text,
)
from sqlalchemy.engine import Engine

log = logging.getLogger(__name__)
metadata = MetaData()
S = String(64)
M = Numeric(18, 2, asdecimal=False)


def _t(name: str, *cols, indexes: tuple[str, ...] = ()) -> Table:
    t = Table(name, metadata, *cols)
    for c in indexes:
        Index(f"ix_{name}_{c}", t.c[c])
    return t


dim_broker = _t("dim_broker", Column("broker_key", Integer, primary_key=True, autoincrement=True), Column("broker_id", S, nullable=False),
                Column("name", Text), Column("fsp_number", S), Column("commission_rate", Float), Column("region", Text), Column("status", S),
                indexes=("broker_id",))
dim_customer = _t("dim_customer", Column("customer_key", Integer, primary_key=True, autoincrement=True), Column("customer_id", S, nullable=False),
                  Column("first_name", Text), Column("last_name", Text), Column("email", Text), Column("phone", S), Column("date_of_birth", Date),
                  Column("province", Text), Column("postal_code", S), Column("broker_id", S), Column("valid_from", DateTime, nullable=False),
                  Column("valid_to", DateTime), Column("is_current", Boolean, nullable=False), Column("row_hash", S), indexes=("customer_id",))
dim_policy = _t("dim_policy", Column("policy_key", Integer, primary_key=True, autoincrement=True), Column("policy_id", S, nullable=False),
                Column("customer_id", S), Column("product", S), Column("start_date", Date), Column("end_date", Date), Column("sum_insured", M),
                Column("monthly_premium", M), Column("status", S), Column("broker_id", S), indexes=("policy_id", "customer_id"))
fact_premium_payment = _t("fact_premium_payment", Column("payment_id", S, primary_key=True), Column("policy_id", S), Column("payment_date", Date),
                          Column("amount", M), Column("method", S), Column("status", S), Column("period", S), indexes=("policy_id", "period"))
fact_claim = _t("fact_claim", Column("claim_id", S, primary_key=True), Column("policy_id", S), Column("loss_date", Date), Column("reported_date", Date),
                Column("claim_type", S), Column("amount_claimed", M), Column("amount_approved", M), Column("amount_paid", M), Column("reserve", M),
                Column("status", S), Column("updated_at", DateTime), indexes=("policy_id",))
fact_claim_ledger = _t("fact_claim_ledger", Column("ledger_id", S, primary_key=True), Column("claim_id", S), Column("posting_date", Date),
                       Column("amount", M), Column("account_code", S), indexes=("claim_id",))
fact_risk_assessment = _t("fact_risk_assessment", Column("assessment_id", S, primary_key=True), Column("policy_id", S), Column("assessed_at", DateTime),
                          Column("risk_score", Float), Column("risk_band", S), Column("assessor", S), indexes=("policy_id",))
dq_orphans = _t("dq_orphans", Column("entity", S, primary_key=True), Column("record_key", S, primary_key=True), Column("missing_parent", S, primary_key=True),
                Column("parent_id", S), Column("excluded_from_fact", Boolean))
pipeline_runs = _t("pipeline_runs", Column("run_id", S, primary_key=True), Column("started_at", DateTime), Column("finished_at", DateTime),
                   Column("status", S), Column("as_of", Date), Column("seconds", Float), Column("detail", Text))
dq_results = _t("dq_results", Column("run_id", S, primary_key=True), Column("rule_id", S, primary_key=True), Column("run_at", DateTime),
                Column("entity", S), Column("dimension", S), Column("description", Text), Column("checked", BigInteger), Column("failed", BigInteger),
                Column("pass_rate", Float), Column("warn_below", Float), Column("fail_below", Float), Column("status", S), Column("sample", Text))

SCD_COLS = ["first_name", "last_name", "email", "phone", "date_of_birth", "province", "postal_code", "broker_id"]


def make_engine(url: str) -> Engine:
    kw: dict = {"future": True}
    if url.startswith("sqlite"):
        kw["connect_args"] = {"check_same_thread": False, "timeout": 30}
        p = url.split("sqlite:///", 1)[-1]
        if p and p != ":memory:":
            Path(p).parent.mkdir(parents=True, exist_ok=True)
    else:
        kw["pool_pre_ping"] = True
    return create_engine(url, **kw)


def naive_utc(s: pd.Series) -> pd.Series:
    s = pd.to_datetime(s, utc=True)
    return s.dt.tz_convert(None)


def _py(v):
    if v is None or v is pd.NaT or v is pd.NA or (isinstance(v, float) and v != v):
        return None
    if isinstance(v, pd.Timestamp):
        return v.to_pydatetime()
    return v.item() if hasattr(v, "item") else v


@dataclass
class LoadStats:
    scd_new: int = 0
    scd_changed: int = 0
    scd_unchanged: int = 0
    loaded: dict[str, int] = field(default_factory=dict)
    orphans: dict[str, int] = field(default_factory=dict)


class Warehouse:
    def __init__(self, engine: Engine):
        self.engine = engine
        metadata.create_all(engine)

    @classmethod
    def from_url(cls, url: str) -> Warehouse:
        return cls(make_engine(url))

    # ------------------------------------------------------------------ generic helpers
    def read(self, table: str, where: str | None = None) -> pd.DataFrame:
        with self.engine.connect() as c:
            return pd.read_sql_query(text(f"SELECT * FROM {table}" + (f" WHERE {where}" if where else "")), c)

    def tables(self) -> list[str]:
        return inspect(self.engine).get_table_names()

    def count(self, table: str) -> int:
        with self.engine.connect() as c:
            return int(c.execute(text(f"SELECT COUNT(*) FROM {table}")).scalar_one())

    def replace(self, t: Table, df: pd.DataFrame, chunk: int = 5000) -> int:
        cols = [c.name for c in t.columns if not (c.autoincrement is True and c.name not in df.columns)]
        with self.engine.begin() as conn:
            conn.execute(t.delete())
            for i in range(0, len(df), chunk):
                part = df.iloc[i:i + chunk]
                if len(part):
                    conn.execute(t.insert(), [{c: _py(v) for c, v in zip(cols, row, strict=True)} for row in part[cols].itertuples(index=False)])
        return len(df)

    def append(self, t: Table, df: pd.DataFrame) -> int:
        cols = [c.name for c in t.columns]
        with self.engine.begin() as conn:
            if len(df):
                conn.execute(t.insert(), [{c: _py(row.get(c)) for c in cols} for row in df.to_dict("records")])
        return len(df)

    def write_table(self, name: str, df: pd.DataFrame) -> None:
        """Recomputed report/recon tables: replace atomically (DROP+CREATE inside one transaction)."""
        with self.engine.begin() as conn:
            df.to_sql(name, conn, if_exists="replace", index=False)

    # ------------------------------------------------------------------ SCD2
    def scd2_customers(self, cust: pd.DataFrame) -> LoadStats:
        st = LoadStats()
        cust = cust.copy()
        cust["updated_at"] = naive_utc(cust["updated_at"])
        cust["row_hash"] = [hashlib.sha1("|".join(str(r[c]) for c in SCD_COLS).encode()).hexdigest() for r in cust.to_dict("records")]
        with self.engine.connect() as conn:
            cur = pd.read_sql_query(select(dim_customer).where(dim_customer.c.is_current.is_(True)), conn)
        cur_hash = dict(zip(cur["customer_id"], cur["row_hash"], strict=True))
        cur_key = dict(zip(cur["customer_id"], cur["customer_key"], strict=True))
        new_rows, close = [], []
        for r in cust.to_dict("records"):
            cid = r["customer_id"]
            if cid not in cur_hash:
                st.scd_new += 1
                new_rows.append(r)
            elif cur_hash[cid] != r["row_hash"]:
                st.scd_changed += 1
                close.append((cur_key[cid], r["updated_at"]))
                new_rows.append(r)
            else:
                st.scd_unchanged += 1
        with self.engine.begin() as conn:
            for key, when in close:      # the old version ends exactly when the new one (per the source's own updated_at) begins
                conn.execute(dim_customer.update().where(dim_customer.c.customer_key == key).values(valid_to=_py(when), is_current=False))
            if new_rows:
                conn.execute(dim_customer.insert(), [{**{c: _py(r[c]) for c in SCD_COLS}, "customer_id": r["customer_id"], "valid_from": _py(r["updated_at"]),
                                                      "valid_to": None, "is_current": True, "row_hash": r["row_hash"]} for r in new_rows])
        return st

    # ------------------------------------------------------------------ load
    def load(self, silver: dict[str, pd.DataFrame]) -> LoadStats:
        """Silver -> dims + facts. Facts whose parent is missing are excluded and listed in dq_orphans."""
        st = LoadStats()
        brokers, cust, pol = silver["brokers"], silver["customers"], silver["policies"]
        claims, pay, led, risk = silver["claims"], silver["premium_payments"], silver["claim_ledger"], silver["risk_assessments"]
        orphans: list[dict] = []

        def orph(df: pd.DataFrame, key: str, parent_col: str, parents: set, parent_name: str, entity: str, exclude: bool) -> pd.DataFrame:
            if df.empty:
                return df
            bad = ~df[parent_col].isin(parents)
            for k, p in zip(df.loc[bad, key], df.loc[bad, parent_col], strict=True):
                orphans.append({"entity": entity, "record_key": k, "missing_parent": parent_name, "parent_id": p, "excluded_from_fact": exclude})
            st.orphans[entity] = st.orphans.get(entity, 0) + int(bad.sum())
            return df[~bad] if exclude else df

        if not brokers.empty:
            b = brokers.drop(columns="updated_at").copy()
            b.insert(0, "broker_key", range(1, len(b) + 1))
            st.loaded["dim_broker"] = self.replace(dim_broker, b)
        if not cust.empty:
            orph(cust, "customer_id", "broker_id", set(brokers["broker_id"]) if not brokers.empty else set(), "dim_broker", "customers", False)
            s = self.scd2_customers(cust)
            st.scd_new, st.scd_changed, st.scd_unchanged = s.scd_new, s.scd_changed, s.scd_unchanged
        cust_ids = set(cust["customer_id"]) if not cust.empty else set()
        pol_ok = orph(pol, "policy_id", "customer_id", cust_ids, "dim_customer", "policies", True)
        if not pol_ok.empty:
            p = pol_ok.drop(columns="updated_at").copy()
            p.insert(0, "policy_key", range(1, len(p) + 1))
            st.loaded["dim_policy"] = self.replace(dim_policy, p)
        pol_ids = set(pol_ok["policy_id"]) if not pol_ok.empty else set()
        claims_ok = orph(claims, "claim_id", "policy_id", pol_ids, "dim_policy", "claims", True)
        pay_ok = orph(pay, "payment_id", "policy_id", pol_ids, "dim_policy", "premium_payments", True)
        risk_ok = orph(risk, "assessment_id", "policy_id", pol_ids, "dim_policy", "risk_assessments", True)
        led_ok = orph(led, "ledger_id", "claim_id", set(claims_ok["claim_id"]) if not claims_ok.empty else set(), "fact_claim", "claim_ledger", True)
        for t, df, dt in ((fact_premium_payment, pay_ok, ["payment_date"]), (fact_claim, claims_ok, ["loss_date", "reported_date"]),
                          (fact_claim_ledger, led_ok, ["posting_date"]), (fact_risk_assessment, risk_ok, [])):
            if df.empty:
                st.loaded[t.name] = self.replace(t, df)      # empty: clears the table
                continue
            d = df.copy()
            for c in ("updated_at", "assessed_at"):
                if c in d.columns:
                    d[c] = naive_utc(d[c])
            st.loaded[t.name] = self.replace(t, d)
        self.replace(dq_orphans, pd.DataFrame(orphans, columns=["entity", "record_key", "missing_parent", "parent_id", "excluded_from_fact"])
                     .drop_duplicates(["entity", "record_key", "missing_parent"]))
        return st

    def run_sql_file(self, path: Path) -> list[tuple[str, pd.DataFrame]]:
        blocks, label, buf = [], None, []
        for line in Path(path).read_text().splitlines():
            if line.startswith("-- name:"):
                if label and "".join(buf).strip():
                    blocks.append((label, "\n".join(buf)))
                label, buf = line.split(":", 1)[1].strip(), []
            elif label:
                buf.append(line)
        if label and "".join(buf).strip():
            blocks.append((label, "\n".join(buf)))
        out = []
        with self.engine.connect() as c:
            for n, q in blocks:
                out.append((n, pd.read_sql_query(text(q.strip().rstrip(";")), c)))
        return out


__all__ = ["Warehouse", "LoadStats", "make_engine", "date", "datetime"]
