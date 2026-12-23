"""Validation + standardisation, one function per entity: raw string frame -> (clean frame, rejects, fix counters).

Policy: REJECT a record only when a field the business cannot do without is unusable (missing name, unparseable or
impossible date, non-positive money, unknown product ...); FIX what is recoverable and unambiguous (case, whitespace,
phone and province formats, `R 1,250.50`, dd/mm/yyyy); KEEP-but-flag what is merely suspicious (invalid e-mail becomes
NULL with the raw value retained) - those are measured by the data-quality rules, not hidden. Rejected rows keep their raw
JSON and machine-readable reason codes in quarantine; nothing is dropped silently.

Dates: ISO `YYYY-MM-DD`, `DD/MM/YYYY` and `DD Mon YYYY` are accepted. US-style `MM/DD/YYYY` is NOT supported and cannot be
told apart from DD/MM for days <= 12 - an ambiguity a real project resolves with the source owner, not with a guess.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from functools import lru_cache

import pandas as pd

from insureint.constants import (
    ALL_CLAIM_TYPES,
    BROKER_STATUSES,
    CLAIM_STATUSES,
    PAYMENT_METHODS,
    PAYMENT_STATUSES,
    POLICY_STATUSES,
    PRODUCTS,
    PROVINCES,
    RISK_BANDS,
    SOURCES,
)

RE_CUST = re.compile(r"^C\d{6}$")
RE_POL = re.compile(r"^P\d{7}$")
RE_CLAIM = re.compile(r"^CL\d{7}$")
RE_PAY = re.compile(r"^PAY\d{8}$")
RE_GL = re.compile(r"^GL\d{8}$")
RE_BRK = re.compile(r"^B\d{3}$")
RE_RA = re.compile(r"^RA\d{7}$")
RE_FSP = re.compile(r"^FSP\d{5}$")
RE_EMAIL = re.compile(r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)+$")
RE_PERIOD = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
DATE_FORMATS = ("%Y-%m-%d", "%d/%m/%Y", "%d %b %Y")
PROV_LOOKUP = {**{k.lower(): v for k, v in PROVINCES.items()}, **{v.lower(): v for v in PROVINCES.values()},
               "kwazulu natal": "KwaZulu-Natal"}


@dataclass
class Cleaned:
    clean: pd.DataFrame
    rejects: pd.DataFrame
    fixes: dict[str, int] = field(default_factory=dict)
    duplicates_dropped: int = 0
    rows_in: int = 0


def _s(v) -> str | None:
    if v is None or (isinstance(v, float) and v != v) or v is pd.NA:
        return None
    t = str(v).strip()
    return t or None


@lru_cache(maxsize=100_000)
def parse_date(v: str | None) -> date | None:
    t = _s(v)
    if t is None:
        return None
    if re.match(r"^\d{4}-\d{2}-\d{2}T", t):          # a timestamp where a date is expected: take the date part
        t = t[:10]
    for f in DATE_FORMATS:
        try:
            return datetime.strptime(t, f).date()
        except ValueError:
            continue
    return None


def parse_ts(v) -> datetime | None:
    t = _s(v)
    if t is None:
        return None
    try:
        dt = datetime.fromisoformat(t.replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


def parse_money(v) -> float | None:
    """'R 1,250.50' / '1250.5' / 1250.5 -> 1250.5 (ROUND_HALF_UP to cents). Anything else -> None."""
    if isinstance(v, bool):
        return None
    t = _s(v)
    if t is None:
        return None
    t = re.sub(r"^R\s*", "", t.replace(" ", " ").strip(), flags=re.I).replace(",", "").replace(" ", "")
    if not re.match(r"^-?\d+(\.\d+)?$", t):
        return None
    try:
        return float(Decimal(t).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))
    except InvalidOperation:
        return None


def norm_phone(v) -> str | None:
    t = _s(v)
    if t is None:
        return None
    d = re.sub(r"\D", "", t)
    if d.startswith("27") and len(d) == 11:
        d = d[2:]
    elif d.startswith("0") and len(d) == 10:
        d = d[1:]
    return f"+27{d}" if len(d) == 9 else None


def norm_province(v) -> str | None:
    t = _s(v)
    return PROV_LOOKUP.get(re.sub(r"\s+", " ", t.lower())) if t else None


def _reject(df_raw: pd.DataFrame, mask_reasons: list[list[str]], key: str | None, entity: str) -> pd.DataFrame:
    rows = []
    for i, reasons in enumerate(mask_reasons):
        if not reasons:
            continue
        raw = {k: (None if (isinstance(v, float) and v != v) else v) for k, v in df_raw.iloc[i].to_dict().items()}
        rows.append({"entity": entity, "batch_id": raw.pop("_batch_id", None), "row_no": i, "record_key": _s(raw.get(key)) if key else None,
                     "reasons": ",".join(reasons), "raw_json": json.dumps(raw, default=str)[:4000]})
    return pd.DataFrame(rows, columns=["entity", "batch_id", "row_no", "record_key", "reasons", "raw_json"])


def _prep(df: pd.DataFrame, entity: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Apply the source->canonical column renames; split off un-parseable JSON lines as rejects."""
    spec = SOURCES[entity]
    bad = pd.DataFrame()
    if "_bad_line" in df.columns:
        bad_mask = df["_bad_line"].notna()
        bad = pd.DataFrame({"entity": entity, "batch_id": df.loc[bad_mask, "_batch_id"], "row_no": df.index[bad_mask], "record_key": None,
                            "reasons": "malformed_json", "raw_json": df.loc[bad_mask, "_bad_line"]})
        df = df[~bad_mask].drop(columns="_bad_line").reset_index(drop=True)
    return df.rename(columns=spec["rename"]), bad


def _finish(entity: str, df: pd.DataFrame, bad: pd.DataFrame, reasons: list[list[str]], key: str, out: pd.DataFrame, order: str | None,
            fixes: dict, rows_in: int) -> Cleaned:
    rej = pd.concat([_reject(df, reasons, key, entity), bad], ignore_index=True)
    ok = pd.Series([not r for r in reasons], index=df.index) if len(df) else pd.Series([], dtype=bool)
    clean = out[ok.values].copy() if len(out) else out
    before = len(clean)
    if len(clean):
        if order:
            clean = clean.sort_values(order, kind="stable")
        clean = clean.drop_duplicates(key, keep="last" if order else "first")
    return Cleaned(clean.reset_index(drop=True), rej, fixes, before - len(clean), rows_in)


def _count_fix(raw: pd.Series, new: pd.Series) -> int:
    return int(sum(1 for a, b in zip(raw, new, strict=True) if _s(a) is not None and b is not None and _s(a) != str(b)))


# ------------------------------------------------------------------------------------------------------------ entities
def clean_customers(df0: pd.DataFrame, today: date | None = None) -> Cleaned:
    today = today or date.today()
    df, bad = _prep(df0, "customers")
    reasons, rows = [], []
    for r in df.itertuples():
        why = []
        cid = _s(r.customer_id)
        if cid is None or not RE_CUST.match(cid):
            why.append("invalid_customer_id")
        fn, ln = _s(r.first_name), _s(r.last_name)
        if not fn or not ln:
            why.append("missing_name")
        dob = parse_date(r.date_of_birth)
        if dob is None or dob > today or (today - dob).days > 120 * 365:
            why.append("invalid_dob")
        upd = parse_ts(r.updated_at)
        if upd is None:
            why.append("invalid_updated_at")
        em = (_s(r.email) or "").lower()
        reasons.append(why)
        rows.append({"customer_id": cid, "first_name": fn.title() if fn else None, "last_name": ln, "email": em if RE_EMAIL.match(em) else None,
                     "email_raw": _s(r.email), "phone": norm_phone(r.phone), "phone_raw": _s(r.phone), "date_of_birth": dob,
                     "province": norm_province(r.province), "province_raw": _s(r.province),
                     "postal_code": _s(r.postal_code) if _s(r.postal_code) and re.match(r"^\d{4}$", _s(r.postal_code)) else None,
                     "broker_id": (_s(r.broker_id) or "").upper() or None, "updated_at": upd})
    out = pd.DataFrame(rows)
    fixes = {}
    if len(out):
        fixes = {"phone_standardised": _count_fix(df["phone"], out["phone"]), "province_standardised": _count_fix(df["province"], out["province"]),
                 "dob_reformatted": int(sum(1 for a in df["date_of_birth"] if _s(a) and not re.match(r"^\d{4}-\d{2}-\d{2}$", _s(a)) and parse_date(a))),
                 "email_nulled_invalid": int((out["email"].isna() & out["email_raw"].notna()).sum())}
    return _finish("customers", df, bad, reasons, "customer_id", out, "updated_at", fixes, len(df0))


def clean_brokers(df0: pd.DataFrame) -> Cleaned:
    df, bad = _prep(df0, "brokers")
    reasons, rows = [], []
    for r in df.itertuples():
        why = []
        if not RE_BRK.match(_s(r.broker_id) or ""):
            why.append("invalid_broker_id")
        if not _s(r.name):
            why.append("missing_name")
        if not RE_FSP.match(_s(r.fsp_number) or ""):
            why.append("invalid_fsp")
        try:
            cr = float(r.commission_rate)
            if not 0 <= cr <= 0.30:
                why.append("commission_out_of_range")
        except (TypeError, ValueError):
            cr = None
            why.append("commission_out_of_range")
        st = (_s(r.status) or "").upper()
        if st not in BROKER_STATUSES:
            why.append("invalid_status")
        upd = parse_ts(r.updated_at)
        if upd is None:
            why.append("invalid_updated_at")
        reasons.append(why)
        rows.append({"broker_id": _s(r.broker_id), "name": _s(r.name), "fsp_number": _s(r.fsp_number), "commission_rate": cr,
                     "region": _s(r.region), "status": st, "updated_at": upd})
    return _finish("brokers", df, bad, reasons, "broker_id", pd.DataFrame(rows), "updated_at", {}, len(df0))


def clean_policies(df0: pd.DataFrame) -> Cleaned:
    df, bad = _prep(df0, "policies")
    reasons, rows = [], []
    for r in df.itertuples():
        why = []
        if not RE_POL.match(_s(r.policy_id) or ""):
            why.append("invalid_policy_id")
        if not RE_CUST.match(_s(r.customer_id) or ""):
            why.append("invalid_customer_id")
        prod = (_s(r.product) or "").upper()
        if prod not in PRODUCTS:
            why.append("invalid_product")
        s, e = parse_date(r.start_date), parse_date(r.end_date)
        if s is None:
            why.append("invalid_start_date")
        if e is None:
            why.append("invalid_end_date")
        if s and e and e < s:
            why.append("end_before_start")
        si, mp = parse_money(r.sum_insured), parse_money(r.monthly_premium)
        if si is None or si <= 0:
            why.append("invalid_sum_insured")
        if mp is None or mp <= 0:
            why.append("non_positive_premium")
        st = (_s(r.status) or "").upper()
        if st not in POLICY_STATUSES:
            why.append("invalid_status")
        upd = parse_ts(r.updated_at)
        if upd is None:
            why.append("invalid_updated_at")
        reasons.append(why)
        rows.append({"policy_id": _s(r.policy_id), "customer_id": _s(r.customer_id), "product": prod, "start_date": s, "end_date": e,
                     "sum_insured": si, "monthly_premium": mp, "status": st, "broker_id": (_s(r.broker_id) or "").upper() or None, "updated_at": upd})
    out = pd.DataFrame(rows)
    fixes = {}
    if len(out):
        fixes = {"money_reformatted": int(sum(1 for a in df["monthly_premium"] if _s(a) and not re.match(r"^-?\d+(\.\d+)?$", _s(a)) and parse_money(a) is not None)),
                 "dates_reformatted": int(sum(1 for a in df["start_date"] if _s(a) and not re.match(r"^\d{4}-\d{2}-\d{2}$", _s(a)) and parse_date(a))),
                 "status_case_fixed": int(sum(1 for a in df["status"] if _s(a) and _s(a) != _s(a).upper()))}
    return _finish("policies", df, bad, reasons, "policy_id", out, "updated_at", fixes, len(df0))


def clean_claims(df0: pd.DataFrame) -> Cleaned:
    df, bad = _prep(df0, "claims")
    reasons, rows = [], []
    for r in df.itertuples():
        why = []
        if not RE_CLAIM.match(_s(r.claim_id) or ""):
            why.append("invalid_claim_id")
        if not RE_POL.match(_s(r.policy_id) or ""):
            why.append("invalid_policy_id")
        ld, rd = parse_date(r.loss_date), parse_date(r.reported_date)
        if ld is None:
            why.append("invalid_loss_date")
        if rd is None:
            why.append("invalid_reported_date")
        if ld and rd and ld > rd:
            why.append("loss_after_report")
        amts = {k: parse_money(getattr(r, k)) for k in ("amount_claimed", "amount_approved", "amount_paid", "reserve")}
        if any(v is None for v in amts.values()):
            why.append("unparseable_amount")
        elif any(v < 0 for v in amts.values()):
            why.append("negative_amount")
        st = (_s(r.status) or "").upper()
        if st not in CLAIM_STATUSES:
            why.append("invalid_status")
        ct = (_s(r.claim_type) or "").upper()
        if ct not in ALL_CLAIM_TYPES:
            why.append("invalid_claim_type")
        upd = parse_ts(r.updated_at)
        if upd is None:
            why.append("invalid_updated_at")
        reasons.append(why)
        rows.append({"claim_id": _s(r.claim_id), "policy_id": _s(r.policy_id), "loss_date": ld, "reported_date": rd, "claim_type": ct, **amts,
                     "status": st, "updated_at": upd})
    return _finish("claims", df, bad, reasons, "claim_id", pd.DataFrame(rows), "updated_at", {}, len(df0))


def clean_premium_payments(df0: pd.DataFrame) -> Cleaned:
    df, bad = _prep(df0, "premium_payments")
    reasons, rows = [], []
    for r in df.itertuples():
        why = []
        if not RE_PAY.match(_s(r.payment_id) or ""):
            why.append("invalid_payment_id")
        if not RE_POL.match(_s(r.policy_id) or ""):
            why.append("invalid_policy_id")
        d = parse_date(r.payment_date)
        if d is None:
            why.append("invalid_payment_date")
        amt = parse_money(r.amount)
        if amt is None:
            why.append("unparseable_amount")
        elif amt <= 0:
            why.append("non_positive_amount")
        st = (_s(r.status) or "").upper()
        if st not in PAYMENT_STATUSES:
            why.append("invalid_status")
        me = (_s(r.method) or "").upper()
        if me not in PAYMENT_METHODS:
            why.append("invalid_method")
        per = _s(r.period)
        if per is None or not RE_PERIOD.match(per):
            why.append("invalid_period")
        reasons.append(why)
        rows.append({"payment_id": _s(r.payment_id), "policy_id": _s(r.policy_id), "payment_date": d, "amount": amt, "method": me, "status": st, "period": per})
    return _finish("premium_payments", df, bad, reasons, "payment_id", pd.DataFrame(rows), None, {}, len(df0))


def clean_claim_ledger(df0: pd.DataFrame) -> Cleaned:
    df, bad = _prep(df0, "claim_ledger")
    reasons, rows = [], []
    for r in df.itertuples():
        why = []
        if not RE_GL.match(_s(r.ledger_id) or ""):
            why.append("invalid_ledger_id")
        if not RE_CLAIM.match(_s(r.claim_id) or ""):
            why.append("invalid_claim_id")
        d = parse_date(r.posting_date)
        if d is None:
            why.append("invalid_posting_date")
        amt = parse_money(r.amount)
        if amt is None:
            why.append("unparseable_amount")
        reasons.append(why)
        rows.append({"ledger_id": _s(r.ledger_id), "claim_id": _s(r.claim_id), "posting_date": d, "amount": amt, "account_code": _s(r.account_code)})
    return _finish("claim_ledger", df, bad, reasons, "ledger_id", pd.DataFrame(rows), None, {}, len(df0))


def clean_risk_assessments(df0: pd.DataFrame) -> Cleaned:
    df, bad = _prep(df0, "risk_assessments")
    reasons, rows = [], []
    for r in df.itertuples():
        why = []
        if not RE_RA.match(_s(r.assessment_id) or ""):
            why.append("invalid_assessment_id")
        if not RE_POL.match(_s(r.policy_id) or ""):
            why.append("invalid_policy_id")
        try:
            sc = float(r.risk_score)
            if not 0 <= sc <= 100:
                why.append("score_out_of_range")
        except (TypeError, ValueError):
            sc = None
            why.append("score_out_of_range")
        band = (_s(r.risk_band) or "").upper()
        if band not in RISK_BANDS:
            why.append("invalid_band")
        at, upd = parse_ts(r.assessed_at), parse_ts(r.updated_at)
        if at is None or upd is None:
            why.append("invalid_timestamp")
        reasons.append(why)
        rows.append({"assessment_id": _s(r.assessment_id), "policy_id": _s(r.policy_id), "assessed_at": at, "risk_score": sc, "risk_band": band,
                     "assessor": _s(r.assessor), "updated_at": upd})
    return _finish("risk_assessments", df, bad, reasons, "assessment_id", pd.DataFrame(rows), "updated_at", {}, len(df0))


CLEANERS = {"customers": clean_customers, "brokers": clean_brokers, "policies": clean_policies, "claims": clean_claims,
            "premium_payments": clean_premium_payments, "claim_ledger": clean_claim_ledger, "risk_assessments": clean_risk_assessments}
KEYS = {"customers": "customer_id", "brokers": "broker_id", "policies": "policy_id", "claims": "claim_id", "premium_payments": "payment_id",
        "claim_ledger": "ledger_id", "risk_assessments": "assessment_id"}
VERSIONED = {"customers", "brokers", "policies", "claims", "risk_assessments"}    # carry updated_at: latest version wins
