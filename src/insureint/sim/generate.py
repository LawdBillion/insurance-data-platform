"""Synthetic insurance source systems with LABELLED data problems.

ALL DATA IS SYNTHETIC (seeded RNG). A clean "world" (brokers, customers, policies, premium payments, claims, a finance
ledger, risk assessments) is built first, then rendered into the shapes the source systems would really deliver:

  customer / broker / risk-assessment CHANGE FEEDS  -> SQLite store behind the mock REST API (sim/api.py)
  policies CSV, claims JSONL (camelCase), premium CSV, finance claim-ledger CSV -> an inbox directory

Realistic problems are injected, each with a label, and the exact injected counts are written to
`sim/ground_truth.json`. Tests and `ins demo` compare what the pipeline detects with what was injected. That is a
self-check on synthetic data (it proves the checks fire), NOT a claim about accuracy on real insurer data.

Injection rule: a problem is either an EXTRA row (new id) or a mutation of exactly one distinct existing row, so each
label has one predictable downstream effect and labels never interact.
"""

from __future__ import annotations

import calendar
import json
import random
import sqlite3
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd

from insureint.constants import CLAIM_TYPES, PROVINCES, risk_band

FIRST = ["Thabo", "Lerato", "Sipho", "Naledi", "Pieter", "Anele", "Zanele", "Johan", "Nomsa", "Kabelo", "Ayanda", "Riaan", "Lindiwe",
         "Tshepo", "Michelle", "Sanele", "Palesa", "Werner", "Busisiwe", "Mpho", "Fatima", "Dineo", "Kagiso", "Chantal", "Themba"]
LAST = ["Nkosi", "Dlamini", "Naidoo", "Botha", "Mokoena", "Pillay", "Van der Merwe", "Khumalo", "Sithole", "Molefe", "Smith", "Zulu",
        "Mahlangu", "Govender", "Venter", "Ndlovu", "Radebe", "Jacobs", "Maseko", "Cele", "Mthembu", "Petersen", "Baloyi"]
BROKER_NAMES = ["Highveld Cover", "Cape Shield", "Madiba Risk", "Karoo Assurance", "Jozi Brokers", "Coastline Insure", "Savanna Risk",
                "Table Bay Brokers", "Drakensberg Cover", "Limpopo Protect"]
PRICE = {"MOTOR": (600, 2500, 80_000, 600_000), "HOME": (250, 1200, 500_000, 3_000_000),
         "LIFE": (150, 900, 200_000, 3_000_000), "FUNERAL": (80, 400, 20_000, 100_000)}
PROV_VARIANTS = {"GP": ["GP", "Gauteng", "gauteng", " GAUTENG "], "WC": ["WC", "Western Cape", "western cape"],
                 "KZN": ["KZN", "KwaZulu-Natal", "kwazulu natal", "Kwazulu-Natal"], "EC": ["EC", "Eastern Cape"],
                 "FS": ["FS", "Free State"], "LP": ["LP", "Limpopo"], "MP": ["MP", "Mpumalanga"], "NW": ["NW", "North West"],
                 "NC": ["NC", "Northern Cape"]}

# per-label injection counts as a share of the clean rows of the entity they hit (minimum 2 so small worlds still exercise them)
RATES = {
    "customers": {"invalid_email": 0.02, "unknown_broker": 0.015, "missing_name": 0.01, "invalid_dob": 0.01, "stale_duplicate": 0.02},
    "policies": {"unknown_customer": 0.01, "end_before_start": 0.008, "non_positive_premium": 0.006, "invalid_product": 0.005, "duplicate_row": 0.02},
    "claims": {"unknown_policy": 0.04, "loss_outside_cover": 0.03, "exceeds_sum_insured": 0.03, "paid_exceeds_approved": 0.03,
               "approved_exceeds_claimed": 0.03, "loss_after_report": 0.03, "negative_amount": 0.02, "duplicate_row": 0.03,
               "ledger_mismatch": 0.04, "missing_ledger": 0.04, "ledger_orphan": 0.04},
    "premium_payments": {"unknown_policy": 0.002, "negative_amount": 0.001, "duplicate_payment_id": 0.003, "duplicate_period": 0.003},
    "risk_assessments": {"score_out_of_range": 0.01, "band_mismatch": 0.02},
}


def add_months(d: date, k: int) -> date:
    m = d.month - 1 + k
    y, m = d.year + m // 12, m % 12 + 1
    return date(y, m, min(d.day, calendar.monthrange(y, m)[1]))


def iso(ts: datetime) -> str:
    return ts.strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass
class Sim:
    """Mutable generator state; the clean world is persisted under sim_dir/world so `advance` can extend it."""
    sim_dir: Path
    seed: int = 42
    rng: random.Random = field(init=False)

    def __post_init__(self):
        self.sim_dir = Path(self.sim_dir)
        self.rng = random.Random(self.seed)

    # ------------------------------------------------------------------ paths
    @property
    def inbox(self) -> Path: return self.sim_dir / "inbox"
    @property
    def api_db(self) -> Path: return self.sim_dir / "api_store.db"
    @property
    def world_dir(self) -> Path: return self.sim_dir / "world"
    @property
    def truth_file(self) -> Path: return self.sim_dir / "ground_truth.json"
    @property
    def state_file(self) -> Path: return self.sim_dir / "state.json"


# ---------------------------------------------------------------------------------------------------------------- clean world
def _money(x: float) -> float:
    return round(x + 1e-9, 2)


def build_world(n_customers: int, seed: int, as_of: date, n_brokers: int = 12) -> dict[str, pd.DataFrame]:
    r = random.Random(seed)
    t0 = datetime.combine(as_of - timedelta(days=1100), datetime.min.time())
    brokers = pd.DataFrame([{"broker_id": f"B{i + 1:03d}", "name": f"{r.choice(BROKER_NAMES)} {i + 1}",
                             "fsp_number": f"FSP{r.randint(10000, 99999)}", "commission_rate": round(r.uniform(0.05, 0.20), 2),
                             "region": r.choice(list(PROVINCES.values())), "status": "ACTIVE", "updated_at": iso(t0)} for i in range(n_brokers)])
    customers, policies = [], []
    pid = 0
    for i in range(n_customers):
        first, last = r.choice(FIRST), r.choice(LAST)
        created = datetime.combine(as_of - timedelta(days=r.randint(40, 1090)), datetime.min.time()) + timedelta(hours=r.randint(7, 17))
        customers.append({"customer_id": f"C{i + 1:06d}", "first_name": first, "last_name": last,
                          "email": f"{first}.{last}{i + 1}@example.co.za".lower().replace(" ", ""),
                          "phone": f"+27{r.choice(['82', '83', '71', '72', '60', '84'])}{r.randint(1000000, 9999999)}",
                          "date_of_birth": (as_of - timedelta(days=r.randint(20 * 365, 75 * 365))).isoformat(),
                          "province": r.choice(list(PROVINCES)), "postal_code": f"{r.randint(1, 9999):04d}",
                          "broker_id": r.choice(brokers["broker_id"]), "updated_at": iso(created), "created": created.date().isoformat()})
        for _ in range(r.choices([1, 2, 3], weights=[55, 33, 12])[0]):
            pid += 1
            prod = r.choice(list(PRICE))
            lo, hi, silo, sihi = PRICE[prod]
            start = max(created.date(), as_of - timedelta(days=r.randint(5, 1050)))
            policies.append({"policy_id": f"P{pid:07d}", "customer_id": f"C{i + 1:06d}", "product": prod, "start_date": start.isoformat(),
                             "end_date": (add_months(start, 12) - timedelta(days=1)).isoformat(),
                             "sum_insured": _money(r.randint(silo // 1000, sihi // 1000) * 1000),
                             "monthly_premium": _money(r.randint(lo * 100, hi * 100) / 100), "status": "ACTIVE",
                             "broker_id": customers[-1]["broker_id"], "updated_at": iso(datetime.combine(start, datetime.min.time())),
                             "term_end": None})
    pol = pd.DataFrame(policies)
    # status: cancelled/lapsed policies stop at a date inside the term; policies past their end are EXPIRED
    for ix in pol.index:
        s, e = date.fromisoformat(pol.at[ix, "start_date"]), date.fromisoformat(pol.at[ix, "end_date"])
        u = r.random()
        if e < as_of:
            pol.at[ix, "status"], pol.at[ix, "term_end"] = "EXPIRED", e.isoformat()
        elif u < 0.07 and (as_of - s).days > 60:
            pol.at[ix, "status"], pol.at[ix, "term_end"] = "CANCELLED", (s + timedelta(days=r.randint(45, (as_of - s).days))).isoformat()
        elif u < 0.14 and (as_of - s).days > 60:
            pol.at[ix, "status"], pol.at[ix, "term_end"] = "LAPSED", (s + timedelta(days=r.randint(45, (as_of - s).days))).isoformat()
        else:
            pol.at[ix, "term_end"] = e.isoformat()
    cust = pd.DataFrame(customers)
    world = {"brokers": brokers, "customers": cust, "policies": pol}
    world["premium_payments"] = _make_payments(pol, as_of, None, r, 0)
    world["claims"], world["claim_ledger"] = _make_claims(pol, as_of, r, 0)
    world["risk_assessments"] = _make_risk(pol, r, 0)
    return world


def due_dates(start: date, term_end: date, lo_exclusive: date | None, hi: date) -> list[date]:
    out, k = [], 0
    while True:
        d = add_months(start, k)
        if d > min(term_end, hi):
            break
        if lo_exclusive is None or d > lo_exclusive:
            out.append(d)
        k += 1
    return out


def _make_payments(pol: pd.DataFrame, as_of: date, after: date | None, r: random.Random, seq0: int) -> pd.DataFrame:
    rows, n = [], seq0
    for p in pol.itertuples():
        for d in due_dates(date.fromisoformat(p.start_date), date.fromisoformat(p.term_end), after, as_of):
            n += 1
            u = r.random()
            rows.append({"payment_id": f"PAY{n:08d}", "policy_id": p.policy_id, "payment_date": d.isoformat(), "amount": p.monthly_premium,
                         "method": r.choices(["DEBIT_ORDER", "EFT", "CARD"], weights=[70, 20, 10])[0],
                         "status": "SUCCESS" if u < 0.95 else "FAILED" if u < 0.985 else "REVERSED", "period": f"{d:%Y-%m}"})
    return pd.DataFrame(rows, columns=["payment_id", "policy_id", "payment_date", "amount", "method", "status", "period"])


def _make_claims(pol: pd.DataFrame, as_of: date, r: random.Random, seq0: int, only: pd.DataFrame | None = None,
                 share: float = 0.10) -> tuple[pd.DataFrame, pd.DataFrame]:
    rows, ledger, n, g = [], [], seq0, 0
    src = pol if only is None else only
    for p in src.itertuples():
        if r.random() > share:
            continue
        s, e = date.fromisoformat(p.start_date), date.fromisoformat(p.term_end)
        if (min(e, as_of) - s).days < 20:
            continue
        loss = s + timedelta(days=r.randint(5, (min(e, as_of) - s).days - 3))
        rep = min(as_of, loss + timedelta(days=r.randint(0, 25)))
        n += 1
        claimed = _money(p.sum_insured * r.uniform(0.02, 0.5))
        u = r.random()
        status = "OPEN" if u < 0.25 else "APPROVED" if u < 0.40 else "PAID" if u < 0.85 else "REJECTED" if u < 0.95 else "CLOSED"
        approved = 0.0 if status in ("OPEN", "REJECTED") else _money(claimed * r.uniform(0.7, 1.0))
        paid = approved if status in ("PAID", "CLOSED") else 0.0
        reserve = _money(claimed * 0.8) if status == "OPEN" else _money(approved - paid) if status == "APPROVED" else 0.0
        upd = datetime.combine(min(as_of, rep + timedelta(days=r.randint(1, 40))), datetime.min.time()) + timedelta(hours=r.randint(8, 16))
        rows.append({"claim_id": f"CL{n:07d}", "policy_id": p.policy_id, "loss_date": loss.isoformat(), "reported_date": rep.isoformat(),
                     "claim_type": r.choice(CLAIM_TYPES[p.product]), "amount_claimed": claimed, "amount_approved": approved,
                     "amount_paid": paid, "reserve": reserve, "status": status, "updated_at": iso(upd)})
        if paid > 0:
            k = r.choice([1, 1, 2])
            parts = [_money(paid / k)] * (k - 1)
            parts.append(_money(paid - sum(parts)))
            for amt in parts:
                g += 1
                ledger.append({"ledger_id": f"GL{seq0 + g:08d}", "claim_id": f"CL{n:07d}", "posting_date": min(as_of, upd.date()).isoformat(),
                               "amount": amt, "account_code": "CLM-PAID"})
    return (pd.DataFrame(rows, columns=["claim_id", "policy_id", "loss_date", "reported_date", "claim_type", "amount_claimed", "amount_approved",
                                        "amount_paid", "reserve", "status", "updated_at"]),
            pd.DataFrame(ledger, columns=["ledger_id", "claim_id", "posting_date", "amount", "account_code"]))


def _make_risk(pol: pd.DataFrame, r: random.Random, seq0: int) -> pd.DataFrame:
    rows = []
    for i, p in enumerate(pol.itertuples(), start=1):
        score = round(min(100, max(0, r.gauss(45, 20))), 1)
        at = datetime.combine(date.fromisoformat(p.start_date) - timedelta(days=r.randint(1, 10)), datetime.min.time()) + timedelta(hours=10)
        rows.append({"assessment_id": f"RA{seq0 + i:07d}", "policy_id": p.policy_id, "assessed_at": iso(at), "risk_score": score,
                     "risk_band": risk_band(score), "assessor": r.choice(["UW-Anele", "UW-Pieter", "UW-Nomsa", "AUTO-SCORE"]), "updated_at": iso(at)})
    return pd.DataFrame(rows)


# ---------------------------------------------------------------------------------------------------------------- injection
def _counts(rates: dict[str, float], n: int) -> dict[str, int]:
    return {k: max(2, round(n * v)) if n >= 50 else (1 if n >= 10 else 0) for k, v in rates.items()}


def _fmt_date(r: random.Random, iso_d: str) -> str:
    d = date.fromisoformat(iso_d)
    return r.choices([d.isoformat(), d.strftime("%d/%m/%Y"), d.strftime("%d %b %Y")], weights=[60, 30, 10])[0]


def _fmt_money(r: random.Random, x: float) -> str:
    return r.choices([f"{x:.2f}", f"R {x:,.2f}", f"R{x:,.0f}" if float(x).is_integer() else f"{x:.2f}"], weights=[70, 25, 5])[0]


def _fmt_phone(r: random.Random, p: str) -> str:
    n = p[3:]
    return r.choice([p, f"0{n[:2]} {n[2:5]} {n[5:]}", f"{p[1:]}", f"0{n[:2]}-{n[2:5]}-{n[5:]}", f"({p[:3]}) {n[:2]} {n[2:]}"])


def dirty_customers(world: dict, rng: random.Random, only_ids: set[str] | None = None) -> list[dict]:
    """-> change-feed rows (all string values) for the API store."""
    df = world["customers"] if only_ids is None else world["customers"][world["customers"].customer_id.isin(only_ids)]
    rows = []
    for c in df.itertuples():
        rows.append({"customer_id": c.customer_id, "first_name": c.first_name, "last_name": c.last_name, "email": c.email,
                     "phone": _fmt_phone(rng, c.phone), "date_of_birth": _fmt_date(rng, c.date_of_birth),
                     "province": rng.choice(PROV_VARIANTS[c.province]), "postal_code": c.postal_code, "broker_id": c.broker_id,
                     "updated_at": c.updated_at})
    return rows


def inject_customers(rows: list[dict], rng: random.Random, truth: dict, next_id: int) -> list[dict]:
    n = len(rows)
    cnt = _counts(RATES["customers"], n)
    idx = rng.sample(range(n), min(n, cnt["invalid_email"] + cnt["unknown_broker"] + cnt["stale_duplicate"]))
    i = 0
    for k in range(cnt["invalid_email"]):
        rows[idx[i]]["email"] = rng.choice(["not-an-email", "john@", "@example.com", "jane doe@example.com"]); i += 1
    for k in range(cnt["unknown_broker"]):
        rows[idx[i]]["broker_id"] = "B999"; i += 1
    stale = []
    for k in range(cnt["stale_duplicate"]):
        old = dict(rows[idx[i]])
        old["province"] = rng.choice(PROV_VARIANTS[rng.choice(list(PROVINCES))])
        old["updated_at"] = iso(datetime.fromisoformat(old["updated_at"].replace("Z", "")) - timedelta(days=30)); i += 1
        stale.append(old)
    extra = []
    for k in range(cnt["missing_name"]):
        next_id += 1
        extra.append({**rows[0], "customer_id": f"C{next_id:06d}", "first_name": "", "email": f"anon{next_id}@example.co.za"})
    for k in range(cnt["invalid_dob"]):
        next_id += 1
        extra.append({**rows[1], "customer_id": f"C{next_id:06d}", "email": f"dob{next_id}@example.co.za",
                      "date_of_birth": rng.choice(["31/02/1980", "not a date", (date.today() + timedelta(days=400)).isoformat(), "1800-01-01"])})
    for k, v in cnt.items():
        truth["customers"][k] = truth["customers"].get(k, 0) + v
    return [*rows, *stale, *extra]


def dirty_policies(df: pd.DataFrame, rng: random.Random) -> pd.DataFrame:
    out = df[["policy_id", "customer_id", "product", "start_date", "end_date", "sum_insured", "monthly_premium", "status", "broker_id", "updated_at"]].copy()
    out["start_date"] = [_fmt_date(rng, v) for v in out["start_date"]]
    out["end_date"] = [_fmt_date(rng, v) for v in out["end_date"]]
    out["sum_insured"] = [_fmt_money(rng, v) for v in out["sum_insured"]]
    out["monthly_premium"] = [_fmt_money(rng, v) for v in out["monthly_premium"]]
    out["status"] = [rng.choice([s, s.title(), f" {s} ", s.lower()]) for s in out["status"]]
    return out.rename(columns={"updated_at": "last_modified"})


def inject_policies(out: pd.DataFrame, rng: random.Random, truth: dict, customers: list[str], next_id: int) -> pd.DataFrame:
    cnt = _counts(RATES["policies"], len(out))
    base = out.iloc[0].to_dict()
    extra = []

    def new(**kw):
        nonlocal next_id
        next_id += 1
        extra.append({**base, "policy_id": f"P{next_id:07d}", "customer_id": customers[0], "product": "MOTOR", "status": "ACTIVE", **kw})
    for _ in range(cnt["unknown_customer"]): new(customer_id="C999999", start_date="2026-01-01", end_date="2026-12-31")
    for _ in range(cnt["end_before_start"]): new(start_date="2026-05-01", end_date="2026-04-01")
    for _ in range(cnt["non_positive_premium"]): new(monthly_premium=rng.choice(["0", "-150.00", "R -20.00"]), start_date="2026-01-01", end_date="2026-12-31")
    for _ in range(cnt["invalid_product"]): new(product=rng.choice(["PET", "YACHT", ""]), start_date="2026-01-01", end_date="2026-12-31")
    dups = out.sample(min(len(out), cnt["duplicate_row"]), random_state=rng.randint(0, 10**6))
    res = pd.concat([out, pd.DataFrame(extra), dups], ignore_index=True)
    for k, v in cnt.items():
        truth["policies"][k] = truth["policies"].get(k, 0) + v
    return res


def dirty_claims(df: pd.DataFrame) -> list[dict]:
    rows = []
    for c in df.itertuples():
        rows.append({"claimId": c.claim_id, "policyId": c.policy_id, "lossDate": c.loss_date, "reportedDate": c.reported_date, "claimType": c.claim_type,
                     "amountClaimed": c.amount_claimed, "amountApproved": c.amount_approved, "amountPaid": c.amount_paid, "reserve": c.reserve,
                     "status": c.status, "lastUpdated": c.updated_at})
    return rows


def dirty_payments(df: pd.DataFrame, rng: random.Random) -> pd.DataFrame:
    out = df.rename(columns={"payment_id": "payment_ref", "policy_id": "policy_no"}).copy()
    out["payment_date"] = [_fmt_date(rng, v) for v in out["payment_date"]]
    out["amount"] = [_fmt_money(rng, v) for v in out["amount"]]
    out["status"] = [rng.choice([s, s.lower()]) for s in out["status"]]
    return out[["payment_ref", "policy_no", "payment_date", "amount", "method", "status", "period"]]


def dirty_ledger(df: pd.DataFrame) -> pd.DataFrame:
    return df.rename(columns={"claim_id": "claim_ref", "amount": "amount_zar"})[["ledger_id", "claim_ref", "posting_date", "amount_zar", "account_code"]]


# ---------------------------------------------------------------------------------------------------------------- output
def _write_api(db: Path, tables: dict[str, list[dict]]) -> None:
    db.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(db)
    try:
        for name, rows in tables.items():
            if not rows:
                continue
            cols = list(rows[0])
            con.execute(f"CREATE TABLE IF NOT EXISTS {name} ({', '.join(c + ' TEXT' for c in cols)})")
            con.executemany(f"INSERT INTO {name} ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})",
                            [tuple(None if (v is None or v != v) else str(v) for v in (row[c] for c in cols)) for row in rows])
        con.commit()
    finally:
        con.close()


def _write_files(inbox: Path, tag: str, policies: pd.DataFrame | None, claims: list[dict] | None, payments: pd.DataFrame | None,
                 ledger: pd.DataFrame | None) -> None:
    inbox.mkdir(parents=True, exist_ok=True)
    for name, df in (("policies", policies), ("premiums", payments), ("claim_ledger", ledger)):
        if df is not None and len(df):
            tmp = inbox / f".{name}_{tag}.tmp"
            df.to_csv(tmp, index=False)
            tmp.replace(inbox / f"{name}_{tag}.csv")      # atomic publish: the pipeline never reads half a file
    if claims:
        tmp = inbox / f".claims_{tag}.tmp"
        tmp.write_text("\n".join(json.dumps(c) for c in claims) + "\n")
        tmp.replace(inbox / f"claims_{tag}.jsonl")


def _bump(truth: dict, entity: str, label: str, n: int) -> None:
    truth[entity][label] = truth[entity].get(label, 0) + n


def generate(sim_dir: Path, n_customers: int = 1000, seed: int = 42, as_of: date | None = None) -> dict:
    """Create the initial state of every source system (day 0). Returns the injected ground truth."""
    as_of = as_of or date.today()
    sim = Sim(sim_dir, seed)
    rng = sim.rng
    world = build_world(n_customers, seed, as_of)
    truth: dict = {e: {} for e in RATES}
    truth["_meta"] = {"as_of": as_of.isoformat(), "seed": seed, "n_customers": n_customers}

    # ---- API change feeds
    cust_rows = inject_customers(dirty_customers(world, rng), rng, truth, n_customers)
    # ---- files: policies
    pol = inject_policies(dirty_policies(world["policies"], rng), rng, truth, list(world["customers"].customer_id), int(world["policies"].shape[0]) + 100)
    # ---- claims (mutations of distinct claims + extra rows)
    claims, ledger = world["claims"].copy(), world["claim_ledger"].copy()
    claims, ledger, extra_claims = inject_claims(claims, ledger, world["policies"], rng, truth)
    c_rows = dirty_claims(claims) + extra_claims
    # ---- premium payments
    pay = inject_payments(world["premium_payments"], rng, truth)
    # ---- risk assessments
    risk = inject_risk(world["risk_assessments"], rng, truth)
    # persist
    sim.world_dir.mkdir(parents=True, exist_ok=True)
    for k, v in world.items():
        v.to_parquet(sim.world_dir / f"{k}.parquet", index=False)
    claims.to_parquet(sim.world_dir / "claims_after_injection.parquet", index=False)
    tag = f"{as_of:%Y%m%d}"
    _write_api(sim.api_db, {"customers": cust_rows, "brokers": world["brokers"].to_dict("records"), "risk_assessments": risk.to_dict("records")})
    _write_files(sim.inbox, tag, pol, c_rows, dirty_payments(pay, rng), dirty_ledger(ledger))
    sim.truth_file.write_text(json.dumps(truth, indent=2, sort_keys=True))
    sim.state_file.write_text(json.dumps({"as_of": as_of.isoformat(), "months_advanced": 0, "seed": seed, "next_customer": n_customers + 1000,
                                          "next_policy": int(world["policies"].shape[0]) + 5000, "next_claim": 100000, "next_payment": 5_000_000,
                                          "next_gl": 100000, "next_ra": 100000}))
    return truth


def inject_claims(claims: pd.DataFrame, ledger: pd.DataFrame, policies: pd.DataFrame, rng: random.Random, truth: dict
                  ) -> tuple[pd.DataFrame, pd.DataFrame, list[dict]]:
    n = len(claims)
    cnt = _counts(RATES["claims"], n)
    used: set[str] = set()
    pol = policies.set_index("policy_id")

    def pick(mask, k):
        pool = [c for c in claims[mask].index if c not in used]
        chosen = rng.sample(pool, min(k, len(pool)))
        used.update(chosen)
        return chosen
    claims = claims.set_index("claim_id")
    paid_ids = claims.index[(claims.amount_paid > 0)]
    # mutations (each hits one distinct claim)
    for cid in pick(claims.index.isin(paid_ids), cnt["ledger_mismatch"]):
        ledger.loc[ledger.claim_id == cid, "amount"] = ledger.loc[ledger.claim_id == cid, "amount"] + rng.choice([-250.0, 100.0, 500.0])
        _bump(truth, "claims", "ledger_mismatch", 1)
    for cid in pick(claims.index.isin(paid_ids), cnt["missing_ledger"]):
        ledger = ledger[ledger.claim_id != cid]
        _bump(truth, "claims", "missing_ledger", 1)
    for cid in pick(claims.status.eq("PAID").values, cnt["paid_exceeds_approved"]):
        claims.at[cid, "amount_paid"] = _money(claims.at[cid, "amount_approved"] + 300.0)
        ix = ledger.index[ledger.claim_id == cid]
        part = _money(claims.at[cid, "amount_paid"] / len(ix))
        ledger.loc[ix, "amount"] = [part] * (len(ix) - 1) + [_money(claims.at[cid, "amount_paid"] - part * (len(ix) - 1))]
        _bump(truth, "claims", "paid_exceeds_approved", 1)
    for cid in pick(claims.status.eq("OPEN").values, cnt["approved_exceeds_claimed"]):
        claims.at[cid, "amount_approved"] = _money(claims.at[cid, "amount_claimed"] * 1.2)
        _bump(truth, "claims", "approved_exceeds_claimed", 1)
    for cid in pick(claims.status.isin(["OPEN", "REJECTED"]).values, cnt["exceeds_sum_insured"]):
        claims.at[cid, "amount_claimed"] = _money(pol.at[claims.at[cid, "policy_id"], "sum_insured"] * 1.5)
        claims.at[cid, "reserve"] = _money(claims.at[cid, "amount_claimed"] * 0.8) if claims.at[cid, "status"] == "OPEN" else 0.0
        _bump(truth, "claims", "exceeds_sum_insured", 1)
    for cid in pick(claims.status.isin(["OPEN", "REJECTED"]).values, cnt["loss_outside_cover"]):
        s = date.fromisoformat(pol.at[claims.at[cid, "policy_id"], "start_date"])
        claims.at[cid, "loss_date"] = (s - timedelta(days=40)).isoformat()
        claims.at[cid, "reported_date"] = (s - timedelta(days=30)).isoformat()
        _bump(truth, "claims", "loss_outside_cover", 1)
    claims = claims.reset_index()
    # extra rows (new ids)
    extra, nid = [], 900000
    real_policy = claims.iloc[0]["policy_id"]
    ok = {"claimType": "COLLISION", "amountClaimed": 5000.0, "amountApproved": 0.0, "amountPaid": 0.0, "reserve": 4000.0, "status": "OPEN",
          "lastUpdated": "2026-01-10T09:00:00Z"}

    def new(**kw):
        nonlocal nid
        nid += 1
        extra.append({"claimId": f"CL{nid:07d}", "policyId": real_policy, "lossDate": "2026-01-02", "reportedDate": "2026-01-05", **ok, **kw})
    for _ in range(cnt["unknown_policy"]): new(policyId="P9999999")
    for _ in range(cnt["loss_after_report"]): new(lossDate="2026-01-09", reportedDate="2026-01-05")
    for _ in range(cnt["negative_amount"]): new(amountClaimed=-500.0)
    # NOTE: loss_date for these extras is fixed at 2026-01-02; they are rejected before any cover check, so cover is irrelevant
    dup_src = claims.sample(min(len(claims), cnt["duplicate_row"]), random_state=rng.randint(0, 10**6))
    extra += dirty_claims(dup_src)
    # orphan ledger entries (new ledger ids for claims that do not exist)
    orphans = pd.DataFrame([{"ledger_id": f"GL9{i:07d}", "claim_id": f"CL8{i:06d}", "posting_date": "2026-01-15", "amount": 1000.0 + i,
                             "account_code": "CLM-PAID"} for i in range(cnt["ledger_orphan"])])
    ledger = pd.concat([ledger, orphans], ignore_index=True)
    for k in ("unknown_policy", "loss_after_report", "negative_amount", "duplicate_row", "ledger_orphan"):
        _bump(truth, "claims", k, cnt[k])
    return claims, ledger, extra


def inject_payments(pay: pd.DataFrame, rng: random.Random, truth: dict, nid0: int = 9_000_000, month: int = 0) -> pd.DataFrame:
    cnt = _counts(RATES["premium_payments"], len(pay))
    pay = pay.copy()
    succ = pay[pay.status == "SUCCESS"]
    extra = []
    nid = nid0
    for i in range(cnt["unknown_policy"]):
        nid += 1      # each orphan payment gets its own (non-existent) policy so orphans never look like duplicate periods
        extra.append({**pay.iloc[0].to_dict(), "payment_id": f"PAY{nid:08d}", "policy_id": f"P9{month:02d}{i:04d}", "status": "SUCCESS"})
    for _ in range(cnt["negative_amount"]):
        nid += 1
        extra.append({**pay.iloc[0].to_dict(), "payment_id": f"PAY{nid:08d}", "amount": -99.0, "status": "SUCCESS"})
    for s in succ.sample(min(len(succ), cnt["duplicate_period"]), random_state=rng.randint(0, 10**6)).itertuples():
        nid += 1
        extra.append({"payment_id": f"PAY{nid:08d}", "policy_id": s.policy_id, "payment_date": s.payment_date, "amount": s.amount,
                      "method": s.method, "status": "SUCCESS", "period": s.period})
    dups = pay.sample(min(len(pay), cnt["duplicate_payment_id"]), random_state=rng.randint(0, 10**6))
    out = pd.concat([pay, pd.DataFrame(extra), dups], ignore_index=True)
    for k, v in cnt.items():
        _bump(truth, "premium_payments", k, v)
    return out


def inject_risk(risk: pd.DataFrame, rng: random.Random, truth: dict) -> pd.DataFrame:
    cnt = _counts(RATES["risk_assessments"], len(risk))
    risk = risk.copy()
    idx = rng.sample(range(len(risk)), min(len(risk), cnt["band_mismatch"]))
    for i in idx:
        risk.at[i, "risk_band"] = {"LOW": "HIGH", "MEDIUM": "LOW", "HIGH": "LOW"}[risk.at[i, "risk_band"]]
    extra = risk.sample(cnt["score_out_of_range"], random_state=rng.randint(0, 10**6)).copy()
    extra["assessment_id"] = [f"RA9{i:06d}" for i in range(len(extra))]
    extra["risk_score"] = [rng.choice([150.0, -5.0, 101.0]) for _ in range(len(extra))]
    for k, v in cnt.items():
        _bump(truth, "risk_assessments", k, v)
    return pd.concat([risk, extra], ignore_index=True)


# ---------------------------------------------------------------------------------------------------------------- advance one month
def advance_month(sim_dir: Path) -> dict:
    """Simulate one month of source activity AFTER day 0: new premium installments (with the usual problems), claim status
    progression + new claims + new finance-ledger postings, customer changes (province/phone -> SCD2), and new customers with
    policies and risk assessments. Only deliveries newer than what the pipeline has seen are produced."""
    sim = Sim(sim_dir)
    st = json.loads(sim.state_file.read_text())
    r = random.Random(st["seed"] * 1000 + st["months_advanced"] + 1)
    old_as_of = date.fromisoformat(st["as_of"])
    new_as_of = add_months(old_as_of, 1)
    month = st["months_advanced"] + 1
    now_ts = datetime.combine(new_as_of, datetime.min.time()) + timedelta(hours=9)
    w = {k: pd.read_parquet(sim.world_dir / f"{k}.parquet") for k in ("brokers", "customers", "policies", "premium_payments", "claims", "claim_ledger", "risk_assessments")}
    truth = json.loads(sim.truth_file.read_text())
    summary: dict = {"as_of": new_as_of.isoformat()}

    # 1. new customers (10) with one policy each, starting inside the month
    new_c, new_p = [], []
    for i in range(10):
        st["next_customer"] += 1
        st["next_policy"] += 1
        first, last = r.choice(FIRST), r.choice(LAST)
        cid, pid = f"C{st['next_customer']:06d}", f"P{st['next_policy']:07d}"
        start = old_as_of + timedelta(days=r.randint(1, 27))
        prod = r.choice(list(PRICE))
        lo, hi, silo, sihi = PRICE[prod]
        brk = r.choice(w["brokers"]["broker_id"])
        new_c.append({"customer_id": cid, "first_name": first, "last_name": last, "email": f"{first}.{last}{cid[1:]}@example.co.za".lower().replace(" ", ""),
                      "phone": f"+27{r.choice(['82', '83', '71'])}{r.randint(1000000, 9999999)}", "date_of_birth": (new_as_of - timedelta(days=r.randint(25 * 365, 70 * 365))).isoformat(),
                      "province": r.choice(list(PROVINCES)), "postal_code": f"{r.randint(1, 9999):04d}", "broker_id": brk, "updated_at": iso(now_ts - timedelta(days=r.randint(0, 20))),
                      "created": start.isoformat()})
        new_p.append({"policy_id": pid, "customer_id": cid, "product": prod, "start_date": start.isoformat(), "end_date": (add_months(start, 12) - timedelta(days=1)).isoformat(),
                      "sum_insured": _money(r.randint(silo // 1000, sihi // 1000) * 1000), "monthly_premium": _money(r.randint(lo * 100, hi * 100) / 100), "status": "ACTIVE",
                      "broker_id": brk, "updated_at": iso(datetime.combine(start, datetime.min.time())), "term_end": (add_months(start, 12) - timedelta(days=1)).isoformat()})
    new_c, new_p = pd.DataFrame(new_c), pd.DataFrame(new_p)

    # 2. customer changes (province for 15, phone for 10) -> new versions in the change feed
    cust = w["customers"].copy()
    changed = cust.sample(25, random_state=r.randint(0, 10**6)).index
    feed = []
    for n, ix in enumerate(changed):
        if n < 15:
            cust.at[ix, "province"] = r.choice([p for p in PROVINCES if p != cust.at[ix, "province"]])
        else:
            cust.at[ix, "phone"] = f"+27{r.choice(['82', '83', '71'])}{r.randint(1000000, 9999999)}"
        cust.at[ix, "updated_at"] = iso(now_ts - timedelta(days=r.randint(0, 20)))
    feed += dirty_customers({"customers": cust}, r, set(cust.loc[changed, "customer_id"]))
    feed += dirty_customers({"customers": new_c}, r)
    summary["customers_changed"], summary["customers_new"] = 25, len(new_c)

    # 3. policies universe + payments for the month
    pol = pd.concat([w["policies"], new_p], ignore_index=True)
    pay_new = _make_payments(pol, new_as_of, old_as_of, r, st["next_payment"])
    st["next_payment"] += len(pay_new) + 100
    pay_new = inject_payments(pay_new, r, truth, nid0=9_000_000 + 10_000 * month, month=month)
    summary["payments"] = len(pay_new)

    # 4. claims: progress untouched open/approved claims, add new ones
    after = pd.read_parquet(sim.world_dir / "claims_after_injection.parquet").set_index("claim_id")
    clean = w["claims"].set_index("claim_id")
    cols = ["loss_date", "reported_date", "amount_claimed", "amount_approved", "amount_paid", "reserve", "status"]
    untouched = [c for c in clean.index if c in after.index and (clean.loc[c, cols] == after.loc[c, cols]).all()]
    cand = [c for c in untouched if clean.at[c, "status"] in ("OPEN", "APPROVED")]
    upd_rows, led_rows = [], []
    for cid in r.sample(cand, int(len(cand) * 0.4)):
        row = clean.loc[cid].copy()
        if row["status"] == "OPEN":
            nxt = r.choice(["APPROVED", "PAID", "REJECTED"])
            row["amount_approved"] = 0.0 if nxt == "REJECTED" else _money(row["amount_claimed"] * r.uniform(0.7, 1.0))
        else:
            nxt = "PAID"
        row["status"] = nxt
        row["amount_paid"] = row["amount_approved"] if nxt == "PAID" else 0.0
        row["reserve"] = row["amount_approved"] if nxt == "APPROVED" else 0.0
        row["updated_at"] = iso(now_ts - timedelta(days=r.randint(0, 20)))
        clean.loc[cid] = row
        after.loc[cid] = row
        upd_rows.append({"claim_id": cid, **row.to_dict()})
        if nxt == "PAID":
            st["next_gl"] += 1
            led_rows.append({"ledger_id": f"GL{st['next_gl']:08d}", "claim_id": cid, "posting_date": new_as_of.isoformat(), "amount": row["amount_paid"], "account_code": "CLM-PAID"})
    active = pol[pol["status"] == "ACTIVE"]
    nc, nl = _make_claims(pol, new_as_of, r, st["next_claim"], only=active, share=0.01)
    st["next_claim"] += len(nc) + 100
    nc = nc[nc["reported_date"] > old_as_of.isoformat()] if len(nc) else nc
    nl = nl[nl["claim_id"].isin(nc["claim_id"])] if len(nl) else nl
    claims_out = pd.concat([pd.DataFrame(upd_rows), nc], ignore_index=True)
    led_out = pd.concat([pd.DataFrame(led_rows, columns=["ledger_id", "claim_id", "posting_date", "amount", "account_code"]), nl], ignore_index=True)
    summary["claims_updated"], summary["claims_new"] = len(upd_rows), len(nc)

    # 5. risk assessments for the new policies
    risk_new = _make_risk(new_p, r, st["next_ra"])
    st["next_ra"] += len(risk_new) + 100

    # ---- publish
    tag = f"{new_as_of:%Y%m%d}"
    _write_api(sim.api_db, {"customers": feed, "risk_assessments": risk_new.to_dict("records")})
    _write_files(sim.inbox, tag, dirty_policies(new_p, r), dirty_claims(claims_out), dirty_payments(pay_new, r), dirty_ledger(led_out))
    # ---- persist the new clean world
    cust = pd.concat([cust, new_c], ignore_index=True)
    w["customers"], w["policies"] = cust, pol
    w["premium_payments"] = pd.concat([w["premium_payments"], pay_new[pay_new["policy_id"].isin(pol["policy_id"])]], ignore_index=True)
    w["claims"] = pd.concat([clean.reset_index(), nc], ignore_index=True)
    w["claim_ledger"] = pd.concat([w["claim_ledger"], led_out], ignore_index=True)
    w["risk_assessments"] = pd.concat([w["risk_assessments"], risk_new], ignore_index=True)
    for k, v in w.items():
        v.to_parquet(sim.world_dir / f"{k}.parquet", index=False)
    pd.concat([after.reset_index(), nc], ignore_index=True).to_parquet(sim.world_dir / "claims_after_injection.parquet", index=False)
    st["as_of"], st["months_advanced"] = new_as_of.isoformat(), month
    sim.state_file.write_text(json.dumps(st))
    truth["_meta"]["as_of"] = st["as_of"]
    sim.truth_file.write_text(json.dumps(truth, indent=2, sort_keys=True))
    return summary
