import pandas as pd
import pytest

from insureint.transform import clean as C

POL = dict(policy_id="P0000001", customer_id="C000001", product="MOTOR", start_date="2026-01-01", end_date="2027-01-01", sum_insured="100000",
           monthly_premium="R 1,250.50", status="active", broker_id="b001", updated_at="2026-01-01T10:00:00Z")
CLM = dict(claimId="CL0000001", policyId="P0000001", lossDate="2026-02-01", reportedDate="2026-02-02", claimType="COLLISION", amountClaimed="1000",
           amountApproved="900", amountPaid="900", reserve="0", status="PAID", lastUpdated="2026-02-10T08:00:00Z")


def one(fn, base, **over):
    return fn(pd.DataFrame([{**base, **over}]))


@pytest.mark.parametrize("v,exp", [("2026-01-31", "2026-01-31"), ("31/01/2026", "2026-01-31"), ("31 Jan 2026", "2026-01-31"),
                                   ("2026-01-31T10:00:00Z", "2026-01-31"), ("01/31/2026", None), ("garbage", None), (None, None), ("", None)])
def test_parse_date(v, exp):
    d = C.parse_date(v)
    assert (d.isoformat() if d else None) == exp


@pytest.mark.parametrize("v,exp", [("R 1,250.50", 1250.5), ("1250.5", 1250.5), (1250, 1250.0), ("-5", -5.0), ("1.005", 1.01), ("abc", None), (None, None), (True, None)])
def test_parse_money(v, exp):
    assert C.parse_money(v) == exp


@pytest.mark.parametrize("v,exp", [("082 123 4567", "+27821234567"), ("+27821234567", "+27821234567"), ("0821234567", "+27821234567"), ("12345", None)])
def test_norm_phone(v, exp):
    assert C.norm_phone(v) == exp


def test_province_variants():
    assert C.norm_province("gauteng") == "Gauteng" and C.norm_province("KwaZulu Natal") == "KwaZulu-Natal" and C.norm_province("Atlantis") is None


def test_policy_clean_and_standardised():
    c = one(C.clean_policies, POL)
    assert c.rejects.empty and c.clean.iloc[0]["monthly_premium"] == 1250.5 and c.clean.iloc[0]["status"] == "ACTIVE" and c.clean.iloc[0]["broker_id"] == "B001"


@pytest.mark.parametrize("over,reason", [({"end_date": "2025-01-01"}, "end_before_start"), ({"monthly_premium": "0"}, "non_positive_premium"),
                                         ({"product": "BOAT"}, "invalid_product"), ({"policy_id": "X1"}, "invalid_policy_id"),
                                         ({"status": "weird"}, "invalid_status"), ({"start_date": "31/31/2026"}, "invalid_start_date")])
def test_policy_reject_reasons(over, reason):
    c = one(C.clean_policies, POL, **over)
    assert c.clean.empty and reason in c.rejects.iloc[0]["reasons"].split(",")


@pytest.mark.parametrize("over,reason", [({"reportedDate": "2026-01-01"}, "loss_after_report"), ({"amountPaid": "-1"}, "negative_amount"),
                                         ({"amountPaid": "x"}, "unparseable_amount"), ({"claimType": "ALIEN"}, "invalid_claim_type")])
def test_claim_reject_reasons(over, reason):
    c = one(C.clean_claims, CLM, **over)
    assert c.clean.empty and reason in c.rejects.iloc[0]["reasons"].split(",")


def test_exact_duplicates_dropped_and_latest_version_kept():
    df = pd.DataFrame([POL, {**POL, "monthly_premium": "2000", "updated_at": "2026-03-01T10:00:00Z"}, {**POL, "monthly_premium": "999", "updated_at": "2026-02-01T10:00:00Z"}])
    c = C.clean_policies(df)
    assert len(c.clean) == 1 and c.duplicates_dropped == 2 and c.clean.iloc[0]["monthly_premium"] == 2000.0


def test_malformed_json_lines_rejected():
    df = pd.DataFrame([CLM, {"_bad_line": "{oops", "_batch_id": "b1"}])
    df["_batch_id"] = df["_batch_id"].fillna("b1")
    c = C.clean_claims(df)
    assert len(c.clean) == 1 and "malformed_json" in c.rejects["reasons"].tolist()


def test_customer_invalid_email_nulled_not_rejected():
    from datetime import date
    base = dict(customer_id="C000001", first_name="thandi", last_name="Nkosi", email="not-an-email", phone="082 123 4567", date_of_birth="1990-05-01",
                province="gauteng", postal_code="2000", broker_id="B001", updated_at="2026-01-01T00:00:00Z")
    c = C.clean_customers(pd.DataFrame([base]), date(2026, 6, 30))
    r = c.clean.iloc[0]
    assert c.rejects.empty and r["email"] is None and r["email_raw"] == "not-an-email" and r["first_name"] == "Thandi" and r["province"] == "Gauteng"
    bad = C.clean_customers(pd.DataFrame([{**base, "date_of_birth": "2999-01-01", "first_name": ""}]), date(2026, 6, 30))
    assert set(bad.rejects.iloc[0]["reasons"].split(",")) == {"invalid_dob", "missing_name"}
