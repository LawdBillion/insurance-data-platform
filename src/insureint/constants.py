"""Shared enums and thresholds, imported by the generator, the cleaners and the data-quality rules so they cannot drift."""

PRODUCTS = ("MOTOR", "HOME", "LIFE", "FUNERAL")
POLICY_STATUSES = ("ACTIVE", "LAPSED", "CANCELLED", "EXPIRED")
CLAIM_STATUSES = ("OPEN", "APPROVED", "PAID", "REJECTED", "CLOSED")
CLAIM_TYPES = {"MOTOR": ("COLLISION", "THEFT", "WINDSCREEN"), "HOME": ("FIRE", "BURGLARY", "WATER_DAMAGE"),
               "LIFE": ("DEATH", "DISABILITY"), "FUNERAL": ("DEATH",)}
ALL_CLAIM_TYPES = tuple(sorted({t for v in CLAIM_TYPES.values() for t in v}))
PAYMENT_STATUSES = ("SUCCESS", "FAILED", "REVERSED")
PAYMENT_METHODS = ("DEBIT_ORDER", "EFT", "CARD")
RISK_BANDS = ("LOW", "MEDIUM", "HIGH")
BROKER_STATUSES = ("ACTIVE", "SUSPENDED", "TERMINATED")
PROVINCES = {"GP": "Gauteng", "WC": "Western Cape", "KZN": "KwaZulu-Natal", "EC": "Eastern Cape", "FS": "Free State",
             "LP": "Limpopo", "MP": "Mpumalanga", "NW": "North West", "NC": "Northern Cape"}


def risk_band(score: float) -> str:
    """Underwriting rule used by BOTH the generator and the consistency check: <34 LOW, <67 MEDIUM, else HIGH."""
    return "LOW" if score < 34 else "MEDIUM" if score < 67 else "HIGH"


# source contracts: columns a delivery MUST have (else the whole file/batch is quarantined) and renames to canonical names
SOURCES = {
    "customers": {"kind": "api", "required": ["customer_id", "first_name", "last_name", "email", "phone", "date_of_birth", "province",
                                              "postal_code", "broker_id", "updated_at"], "rename": {}},
    "brokers": {"kind": "api", "required": ["broker_id", "name", "fsp_number", "commission_rate", "region", "status", "updated_at"], "rename": {}},
    "risk_assessments": {"kind": "api", "required": ["assessment_id", "policy_id", "assessed_at", "risk_score", "risk_band", "assessor",
                                                     "updated_at"], "rename": {}},
    "policies": {"kind": "file", "format": "csv", "glob": "policies_*.csv",
                 "required": ["policy_id", "customer_id", "product", "start_date", "end_date", "sum_insured", "monthly_premium", "status",
                              "broker_id", "last_modified"], "rename": {"last_modified": "updated_at"}},
    "claims": {"kind": "file", "format": "jsonl", "glob": "claims_*.jsonl",
               "required": ["claimId", "policyId", "lossDate", "reportedDate", "claimType", "amountClaimed", "amountApproved", "amountPaid",
                            "reserve", "status", "lastUpdated"],
               "rename": {"claimId": "claim_id", "policyId": "policy_id", "lossDate": "loss_date", "reportedDate": "reported_date",
                          "claimType": "claim_type", "amountClaimed": "amount_claimed", "amountApproved": "amount_approved",
                          "amountPaid": "amount_paid", "lastUpdated": "updated_at"}},
    "premium_payments": {"kind": "file", "format": "csv", "glob": "premiums_*.csv",
                         "required": ["payment_ref", "policy_no", "payment_date", "amount", "method", "status", "period"],
                         "rename": {"payment_ref": "payment_id", "policy_no": "policy_id"}},
    "claim_ledger": {"kind": "file", "format": "csv", "glob": "claim_ledger_*.csv",
                     "required": ["ledger_id", "claim_ref", "posting_date", "amount_zar", "account_code"],
                     "rename": {"claim_ref": "claim_id", "amount_zar": "amount"}},
}
