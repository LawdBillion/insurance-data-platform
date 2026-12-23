# Architecture

```
 SIMULATED SOURCES (synthetic)            INGESTION                 RAW ZONE            TRANSFORM                WAREHOUSE (PostgreSQL/SQLite)
 REST change feed  ─ customers  ┐   paginate + retry/backoff   ┐
                   ─ brokers    ├─► watermark (after commit)   ├─► data/raw/<entity>/   cleaners ─► rejects ─►  dim_customer (SCD2), dim_broker, dim_policy
                   ─ risk       ┘                              │   manifest+sha256       (reason codes)  quarantine  fact_premium_payment, fact_claim,
 File drops (inbox) ─ policies   ┐ sha256 de-dup, schema check ─┘   _PROCESSED marker     silver Parquet            fact_claim_ledger, fact_risk_assessment
                    ─ claims     ├─► drift ⇒ quarantine/*.reason.txt                        versioned upsert          dq_orphans, dq_results, pipeline_runs
                    ─ premiums   │                                                                                    rpt_* tables (+ CSV exports)
                    ─ ledger     ┘                                         reconciliation (tie-outs) ◄── silver       HTML report, SQL analytics
```

## Layers
1. **Ingestion** (`ingestion/`): API pages are streamed into one raw batch; the watermark is stored only after the batch commits, so a failed fetch re-reads the same window. The watermark is *inclusive* (`>=`), so boundary rows come again and are removed by the silver upsert (cost: a few redundant rows; benefit: no gaps on equal timestamps).
2. **Raw**: append-only batches, each with a manifest (record count, sha256, watermark range). Processed batches get a marker so a crashed run resumes with unprocessed ones.
3. **Transform** (`transform/clean.py`): one cleaner per entity returns clean rows + reason-coded rejects + counters. A reject is a quarantined record, never a silent drop. Customer e-mail that fails validation is nulled (raw kept) rather than rejecting the customer.
4. **Silver** (`transform/silver.py`): `VERSIONED` entities (customers, brokers, policies, claims, risk) take the row with the latest `updated_at`; older deliveries are counted as `stale`. Fact-like entities (payments, ledger) are first-delivery-wins.
5. **Warehouse** (`warehouse/db.py`): the customer dimension is SCD2 on tracked attributes (row-hash compare); a changed customer closes its current row at the new version's `updated_at` and opens a new one. Facts are replaced from silver each run (idempotent); orphans are excluded and listed.
6. **Reconciliation** (`transform/recon.py`): pure functions over silver. Categories: `MATCH`-excluded exceptions `AMOUNT_MISMATCH`, `MISSING_IN_LEDGER`, `LEDGER_ORPHAN`; `UNKNOWN_POLICY`, `LOSS_OUTSIDE_COVER`, `EXCEEDS_SUM_INSURED`, `PAID_EXCEEDS_APPROVED`; `ARREARS`, `OVERPAID`, `DUPLICATE_PERIOD`, `PAYMENT_UNKNOWN_POLICY`. The tie-out is `A - B - sum(exceptions)` and must be 0.00; non-zero means the reconciliation logic is wrong.
7. **Reports** (`warehouse/reports.py`): premium by province joins payments to the customer version valid on the payment date (SCD2 as-of join).
8. **Data quality** (`quality/rules.py`): each rule returns (checked, failed, sample); pass-rate thresholds give PASS/WARN/FAIL; a rule that raises is recorded as ERROR (visible, counted as failure) rather than skipped.

## Testing the checks: ground truth
`sim/generate.py` injects faults at fixed rates and writes `ground_truth.json`. `truth.compare` finds, for each fault type, where the pipeline should surface it and requires an exact count. Counting the "right place" matters: e.g. orphan payments get distinct policy IDs so they cannot be mistaken for duplicate periods.

## Design decisions / trade-offs
* Parquet + pandas over Delta + Spark: runs anywhere, deterministic tests; documented as a scale limitation.
* Portable SQL: current customer rows are `valid_to IS NULL` (PostgreSQL has a real boolean, SQLite uses 0/1).
* No FKs: a bad feed must not stop the load; quality is measured and published instead.
* Failure handling: a step exception is caught, recorded as FAILED with the step, and the process exits non-zero from the CLI.
