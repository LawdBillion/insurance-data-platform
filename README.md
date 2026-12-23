# Insurance claims and premium reconciliation

Checks a simulated insurer's records against each other: claims against the finance ledger, claims against policy
cover, and premiums due against premiums received. Data is loaded into a star schema in PostgreSQL or SQLite, with a
type 2 customer dimension.

All data is synthetic. The generator injects known faults so the checks can be tested against them.

## Reconciliations

| Check | Exceptions reported |
|---|---|
| Claims vs ledger | amount mismatch, missing from ledger, ledger entry with no claim |
| Claims vs policy | unknown policy, loss outside cover, over sum insured, paid more than approved |
| Premiums due vs received | arrears, overpayment, duplicate period, payment for unknown policy |

The totals are also tied out: the difference between the two sides must equal the sum of the listed exceptions. This
catches coding errors in the reconciliation, not errors in the source data.

## Also included

- Ingestion from a paginated API and CSV/JSONL files, with rejected rows kept alongside a reason.
- Customer history (SCD2), so premium by province uses where the customer lived when they paid.
- Monthly premium, loss ratio, commission and arrears ageing reports.
- About 30 data-quality rules with pass, warn and fail thresholds.

## Run it

```bash
pip install -e ".[dev]"
ins demo --fresh          # generate, load, reconcile, advance a month, write an HTML report
pytest
```

The demo detects all 27 injected fault types with the injected counts. Its data-quality status is FAIL because the
injected fault rates are above the thresholds. This says nothing about faults the generator does not produce.

## Limitations

- pandas and Parquet, tested with a few thousand customers.
- Loss ratio is incurred claims over billed premium, not an actuarial or IFRS 17 measure.
- The policy feed has no cancellation date, so arrears for lapsed policies stop at the last billing period seen.
- No foreign keys: orphan rows are left out of the fact tables and listed in `dq_orphans`.
- CI runs the tests and the demo. The Docker setup has not been run.
