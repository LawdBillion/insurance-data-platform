
import pandas as pd
import pytest
from tests.conftest import build_world

from insureint.cli import main
from insureint.warehouse.db import Warehouse


def test_scd2_new_changed_unchanged(tmp_path):
    wh = Warehouse.from_url(f"sqlite:///{tmp_path/'w.db'}")
    base = {"customer_id": "C000001", "first_name": "A", "last_name": "B", "email": "a@b.co", "phone": "+27821234567", "date_of_birth": pd.Timestamp("1990-01-01").date(),
            "province": "Gauteng", "postal_code": "2000", "broker_id": "B001", "updated_at": pd.Timestamp("2026-01-01", tz="UTC")}
    df = pd.DataFrame([base])
    from insureint.warehouse import db as D
    cols = [c for c in D.SCD_COLS if c not in df.columns]
    for c in cols:
        df[c] = None
    s1 = wh.scd2_customers(df)
    s2 = wh.scd2_customers(df)
    moved = df.copy(); moved["province"] = "Western Cape"; moved["updated_at"] = pd.Timestamp("2026-03-01", tz="UTC")
    s3 = wh.scd2_customers(moved)
    assert (s1.scd_new, s2.scd_unchanged, s3.scd_changed) == (1, 1, 1)
    d = wh.read("dim_customer").sort_values("valid_from")
    assert len(d) == 2 and d.iloc[0]["valid_to"] is not None and pd.Timestamp(d.iloc[0]["valid_to"]) == pd.Timestamp(d.iloc[1]["valid_from"]) and pd.isna(d.iloc[1]["valid_to"])


def test_analytics_sql_runs_on_sqlite(world):
    out = world.pipe.wh.run_sql_file(__import__("pathlib").Path(__file__).parents[1] / "sql" / "analytics.sql")
    assert len(out) >= 6 and all(isinstance(df, pd.DataFrame) for _, df in out)


def test_cli_end_to_end(tmp_path, capsys):
    d = str(tmp_path / "d")
    main(["--data-dir", d, "generate", "--customers", "80", "--seed", "2", "--as-of", "2026-06-30"])
    # run uses the file inbox + API; start the API in-process against the generated store
    from insureint.sim.api import start_background
    srv, url = start_background(tmp_path / "d" / "sim" / "api_store.db", "dev-source-key")
    import os
    os.environ["SOURCE_API_URL"] = url
    try:
        main(["--data-dir", d, "run"])
        main(["--data-dir", d, "status"])
        main(["--data-dir", d, "recon"])
        main(["--data-dir", d, "quarantine"])
        main(["--data-dir", d, "runs"])
        main(["--data-dir", d, "report"])
        assert (tmp_path / "d" / "exports" / "report.html").exists()
        with pytest.raises(SystemExit) as e:
            main(["--data-dir", d, "dq"])
        assert e.value.code in (0, 1, 2)
        main(["--data-dir", d, "sql"])
        main(["--data-dir", d, "advance-month"])
        main(["--data-dir", d, "run"])
    finally:
        os.environ.pop("SOURCE_API_URL", None)
        srv.shutdown()
    out = capsys.readouterr().out
    assert "SUCCESS" in out and "tie-outs" in out


def test_postgres_full_pipeline_matches_injected_truth(tmp_path, pg_url):
    from sqlalchemy import create_engine, text

    from insureint import truth as TR
    from insureint.warehouse import db as D
    eng = create_engine(pg_url)
    with eng.begin() as c:
        c.execute(text("DROP SCHEMA public CASCADE")); c.execute(text("CREATE SCHEMA public"))
    w = build_world(tmp_path, n=300, seed=11, warehouse_url=pg_url)
    try:
        d = w.pipe.run()
        assert d["status"] == "SUCCESS", d.get("error")
        cmp = TR.compare(w.truth, d, w.pipe.wh, w.pipe.silver.rejects())
        assert cmp["match"].all(), cmp[~cmp["match"]].to_string()
        assert abs(d["reconciliation"]["claims_vs_ledger"]["unexplained"]) < 0.005
        from insureint.sim.generate import advance_month
        advance_month(w.settings.sim_dir)
        d2 = w.pipe.run()
        assert d2["status"] == "SUCCESS" and d2["load"]["scd2"]["changed"] > 0
        out = w.pipe.wh.run_sql_file(__import__("pathlib").Path(__file__).parents[1] / "sql" / "analytics.sql")
        assert len(out) >= 6
        from insureint.report_html import render
        assert "<svg" in render(w.pipe.wh)
        assert w.pipe.wh.read("dim_customer", "is_current = TRUE")["customer_id"].is_unique
        assert D.Warehouse.from_url(pg_url).count("pipeline_runs") == 2
    finally:
        w.srv.shutdown()
