import httpx
import pytest
from tests.conftest import build_world

from insureint.ingestion.http_client import (
    NonRetryableHTTPError,
    RetriesExhausted,
    RetryPolicy,
    paginate,
    request_with_retry,
)
from insureint.ingestion.landing import RawLanding
from insureint.ingestion.sources import _check_file, ingest_api, ingest_files
from insureint.ingestion.state import State

FAST = RetryPolicy(base_delay=0.01, max_delay=0.02)


def _client(world, key="k"):
    return httpx.Client(base_url=world.settings.api_url, headers={"X-API-Key": key})


def test_api_requires_key(fresh):
    r = httpx.get(fresh.settings.api_url + "/v1/brokers")
    assert r.status_code == 401
    with pytest.raises(NonRetryableHTTPError):
        request_with_retry(_client(fresh, "wrong"), "GET", "/v1/brokers", policy=FAST)


def test_pagination_returns_every_record_once(fresh):
    import sqlite3
    rows = [(r["customer_id"], r["updated_at"]) for p in paginate(_client(fresh), "/v1/customers", page_size=17, headers={"X-API-Key": "k"}, policy=FAST) for r in p]
    con = sqlite3.connect(fresh.settings.sim_dir / "api_store.db")
    n_db = con.execute("SELECT COUNT(*) FROM customers").fetchone()[0]
    assert len(rows) == n_db and len(set(rows)) == n_db          # every stored version exactly once (the feed includes superseded versions)


def test_retries_503_and_429_then_succeeds(tmp_path):
    w = build_world(tmp_path, n=60, seed=1, fail_every=3, rate_limit_every=4)
    try:
        st, landing = State(w.settings.state_file), RawLanding(w.settings.raw_dir)
        import dataclasses
        res = ingest_api(dataclasses.replace(w.settings, page_size=10), st, landing, "customers", policy=FAST)
        assert res.records >= 60 and res.retries >= 1
    finally:
        w.srv.shutdown()


def test_retries_exhausted_raises(tmp_path):
    w = build_world(tmp_path, n=20, seed=1, fail_every=1)
    try:
        with pytest.raises(RetriesExhausted):
            request_with_retry(_client(w), "GET", "/v1/brokers", policy=RetryPolicy(max_attempts=2, base_delay=0.01, max_delay=0.01))
    finally:
        w.srv.shutdown()


def test_watermark_is_incremental_and_not_advanced_on_failure(fresh):
    st, landing = State(fresh.settings.state_file), RawLanding(fresh.settings.raw_dir)
    a = ingest_api(fresh.settings, st, landing, "customers", policy=FAST)
    wm = st.get("watermarks", "customers")
    assert a.records > 0 and wm
    b = ingest_api(fresh.settings, st, landing, "customers", policy=FAST)
    assert b.records <= 5                                   # inclusive watermark => only the boundary rows come again
    st2 = State(fresh.settings.state_file)
    assert st2.get("watermarks", "customers") >= wm


def test_failed_fetch_leaves_no_batch_and_keeps_watermark(tmp_path):
    w = build_world(tmp_path, n=40, seed=1)
    try:
        st, landing = State(w.settings.state_file), RawLanding(w.settings.raw_dir)
        s2 = type(w.settings)(data_dir=w.settings.data_dir, api_url="http://127.0.0.1:1", api_key="k")
        with pytest.raises(Exception):  # noqa: B017 - connection refused surfaces as an httpx/retry error
            ingest_api(s2, st, landing, "brokers", policy=RetryPolicy(max_attempts=2, base_delay=0.01, max_delay=0.01))
        assert st.get("watermarks", "brokers") is None and landing.pending("brokers") == []
    finally:
        w.srv.shutdown()


def test_files_ingested_once_by_hash(fresh):
    st, landing = State(fresh.settings.state_file), RawLanding(fresh.settings.raw_dir)
    a = ingest_files(fresh.settings, st, landing, "policies")
    b = ingest_files(fresh.settings, st, landing, "policies")
    assert a.batches == 1 and a.records > 0 and b.batches == 0 and b.skipped_files == 1


def test_renamed_copy_of_same_content_is_skipped(fresh):
    st, landing = State(fresh.settings.state_file), RawLanding(fresh.settings.raw_dir)
    ingest_files(fresh.settings, st, landing, "policies")
    src = next(fresh.settings.inbox.glob("policies_*.csv"))
    (fresh.settings.inbox / "policies_resend.csv").write_bytes(src.read_bytes())
    assert ingest_files(fresh.settings, st, landing, "policies").batches == 0


def test_schema_drift_file_is_quarantined_with_reason(fresh):
    st, landing = State(fresh.settings.state_file), RawLanding(fresh.settings.raw_dir)
    (fresh.settings.inbox / "policies_drift.csv").write_text("policy_id,customer_id\nP0000001,C000001\n")
    r = ingest_files(fresh.settings, st, landing, "policies")
    assert any("missing required columns" in q for q in r.quarantined_files)
    assert (fresh.settings.quarantine_dir / "files" / "policies" / "policies_drift.csv.reason.txt").exists()


def test_check_file_empty_and_unreadable(tmp_path):
    e = tmp_path / "e.csv"; e.write_text("")
    assert _check_file(e, "policies")[0] is False
    b = tmp_path / "b.csv"; b.write_bytes(b"\xff\xfe\x00bad")
    assert _check_file(b, "policies")[0] is False


def test_raw_batches_have_manifest_hash_and_processed_marker(fresh):
    st, landing = State(fresh.settings.state_file), RawLanding(fresh.settings.raw_dir)
    ingest_files(fresh.settings, st, landing, "claims")
    [b] = landing.pending("claims")
    assert b.manifest["files"][0]["sha256"] and b.manifest["record_count"] > 0
    landing.mark_processed(b, "run1")
    assert landing.pending("claims") == []
    assert len(landing.load_frame(b)) == b.manifest["record_count"]
