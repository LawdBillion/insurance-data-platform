"""Shared fixtures. All data is SYNTHETIC. `world` runs the full pipeline once (500 customers, in-process mock API) and is read-only."""
from __future__ import annotations

import os
from datetime import date

import pytest

from insureint.config import Settings
from insureint.pipeline import Pipeline
from insureint.sim.api import start_background
from insureint.sim.generate import generate

AS_OF = date(2026, 6, 30)


class World:
    pass


def build_world(tmp_path, n=500, seed=7, warehouse_url=None, fail_every=0, rate_limit_every=0):
    w = World()
    w.truth = generate(tmp_path / "sim", n, seed, AS_OF)
    w.srv, url = start_background(tmp_path / "sim" / "api_store.db", "k", fail_every=fail_every, rate_limit_every=rate_limit_every)
    w.settings = Settings(data_dir=tmp_path, api_url=url, api_key="k", warehouse_url_override=warehouse_url)
    w.pipe = Pipeline(w.settings)
    return w


@pytest.fixture(scope="session")
def world(tmp_path_factory):
    w = build_world(tmp_path_factory.mktemp("world"))
    w.detail = w.pipe.run()
    assert w.detail["status"] == "SUCCESS", w.detail.get("error")
    yield w
    w.srv.shutdown()


@pytest.fixture()
def fresh(tmp_path):
    w = build_world(tmp_path, n=150, seed=3)
    yield w
    w.srv.shutdown()


@pytest.fixture(scope="session")
def pg_url():
    u = os.environ.get("TEST_POSTGRES_URL")
    if not u:
        pytest.skip("TEST_POSTGRES_URL not set")
    return u
