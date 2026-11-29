"""Incremental loading of raw days (ADR-041), end to end.

The promise: building day by day, building everything at once, and the
batched rebuild all give exactly the same tables. Uses the SCD2 scenario
(tests/test_dbt_scd2.py), whose edits, failed fetches, closures and reopens
are the cases where an incremental bug would show.
"""
import json
from datetime import date

import duckdb
import pytest

from dbt_harness import build_warehouse, dbt_env, dbt_vars, requires_dbt, run_dbt, write_companies, write_raw
from jobpipe import rebuild
from test_dbt_scd2 import FETCHES, gh_job

pytestmark = requires_dbt

TABLES = ["int_posting_observations", "int_posting_attributes", "int_postings__scd2",
          "int_posting_features", "int_posting_scores"]


def upto(fetches, last_day):
    return {board: {n: v for n, v in days.items() if n <= last_day} for board, days in fetches.items()}


def snapshot(db_path):
    con = duckdb.connect(str(db_path), read_only=True)
    try:
        return {t: sorted(map(repr, con.execute(f"select * exclude (as_of_date) from {t}" if t == "int_posting_scores"
                                                 else f"select * from {t}").fetchall())) for t in TABLES}
    finally:
        con.close()


@pytest.fixture(scope="module")
def full(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("full")
    build_warehouse(tmp, FETCHES, name="full").close()
    return snapshot(tmp / "full.duckdb")


def test_day_by_day_equals_all_at_once(tmp_path, full):
    write_companies(tmp_path / "companies.csv", FETCHES)
    for last in range(1, 6):       # like the daily DAG: new raw day, then build
        write_raw(tmp_path / "raw", upto(FETCHES, last))
        run_dbt(tmp_path, "build", name="daily")
    assert snapshot(tmp_path / "daily.duckdb") == full


def test_catching_up_several_days_at_once(tmp_path, full):
    # e.g. the laptop was off for a few days: the next build loads them all
    write_companies(tmp_path / "companies.csv", FETCHES)
    write_raw(tmp_path / "raw", upto(FETCHES, 1))
    run_dbt(tmp_path, "build", name="catchup")
    write_raw(tmp_path / "raw", FETCHES)
    run_dbt(tmp_path, "build", name="catchup")
    assert snapshot(tmp_path / "catchup.duckdb") == full


def test_same_day_rerun_replaces_that_day(tmp_path):
    # Day 5 is ingested twice; the second run no longer lists posting B.
    # Its day-5 row must disappear, so B ends up closed on day 4 for good.
    fetches = {k: dict(v) for k, v in FETCHES.items()}
    build_warehouse(tmp_path, fetches, name="rerun").close()
    fetches[("greenhouse", "acme")][5] = [gh_job(1, "Data Engineer II")]
    write_raw(tmp_path / "raw", fetches)
    run_dbt(tmp_path, "build", name="rerun")
    con = duckdb.connect(str(tmp_path / "rerun.duckdb"), read_only=True)
    obs = con.execute("select dt from int_posting_observations where posting_key = 'greenhouse:acme:2' order by dt").fetchall()
    hist = con.execute("select valid_from, valid_to, end_reason from int_postings__scd2 "
                       "where posting_key = 'greenhouse:acme:2' order by version_number").fetchall()
    con.close()
    assert [r[0].day for r in obs] == [1, 2]
    assert hist == [(date(2026, 1, 1), date(2026, 1, 4), "closed")]


def test_batched_rebuild_equals_full_build(tmp_path, full, monkeypatch):
    monkeypatch.chdir(rebuild.Path(__file__).resolve().parents[1])
    write_raw(tmp_path / "raw", FETCHES)
    write_companies(tmp_path / "companies.csv", FETCHES)
    # batches of 2 fetch days: [1-2], [3-4], [5], then the final build
    rc = rebuild.run(tmp_path / "raw", batch_days=2, extra_vars=dbt_vars(tmp_path),
                     env={k: v for k, v in dbt_env(tmp_path, "rebuilt").items()
                          if k in ("JOBPIPE_DUCKDB_PATH", "DBT_LOG_PATH")})
    assert rc == 0
    assert snapshot(tmp_path / "rebuilt.duckdb") == full


def test_batches_count_fetch_days_across_gaps():
    days = [date(2026, 1, n) for n in (1, 2, 5, 6, 9)]
    assert rebuild.batches(days, 2) == [(days[0], days[1]), (days[2], days[3]), (days[4], days[4])]


def test_rebuild_commands(tmp_path):
    windows = [(date(2026, 1, 1), date(2026, 1, 7)), (date(2026, 1, 8), date(2026, 1, 9))]
    cmds = rebuild.commands(windows, {"raw_root": "x"})
    assert "--full-refresh" in cmds[0] and "--full-refresh" not in cmds[1]
    assert json.loads(cmds[1][cmds[1].index("--vars") + 1]) == {"raw_root": "x", "load_from": "2026-01-08",
                                                                "load_until": "2026-01-09"}
    assert cmds[-1][1] == "build" and "load_from" not in " ".join(cmds[-1])
