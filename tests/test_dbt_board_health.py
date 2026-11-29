"""Board health and stale postings, end to end through dbt (ADR-038).

Eight days of runs; each board tells one story:

    board                 days 1-8                                 expected
    greenhouse:good       ok every day                             healthy
    lever:gone            ok 1-5, 404 on 6, 7, 8                   dead (3 x not found)
    greenhouse:outage     ok 1, 503 on 2-8                         dead (7 x any failure)
    ashby:flaky           ok 1-6, 503 on 7, timeout on 8           failing (2 days, below 7)
    greenhouse:gappy      ok 1-5, 404 on 6, NOT RUN on 7, 404 on 8 failing: day 7 doesn't count,
                                                                   so only 2 not-found days
    lever:quiet           ok but [] every day                      empty (8 x empty)
    ashby:paused          ok 1-3, not attempted after; active=false inactive
    lever:newbie          in companies.csv, never attempted        never_fetched

stale_after_days is set to 2 here, so postings whose board was last fetched
successfully more than 2 days before the as-of date (day 8) are stale.
"""
import pytest

from dbt_harness import NOT_ATTEMPTED, NOT_FOUND, SERVER_ERROR, TIMEOUT, build_warehouse, requires_dbt

pytestmark = requires_dbt

DAYS = range(1, 9)


def gh(job_id):
    return {"id": job_id, "title": "Data Engineer", "location": {"name": "Remote (US)"},
            "absolute_url": f"https://example.test/{job_id}", "content": "&lt;p&gt;Python and SQL&lt;/p&gt;"}


def lever(job_id):
    return {"id": job_id, "text": "Data Engineer", "categories": {"location": "Remote (US)"},
            "hostedUrl": f"https://example.test/{job_id}", "descriptionPlain": "Python and SQL"}


def ashby(job_id):
    return {"id": job_id, "title": "Data Engineer", "location": "Remote (US)", "secondaryLocations": [],
            "jobUrl": f"https://example.test/{job_id}", "descriptionPlain": "Python and SQL"}


FETCHES = {
    ("greenhouse", "good"): {d: [gh(1)] for d in DAYS},
    ("lever", "gone"): {**{d: [lever("L1")] for d in range(1, 6)}, 6: NOT_FOUND, 7: NOT_FOUND, 8: NOT_FOUND},
    ("greenhouse", "outage"): {1: [gh(2)], **{d: SERVER_ERROR for d in range(2, 9)}},
    ("ashby", "flaky"): {**{d: [ashby("A1")] for d in range(1, 7)}, 7: SERVER_ERROR, 8: TIMEOUT},
    ("greenhouse", "gappy"): {**{d: [gh(3)] for d in range(1, 6)}, 6: NOT_FOUND, 7: NOT_ATTEMPTED, 8: NOT_FOUND},
    ("lever", "quiet"): {d: [] for d in DAYS},
    ("ashby", "paused"): {**{d: [ashby("A2")] for d in range(1, 4)}, **{d: NOT_ATTEMPTED for d in range(4, 9)}},
    ("lever", "newbie"): {d: NOT_ATTEMPTED for d in DAYS},
}


@pytest.fixture(scope="module")
def con(tmp_path_factory):
    return build_warehouse(tmp_path_factory.mktemp("health"), FETCHES,
                           inactive={("ashby", "paused")}, extra_vars={"stale_after_days": 2})


def health(con):
    rel = con.execute("select * from int_board_health")
    cols = [d[0] for d in rel.description]
    return {r[cols.index("company_slug")]: dict(zip(cols, r)) for r in rel.fetchall()}


def test_each_board_gets_its_status(con):
    assert {slug: h["status"] for slug, h in health(con).items()} == {
        "good": "healthy", "gone": "dead", "outage": "dead", "flaky": "failing",
        "gappy": "failing", "quiet": "empty", "paused": "inactive", "newbie": "never_fetched",
    }


def test_streaks_count_attempted_days_only(con):
    h = health(con)
    assert h["gone"]["not_found_days_in_a_row"] == 3
    assert h["outage"]["failed_days_in_a_row"] == 7
    assert h["flaky"]["failed_days_in_a_row"] == 2
    assert h["flaky"]["not_found_days_in_a_row"] == 0        # 503 and timeout aren't "not found"
    assert h["gappy"]["not_found_days_in_a_row"] == 2        # day 7 had no run
    assert h["quiet"]["empty_days_in_a_row"] == 8
    assert h["newbie"]["last_attempt_date"] is None


def test_reasons_say_what_went_wrong(con):
    h = health(con)
    assert h["gone"]["status_reason"] == "not found (404) on the last 3 attempted day(s)"
    assert h["flaky"]["status_reason"].startswith("failed on the last 2 attempted day(s): ReadTimeout")
    assert h["good"]["status_reason"] is None and h["paused"]["status_reason"] is None


def test_postings_of_unreachable_boards_go_stale_but_stay_current(con):
    rows = dict(con.execute(
        "select company_slug, is_stale from int_posting_scores").fetchall())
    # last success: good day 8, flaky day 6 (2 days ago: not > 2), gone day 5,
    # outage day 1, paused day 3 (switched off: stale all the same)
    assert rows == {"good": False, "flaky": False, "gappy": True, "gone": True,
                    "outage": True, "paused": True}
    # SCD2 is unchanged: we never saw them close (ADR-014)
    still_open = {r[0] for r in con.execute(
        "select company_slug from int_postings__scd2 where is_current").fetchall()}
    assert {"gone", "outage", "paused"} <= still_open


def test_ranked_list_drops_stale_postings(con):
    listed = {r[0] for r in con.execute("select company_slug from mart_top_matches").fetchall()}
    assert listed and not listed & {"gappy", "gone", "outage", "paused"}
