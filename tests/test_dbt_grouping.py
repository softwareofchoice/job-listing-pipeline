"""Grouping per-city copies of a role in mart_top_matches (ADR-043)."""
import pytest

from dbt_harness import build_warehouse, requires_dbt
from test_dbt_scoring import ashby

pytestmark = requires_dbt

TEXT = "Requirements: 3+ years of Python and SQL. We use dbt and Airflow."

FETCHES = {
    ("ashby", "acme"): {1: [
        ashby("chi", "Data Engineer", "Chicago, IL", text=TEXT),
        ashby("rem", "data  engineer ", "Remote, US", text="Python."),   # same role: case, spaces
        ashby("ber", "Data Engineer", "Berlin, Germany", text=TEXT),       # fails location: not grouped
        ashby("ae", "Analytics Engineer", "Chicago, IL", text=TEXT),      # different role
    ]},
    ("ashby", "other"): {1: [
        ashby("o1", "Data Engineer", "Chicago, IL", text=TEXT),           # same title, other board
    ]},
    # every provider needs at least one raw file (ADR-011); empty boards
    ("greenhouse", "gh_empty"): {1: []},
    ("lever", "lv_empty"): {1: []},
}


@pytest.fixture(scope="module")
def wh(tmp_path_factory):
    con = build_warehouse(tmp_path_factory.mktemp("grouping"), FETCHES)
    yield con
    con.close()


def test_one_row_per_role(wh):
    rows = wh.execute("select company_slug, lower(title), n_postings from mart_top_matches order by 1, 2").fetchall()
    assert rows == [("acme", "analytics engineer", 1), ("acme", "data engineer", 2), ("other", "data engineer", 1)]


def test_best_copy_represents_the_role_and_lists_the_others(wh):
    scores = dict(wh.execute("select posting_key, score from int_posting_scores "
                             "where posting_key in ('ashby:acme:chi', 'ashby:acme:rem')").fetchall())
    best, other = sorted(scores, key=lambda k: -scores[k])
    loc = dict(wh.execute("select posting_key, location_match from int_posting_scores").fetchall())
    row = wh.execute("select posting_key, also_in, group_posting_keys, score from mart_top_matches "
                     "where company_slug = 'acme' and lower(title) = 'data engineer'").fetchone()
    assert row[0] == best and row[3] == scores[best]
    assert row[1] == [loc[other]]
    assert row[2] == [best, other]


def test_ranks_are_consecutive_over_roles(wh):
    ranks = [r[0] for r in wh.execute("select rank from mart_top_matches order by rank").fetchall()]
    assert ranks == [1, 2, 3]


def test_every_posting_is_still_scored(wh):
    # grouping is presentation only: nothing disappears upstream (ADR-006)
    n = wh.execute("select count(*) from int_posting_scores").fetchone()[0]
    assert n == 5
