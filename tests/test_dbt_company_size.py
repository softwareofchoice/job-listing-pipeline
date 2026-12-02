"""Company size from Diffbot lookups -> int_company_size -> size_score (ADR-044),
end to end on hand-made raw and enrichment layers."""
import json
from math import isclose, log2

import pytest

from dbt_harness import build_warehouse, requires_dbt
from jobpipe.storage import LocalRawStore
from test_dbt_scoring import ashby

pytestmark = requires_dbt


def hit(name, homepage, employees=None, score=0.95, lo=None, hi=None):
    entity = {"name": name, "homepageUri": homepage}
    for k, v in (("nbEmployees", employees), ("nbEmployeesMin", lo), ("nbEmployeesMax", hi)):
        if v is not None:
            entity[k] = v
    return {"data": [{"score": score, "entity": entity}]}


# slug: (lookup_param, lookup_value, response) -- one lookup each on 2026-01-01
LOOKUPS = {
    "mid": ("url", "mid.com", hit("Mid Inc", "https://www.mid.com/", 800)),
    "big": ("url", "big.com", hit("Big", "big.com", 4000)),            # 2 doublings over 1,000 -> 0
    "large": ("url", "large.com", hit("Large", "http://large.com", 2000)),  # 1 doubling -> 0.5
    "small": ("url", "small.com", hit("Small", "small.com", 100)),     # 1 doubling under 200 -> 0.5
    "sub": ("url", "sub.com", hit("Sub", "careers.sub.com", 500)),      # subdomain of the domain: ok
    "wrongsite": ("url", "acme.com", hit("Acme Rockets", "acmerockets.io", 500)),
    "byname": ("name", "Byname Labs", hit("ByName Labs", "bynamelabs.dev", 300, score=0.93)),
    "lowscore": ("name", "Lowscore", hit("Lowscore", "lowscore.com", 300, score=0.4)),
    # the docs' own example: an exact name lookup scoring 0.70 must be accepted
    "docsexample": ("name", "Diffbot", hit("Diffbot", "diffbot.com", 40, score=0.7037951087035074)),
    "othername": ("name", "Othername", hit("Other Name Corp", "onc.com", 300)),
    "nohit": ("url", "nohit.com", {"data": []}),
    "nullentity": ("url", "nullentity.com", {"hits": 1, "data": [{"score": 0.2, "entity": None, "errors": []}]}),
    "bounds": ("url", "bounds.com", hit("Bounds", "bounds.com", lo=301, hi=499)),
    # a real Enhance answer (2026-12-02, url=discord.com), ADR-046
    "discord": ("url", "discord.com", {"hits": 1, "data": [{"score": 0.7411432448651338, "entity": {
        "name": "Discord", "homepageUri": "discord.com", "nbEmployees": 1811}}]}),
}
# an older, different answer for "mid": the latest lookup must win
OLDER = {"mid": ("url", "mid.com", hit("Mid Inc", "mid.com", 50000))}


def write_lookups(root, lookups, dt):
    store = LocalRawStore(root)
    for slug, (param, value, payload) in lookups.items():
        store.write("diffbot", dt, slug, json.dumps(payload).encode(),
                    {"source": "diffbot", "company_slug": slug, "company_name": slug.title(), "dt": dt,
                     "lookup_param": param, "lookup_value": value, "http_status": 200,
                     "n_hits": len(payload["data"]), "sha256": "x"})


BOARDS = {("ashby", slug): {1: [ashby(f"{slug}-1", "Data Engineer", "Chicago, IL")]}
          for slug in [*LOOKUPS, "never"]}
BOARDS[("greenhouse", "gh_empty")] = {1: []}   # every provider needs a raw file (ADR-011)
BOARDS[("lever", "lv_empty")] = {1: []}


@pytest.fixture(scope="module")
def wh(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("size")
    write_lookups(tmp / "enrichment", OLDER, "2025-10-01")
    write_lookups(tmp / "enrichment", LOOKUPS, "2026-01-01")
    con = build_warehouse(tmp, BOARDS, extra_vars={"enrichment_root": str(tmp / "enrichment")})
    yield con
    con.close()


@pytest.fixture(scope="module")
def size(wh):
    rows = wh.execute("select company_slug, employees, size_status from int_company_size").fetchall()
    return {r[0]: r[1:] for r in rows}


@pytest.fixture(scope="module")
def scores(wh):
    rows = wh.execute("select company_slug, size_score, size_status, employees, score, why from int_posting_scores").fetchall()
    return {r[0]: r[1:] for r in rows}


@pytest.mark.parametrize("slug,employees,status", [
    ("mid", 800, "matched_domain"),          # latest lookup wins over the older 50,000
    ("sub", 500, "matched_domain"),
    ("byname", 300, "matched_name"),         # names match ignoring case/spaces, score 0.93
    ("docsexample", 40, "matched_name"),     # Diffbot's docs example, score 0.70 (ADR-045)
    ("bounds", 400, "matched_domain"),       # middle of min/max when no estimate
    ("wrongsite", None, "rejected_other_domain"),
    ("lowscore", None, "rejected_low_score"),
    ("othername", None, "rejected_other_name"),
    ("nohit", None, "no_match"),
    ("nullentity", None, "no_match"),        # docs: entity "can be null if no entity was found"
    ("discord", 1811, "matched_domain"),     # real response (ADR-046)
])
def test_which_matches_are_trusted(size, slug, employees, status):
    assert size[slug] == (employees, status)


@pytest.mark.parametrize("slug,expected", [
    ("mid", 1.0), ("large", 0.5), ("big", 0.0), ("small", 0.5),
    ("discord", 1 - 0.5 * log2(1811 / 1000)),  # 1,811: just under one doubling over 1,000 (~0.57)
    ("wrongsite", None), ("never", None),
])
def test_size_score_curve(scores, slug, expected):
    got = scores[slug][0]
    assert got == expected if expected is None else isclose(got, expected)


def test_unknown_size_is_neutral_and_explained(scores):
    assert scores["never"][1] == "not_looked_up" and "size unknown" in scores["never"][4]
    assert "~800 employees" in scores["mid"][4]
    # same posting text everywhere, so only size differs: in-window beats unknown beats far outside
    assert scores["mid"][3] > scores["never"][3] > scores["big"][3]


def test_window_is_recorded_on_each_row(wh):
    assert wh.execute("select distinct size_min_employees, size_max_employees from int_posting_scores").fetchall() == [(200, 1000)]
