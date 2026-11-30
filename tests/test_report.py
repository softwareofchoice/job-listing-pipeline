"""jobpipe.report: CSV + HTML from the scored tables (ADR-029).

Builds a tiny DuckDB file with just the two tables the report reads, so this
runs in milliseconds without dbt.
"""
import csv
from datetime import date

import duckdb

from jobpipe.report import run

AS_OF = date(2026, 1, 15)


def make_db(path, rows, boards=None):
    con = duckdb.connect(str(path))
    con.execute("""create table int_posting_scores as select * from (values
        ('a', true,  true,  false, date '2026-01-15', date '2026-01-15'),
        ('b', true,  true,  false, date '2026-01-01', date '2026-01-15'),
        ('c', true,  false, false, date '2026-01-15', date '2026-01-15'),
        ('d', false, true,  false, date '2026-01-15', date '2026-01-15'),
        ('e', true,  true,  true,  date '2026-01-02', date '2026-01-15')
    ) t(posting_key, passes_title, passes_location, is_stale, first_seen_date, as_of_date)""")
    con.execute("""create table int_board_health (status varchar, source varchar,
        company_slug varchar, status_reason varchar, last_success_date date)""")
    con.executemany("insert into int_board_health values (?,?,?,?,?)", boards or [
        ("healthy", "lever", "acme", None, date(2026, 1, 15)),
        ("healthy", "greenhouse", "beta", None, date(2026, 1, 15)),
    ])
    con.execute("""create table mart_top_matches (
        rank int, score double, company_slug varchar, title varchar, location_match varchar,
        seniority varchar, why varchar, posting_url varchar, skill_score double,
        experience_score double, level_score double, freshness_score double,
        matched_skills varchar[], missing_required_skills varchar[], years_min int,
        first_seen_date date, posting_key varchar,
        pay_label varchar, pay_source varchar, pay_note varchar,
        n_postings int, also_in varchar[], size_score double, employees double)""")
    if rows:
        rows = [r + (None,) * (20 - len(r)) if len(r) < 20 else r for r in rows]
        rows = [r if len(r) >= 22 else (*r, 1, []) for r in rows]
        rows = [r if len(r) == 24 else (*r, None, None) for r in rows]
        con.executemany("insert into mart_top_matches values (" + ",".join("?" * 24) + ")", rows)
    con.close()


ROWS = [
    (1, 90.0, "acme", "Data Engineer <script>alert(1)</script>", "Chicago", "mid", "skills 90%",
     "https://example.test/a", 0.9, 1.0, 1.0, 1.0, ["SQL", "Python"], [], 3, date(2026, 1, 15), "a"),
    (2, 70.5, "beta", "Analytics Engineer", "Remote (United States)", "senior", "skills 60%",
     "javascript:alert(1)", None, 0.5, 0.8, 0.5, [], ["dbt"], None, date(2026, 1, 1), "b"),
]


def test_writes_dated_csv_and_html(tmp_path):
    make_db(tmp_path / "w.duckdb", ROWS)
    out = run(tmp_path / "w.duckdb", tmp_path / "reports", top=10)

    assert out == tmp_path / "reports" / "dt=2026-01-15"   # as-of date, not today
    rows = list(csv.DictReader((out / "top_matches.csv").open()))
    assert [r["rank"] for r in rows] == ["1", "2"]
    assert rows[0]["matched_skills"] == "SQL, Python"
    assert rows[0]["is_new"] == "True" and rows[1]["is_new"] == "False"
    assert rows[1]["missing_required_skills"] == "dbt"


def test_html_escapes_job_board_text_and_drops_unsafe_links(tmp_path):
    make_db(tmp_path / "w.duckdb", ROWS)
    page = (run(tmp_path / "w.duckdb", tmp_path / "r", top=10) / "top_matches.html").read_text()

    assert "<script>" not in page and "&lt;script&gt;" in page
    assert 'href="https://example.test/a"' in page
    assert "javascript:" not in page            # non-http(s) URL rendered as plain text
    # 'e' passes both filters but is stale: not a match (ADR-038)
    assert "2 matches (1 new) out of 5 open postings" in page
    assert "1 stale" in page


def test_rerun_overwrites_and_top_limits_rows(tmp_path):
    make_db(tmp_path / "w.duckdb", ROWS)
    run(tmp_path / "w.duckdb", tmp_path / "r", top=10)
    out = run(tmp_path / "w.duckdb", tmp_path / "r", top=1)

    assert sorted(p.name for p in out.iterdir()) == ["top_matches.csv", "top_matches.html"]
    assert len(list(csv.DictReader((out / "top_matches.csv").open()))) == 1


def test_empty_list_still_writes_a_report(tmp_path):
    make_db(tmp_path / "w.duckdb", [])
    out = run(tmp_path / "w.duckdb", tmp_path / "r", top=10)
    assert "No postings pass both filters today." in (out / "top_matches.html").read_text()


def test_board_health_section_lists_problem_boards_first(tmp_path):
    make_db(tmp_path / "w.duckdb", ROWS, boards=[
        ("healthy", "lever", "acme", None, date(2026, 1, 15)),
        ("failing", "ashby", "flaky", "failed on the last 1 attempted day(s): ReadTimeout", date(2026, 1, 14)),
        ("dead", "greenhouse", "<b>gone</b>", "not found (404) on the last 3 attempted day(s)", date(2026, 1, 11)),
        ("inactive", "lever", "old", None, date(2025, 12, 1)),
    ])
    page = (run(tmp_path / "w.duckdb", tmp_path / "r", top=10) / "top_matches.html").read_text()
    section = page[page.index("<h2>Board health</h2>"):]

    assert "1 dead · 1 failing · 1 healthy · 1 inactive" in section
    assert section.index("&lt;b&gt;gone&lt;/b&gt;") < section.index("flaky")   # dead before failing
    assert "<b>gone</b>" not in section                                     # escaped
    assert ">old<" not in section and ">acme<" not in section               # only boards needing a look


def test_all_healthy_is_one_line(tmp_path):
    make_db(tmp_path / "w.duckdb", ROWS)
    page = (run(tmp_path / "w.duckdb", tmp_path / "r", top=10) / "top_matches.html").read_text()
    assert "<h2>Board health</h2><div class=\"meta\">2 healthy.</div>" in page


def write_alerts(root, day, *alerts, raw_lines=()):
    import json
    d = root / f"dt={day}"
    d.mkdir(parents=True, exist_ok=True)
    with open(d / "alerts.jsonl", "a") as f:
        for a in alerts:
            f.write(json.dumps(a) + "\n")
        for line in raw_lines:
            f.write(line + "\n")


def test_recent_alerts_show_above_the_matches_newest_first(tmp_path):
    make_db(tmp_path / "w.duckdb", ROWS)
    alerts = tmp_path / "alerts"
    write_alerts(alerts, "2026-01-15", {"at": "2026-01-15T13:05:00+00:00", "kind": "task_failed",
                 "dag_id": "jobpipe_daily", "task_id": "dbt_build", "reason": "exit <1>"},
                 raw_lines=["{not json"])
    write_alerts(alerts, "2026-01-13", {"at": "2026-01-13T15:00:00+00:00", "kind": "run_timed_out",
                 "dag_id": "jobpipe_daily", "task_id": None, "reason": "timed_out"})
    write_alerts(alerts, "2026-01-10", {"at": "2026-01-10T13:00:00+00:00", "kind": "task_failed",
                 "dag_id": "jobpipe_daily", "task_id": "too_old", "reason": ""})

    page = (run(tmp_path / "w.duckdb", tmp_path / "reports", top=10, today=date(2026, 1, 15))
            / "top_matches.html").read_text()
    section = page[page.index("<h2>Pipeline alerts</h2>"):page.index("<thead><tr><th class=\"n\">#")]
    assert "2 in the last 3 days" in section            # malformed line and the 5-day-old one skipped
    assert section.index("dbt_build") < section.index("run timed out")   # newest first
    assert "exit &lt;1&gt;" in section and "too_old" not in section


def test_no_alerts_no_section(tmp_path):
    make_db(tmp_path / "w.duckdb", ROWS)
    page = (run(tmp_path / "w.duckdb", tmp_path / "reports", top=10) / "top_matches.html").read_text()
    assert "Pipeline alerts" not in page


def test_pay_column_marks_text_ranges(tmp_path):
    rows = [(*ROWS[0], "$150K–$190K", "text", "2 ranges in text (span of all)"),
            (*ROWS[1], "£60K–£70K", "structured", None)]
    make_db(tmp_path / "w.duckdb", rows)
    out = run(tmp_path / "w.duckdb", tmp_path / "r", top=10)
    page = (out / "top_matches.html").read_text()
    assert '<span title="2 ranges in text (span of all)">$150K–$190K</span><div class="why">from text</div>' in page
    assert "<span>£60K–£70K</span></td>" in page
    with open(out / "top_matches.csv") as f:
        got = {r["company_slug"]: (r["pay"], r["pay_source"]) for r in csv.DictReader(f)}
    assert got == {"acme": ("$150K–$190K", "text"), "beta": ("£60K–£70K", "structured")}


def test_grouped_role_says_where_else_it_is_posted(tmp_path):
    rows = [(*ROWS[0], None, None, None, 6, ["Remote (United States)", "Austin, TX", "Denver, CO", "NYC", "SF"]),
            (*ROWS[1], None, None, None, 2, [])]
    make_db(tmp_path / "w.duckdb", rows)
    out = run(tmp_path / "w.duckdb", tmp_path / "r", top=10)
    page = (out / "top_matches.html").read_text()
    assert '<div class="why">also in Remote (United States), Austin, TX, Denver, CO (+2)</div>' in page
    assert '<div class="why">1 more posting, same location</div>' in page
    assert "listed as" not in page   # 2 matching postings, 2 roles: nothing to explain
    with open(out / "top_matches.csv") as f:
        got = {r["company_slug"]: (r["n_postings"], r["also_in"]) for r in csv.DictReader(f)}
    assert got["acme"] == ("6", "Remote (United States); Austin, TX; Denver, CO; NYC; SF")


def test_summary_explains_when_postings_fold_into_fewer_roles():
    from jobpipe.report import roles_note
    assert roles_note({"matches": 12, "roles": 9}) == ", listed as 9 roles"
    assert roles_note({"matches": 9, "roles": 9}) == ""


def test_company_size_shown_under_company_and_as_a_part(tmp_path):
    rows = [(*ROWS[0], None, None, None, 1, [], 1.0, 812.0), (*ROWS[1], None, None, None, 1, [], None, None)]
    make_db(tmp_path / "w.duckdb", rows)
    out = run(tmp_path / "w.duckdb", tmp_path / "r", top=10)
    page = (out / "top_matches.html").read_text()
    assert '<td>acme<div class="why">~812 employees</div></td>' in page
    assert '<td>beta<div class="why">size unknown</div></td>' in page
    assert '<th class="n">Size</th>' in page and '<td class="n">100</td></tr>' in page
    with open(out / "top_matches.csv") as f:
        got = {r["company_slug"]: (r["size_score"], r["employees"]) for r in csv.DictReader(f)}
    assert got == {"acme": ("1.0", "812.0"), "beta": ("", "")}
