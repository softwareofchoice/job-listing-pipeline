"""Daily report: today's ranked list as CSV and a small HTML page (ADR-029),
with a board-health section (ADR-038) and recent pipeline alerts (ADR-040).

    python -m jobpipe.report                       # from data/warehouse.duckdb
    python -m jobpipe.report --top 50

Writes, for the latest fetch date in the warehouse (the scoring "as of" date,
ADR-025), not the wall clock:

    data/reports/dt=<YYYY-MM-DD>/top_matches.csv
    data/reports/dt=<YYYY-MM-DD>/top_matches.html

Same partition convention as the raw layer, so re-running on the same day
overwrites (idempotent), and each day's list is kept for comparison.

It only READS the warehouse (read_only=True). Building the tables is dbt's job;
this step just presents them. Run it after `dbt build` succeeds.

Pipeline alerts come from data/alerts/dt=*/alerts.jsonl, written by the
Airflow failure callbacks (airflow/dags/jobpipe_alerts.py). The last
ALERT_DAYS local days are shown, so a failure after yesterday's report (an
upload, say) still appears in today's.
"""
from __future__ import annotations

import argparse
import csv
import html
import io
import json
import logging
import os
import sys
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb

log = logging.getLogger("jobpipe.report")

COLUMNS = [
    "rank", "score", "is_new", "company_slug", "title", "location_match", "seniority",
    "years_min", "skill_score", "experience_score", "level_score", "freshness_score",
    "matched_skills", "missing_required_skills", "first_seen_date", "why", "posting_url",
    "pay", "pay_source", "pay_note", "n_postings", "also_in",
    "size_score", "employees",
]


def fetch(con: duckdb.DuckDBPyConnection, top: int) -> tuple[str, dict, list[dict]]:
    as_of = con.execute("select max(as_of_date) from int_posting_scores").fetchone()[0]
    if as_of is None:
        raise SystemExit("int_posting_scores is empty: run ingest and dbt build first")

    # Same rule as mart_top_matches: both filters, and not stale (ADR-038).
    summary = dict(zip(
        ["current_postings", "pass_title", "pass_location", "stale", "matches", "new_matches"],
        con.execute("""
            select
                count(*),
                count(*) filter (where passes_title),
                count(*) filter (where passes_location),
                count(*) filter (where is_stale),
                count(*) filter (where passes_title and passes_location and not is_stale),
                count(*) filter (where passes_title and passes_location and not is_stale
                                   and first_seen_date = as_of_date)
            from int_posting_scores
        """).fetchone()))
    # The list has one row per role (ADR-043); several matching postings can
    # be one role posted in several cities.
    summary["roles"] = con.execute("select count(*) from mart_top_matches").fetchone()[0]

    rel = con.execute(f"""
        select
            m.rank, m.score, m.first_seen_date = s.as_of_date as is_new,
            m.company_slug, m.title, m.location_match, m.seniority, m.years_min,
            m.skill_score, m.experience_score, m.level_score, m.freshness_score,
            array_to_string(m.matched_skills, ', ')          as matched_skills,
            array_to_string(m.missing_required_skills, ', ') as missing_required_skills,
            m.first_seen_date, m.why, m.posting_url,
            m.pay_label, m.pay_source, m.pay_note,
            m.n_postings, array_to_string(m.also_in, '; ') as also_in,
            m.size_score, m.employees
        from mart_top_matches as m
        join int_posting_scores as s using (posting_key)
        order by m.rank
        limit ?
    """, [top])
    rows = [dict(zip(COLUMNS, r)) for r in rel.fetchall()]
    return as_of.isoformat(), summary, rows


LOCAL_TZ = ZoneInfo("America/Chicago")  # the day boundary the alerts are filed under
ALERT_DAYS = 3


def fetch_alerts(alerts_root: Path, today: date, days: int = ALERT_DAYS) -> list[dict]:
    """Alerts from the last `days` local days, newest first. A malformed line
    is skipped (and logged) rather than breaking the report."""
    alerts = []
    for i in range(days):
        path = alerts_root / f"dt={(today - timedelta(days=i)).isoformat()}" / "alerts.jsonl"
        if not path.exists():
            continue
        for n, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            if not line.strip():
                continue
            try:
                alerts.append(json.loads(line))
            except json.JSONDecodeError:
                log.warning("skipping malformed alert %s:%d", path, n)
    alerts.sort(key=lambda a: a.get("at", ""), reverse=True)
    return alerts


def alerts_html(alerts: list[dict], days: int = ALERT_DAYS) -> str:
    """Shown above the matches: if the pipeline failed, the list below may be
    stale or partial, and that's the first thing to know."""
    if not alerts:
        return ""
    e = html.escape
    what = {"task_failed": "task failed", "run_timed_out": "run timed out"}
    rows = "\n".join(
        "<tr>"
        f"<td>{e(str(a.get('at', ''))[:16].replace('T', ' '))}</td>"
        f"<td>{e(str(a.get('dag_id') or ''))}</td>"
        f"<td>{e(str(a.get('task_id') or '–'))}</td>"
        f'<td><span class="status dead">{e(what.get(a.get("kind"), str(a.get("kind"))))}</span></td>'
        f"<td>{e(str(a.get('reason') or '')[:300])}</td>"
        "</tr>" for a in alerts)
    return f"""<h2>Pipeline alerts</h2>
<div class="meta">{len(alerts)} in the last {days} days (UTC times). Details: the Airflow UI
(http://localhost:8080) or <code>airflow/logs/</code>. An ingest failure usually means one board
failed; see Board health below.</div>
<div class="table"><table>
<thead><tr><th>When</th><th>DAG</th><th>Task</th><th>What</th><th>Reason</th></tr></thead>
<tbody>
{rows}
</tbody></table></div>"""


# Boards that need a look first; healthy and switched-off boards are only counted.
HEALTH_ORDER = ["dead", "empty", "failing", "never_fetched", "removed"]


def fetch_health(con: duckdb.DuckDBPyConnection) -> tuple[dict, list[dict]]:
    """(count per status, the boards that aren't healthy or inactive) from
    int_board_health (ADR-038)."""
    counts = dict(con.execute(
        "select status, count(*) from int_board_health group by 1 order by 1").fetchall())
    rel = con.execute("""
        select status, source, company_slug, status_reason, last_success_date
        from int_board_health
        where status not in ('healthy', 'inactive')
    """)
    cols = [d[0] for d in rel.description]
    problems = [dict(zip(cols, r)) for r in rel.fetchall()]
    problems.sort(key=lambda b: (HEALTH_ORDER.index(b["status"]), b["source"], b["company_slug"]))
    return counts, problems


def health_html(counts: dict, problems: list[dict]) -> str:
    e = html.escape
    tally = " · ".join(f"{n} {e(status)}" for status, n in sorted(counts.items()))
    if not problems:
        return f'<h2>Board health</h2><div class="meta">{tally}.</div>'
    rows = "\n".join(
        "<tr>"
        f'<td><span class="status {e(b["status"])}">{e(b["status"])}</span></td>'
        f"<td>{e(b['source'])}</td><td>{e(b['company_slug'])}</td>"
        f"<td>{e(b['status_reason'] or '')}</td>"
        f"<td>{e(str(b['last_success_date'] or 'never'))}</td>"
        "</tr>" for b in problems)
    return f"""<h2>Board health</h2>
<div class="meta">{tally}. Dead boards: set <code>active=false</code> in config/companies.csv
(or fix the slug). Their postings leave the list once stale.</div>
<div class="table"><table>
<thead><tr><th>Status</th><th>Source</th><th>Board</th><th>Why</th><th>Last success</th></tr></thead>
<tbody>
{rows}
</tbody></table></div>"""


def to_csv(rows: list[dict]) -> bytes:
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=COLUMNS, lineterminator="\n")
    w.writeheader()
    w.writerows(rows)
    return buf.getvalue().encode()


def roles_note(s: dict) -> str:
    roles = s.get("roles")
    return "" if roles is None or roles == s["matches"] else f", listed as {roles} roles"


def size_note(r: dict) -> str:
    """Company size from Diffbot (ADR-044), under the company name."""
    n = r.get("employees")
    if n is None:
        return '<div class="why">size unknown</div>'
    return f'<div class="why">~{int(n):,} employees</div>'


def also_in_note(r: dict, show: int = 3) -> str:
    """One row per role (ADR-043): where else the same role is posted."""
    places = [p for p in (r.get("also_in") or "").split("; ") if p]
    extra = (r.get("n_postings") or 1) - 1
    if extra < 1:
        return ""
    e = html.escape
    if places:
        text = "also in " + ", ".join(e(p) for p in places[:show])
        if len(places) > show:
            text += f" (+{len(places) - show})"
    else:
        text = f"{extra} more posting{'s' if extra > 1 else ''}, same location"
    return f'<div class="why">{text}</div>'


def pay_cell(r: dict) -> str:
    """Pay is display-only (ADR-042). A range read from the description text
    is marked, since a regex can pick up the wrong number."""
    e = html.escape
    if not r.get("pay"):
        return '<span class="why">–</span>'
    title = f' title="{e(r["pay_note"])}"' if r.get("pay_note") else ""
    mark = '<div class="why">from text</div>' if r.get("pay_source") == "text" else ""
    return f'<span{title}>{e(r["pay"])}</span>{mark}'


def to_html(as_of: str, summary: dict, rows: list[dict], health: str = "", alerts: str = "") -> bytes:
    """A single self-contained page: no scripts, no external assets. Every
    value from the data is escaped, since titles and URLs come from the
    job boards (untrusted text)."""
    e = html.escape

    def part(v):
        return "" if v is None else f"{round(100 * v)}"

    body = []
    for r in rows:
        url = r["posting_url"] or ""
        link = (f'<a href="{e(url)}" rel="noopener noreferrer">{e(r["title"])}</a>'
                if url.startswith(("https://", "http://")) else e(r["title"]))
        body.append(
            "<tr>"
            f'<td class="n">{r["rank"]}</td>'
            f'<td class="n score">{r["score"]:.1f}</td>'
            f'<td>{"<span class=new>new</span>" if r["is_new"] else ""}</td>'
            f"<td>{e(r['company_slug'])}{size_note(r)}</td>"
            f"<td>{link}<div class=why>{e(r['why'] or '')}</div></td>"
            f"<td>{e(r['location_match'] or '')}{also_in_note(r)}</td>"
            f"<td>{pay_cell(r)}</td>"
            f'<td class="n">{part(r["skill_score"])}</td>'
            f'<td class="n">{part(r["experience_score"])}</td>'
            f'<td class="n">{part(r["level_score"])}</td>'
            f'<td class="n">{part(r["freshness_score"])}</td>'
            f'<td class="n">{part(r["size_score"])}</td>'
            "</tr>")
    if not body:
        body.append('<tr><td colspan="12" class="empty">No postings pass both filters today.</td></tr>')

    s = summary
    page = f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Top matches {e(as_of)}</title>
<style>
  :root {{ color-scheme: light dark; --muted: #6b7280; --line: #e5e7eb; --accent: #2563eb; }}
  @media (prefers-color-scheme: dark) {{ :root {{ --line: #374151; --accent: #60a5fa; }} }}
  body {{ font: 14px/1.45 system-ui, sans-serif; margin: 24px auto; max-width: 1200px; padding: 0 16px; }}
  h1 {{ font-size: 20px; margin: 0 0 4px; }}
  .meta {{ color: var(--muted); margin-bottom: 16px; }}
  .table {{ overflow-x: auto; }}
  table {{ border-collapse: collapse; width: 100%; }}
  th, td {{ text-align: left; padding: 8px 10px; border-bottom: 1px solid var(--line); vertical-align: top; }}
  th {{ font-weight: 600; font-size: 12px; color: var(--muted); }}
  .n {{ text-align: right; font-variant-numeric: tabular-nums; }}
  .score {{ font-weight: 600; }}
  .why {{ color: var(--muted); font-size: 12px; margin-top: 2px; }}
  .new {{ font-size: 11px; padding: 1px 6px; border-radius: 9px; border: 1px solid var(--accent); color: var(--accent); }}
  .empty {{ color: var(--muted); text-align: center; padding: 24px; }}
  a {{ color: var(--accent); text-decoration: none; }}
  h2 {{ font-size: 16px; margin: 28px 0 4px; }}
  .status {{ font-size: 11px; padding: 1px 6px; border-radius: 9px; border: 1px solid currentColor; }}
  .status.dead {{ color: #dc2626; }}
  .status.empty, .status.failing {{ color: #d97706; }}
</style></head><body>
<h1>Top matches · {e(as_of)}</h1>
<div class="meta">{s['matches']} matches ({s['new_matches']} new){roles_note(s)} out of {s['current_postings']} open postings ·
{s['pass_title']} pass the title filter · {s['pass_location']} pass the location filter ·
{s['stale']} stale (board not fetched recently).
Parts are 0–100: skills, experience, level, freshness, company size.</div>
{alerts}
<div class="table"><table>
<thead><tr><th class="n">#</th><th class="n">Score</th><th></th><th>Company</th><th>Role</th><th>Location</th><th>Pay</th>
<th class="n">Skills</th><th class="n">Exp.</th><th class="n">Level</th><th class="n">Fresh</th><th class="n">Size</th></tr></thead>
<tbody>
{chr(10).join(body)}
</tbody></table></div>
{health}
</body></html>
"""
    return page.encode()


def _atomic_write(path: Path, data: bytes) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_bytes(data)
    os.replace(tmp, path)


def run(db: Path, out_root: Path, top: int, alerts_root: Path | None = None,
        today: date | None = None) -> Path:
    # data/reports -> data/alerts by default, so tests with a temp out_root
    # never pick up the real alerts.
    alerts_root = alerts_root if alerts_root is not None else out_root.parent / "alerts"
    today = today or datetime.now(LOCAL_TZ).date()
    alerts = fetch_alerts(alerts_root, today)
    con = duckdb.connect(str(db), read_only=True)
    try:
        as_of, summary, rows = fetch(con, top)
        health = health_html(*fetch_health(con))
    finally:
        con.close()

    out = out_root / f"dt={as_of}"
    out.mkdir(parents=True, exist_ok=True)
    _atomic_write(out / "top_matches.csv", to_csv(rows))
    _atomic_write(out / "top_matches.html", to_html(as_of, summary, rows, health, alerts_html(alerts)))
    log.info("report for %s: %d matches (%d new), %d recent alerts -> %s",
             as_of, summary["matches"], summary["new_matches"], len(alerts), out)
    return out


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--db", type=Path,
                   default=Path(os.environ.get("JOBPIPE_DUCKDB_PATH", "data/warehouse.duckdb")))
    p.add_argument("--out", type=Path, default=Path("data/reports"))
    p.add_argument("--top", type=int, default=100, help="rows to include")
    args = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    run(args.db, args.out, args.top)
    return 0


if __name__ == "__main__":
    sys.exit(main())
