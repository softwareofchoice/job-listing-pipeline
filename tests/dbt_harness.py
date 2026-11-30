"""Build the dbt project against a hand-made raw layer in a temp folder.

Shared by the dbt end-to-end tests: each test module describes the raw
fetches it wants, and gets back a read-only DuckDB connection to the result.
"""
import json
import os
import shutil
import subprocess
from datetime import date
from pathlib import Path

import duckdb
import pytest

from jobpipe.storage import LocalRawStore

REPO = Path(__file__).resolve().parents[1]
DBT = REPO / ".venv" / "bin" / "dbt"

requires_dbt = pytest.mark.skipif(not DBT.exists() and not shutil.which("dbt"), reason="dbt not installed")


def day(n: int) -> date:
    return date(2026, 1, n)


class Failed:
    """A failed fetch in a test scenario: no raw partition, only a manifest entry."""

    def __init__(self, http_status: int | None, error: str):
        self.http_status, self.error = http_status, error


NOT_FOUND = Failed(404, "HTTPError: 404 Client Error: Not Found")
SERVER_ERROR = Failed(503, "HTTPError: 503 Server Error: Service Unavailable")
TIMEOUT = Failed(None, "ReadTimeout: read timed out")
NOT_ATTEMPTED = object()  # the board wasn't in that day's run at all


def write_raw(raw: Path, fetches: dict) -> None:
    """fetches: {(source, company): {day_number: [posting, ...] | Failed | NOT_ATTEMPTED}}.

    Like ingest, every day gets a run manifest (_runs/dt=*/run_test.json)
    listing each board's attempt. A list is a successful fetch (raw partition
    + "ok"). A Failed is a failed attempt (manifest entry only). A day that's
    MISSING for a board, on a day another board was fetched, also counts as a
    failed attempt (generic error), so older scenarios keep meaning "that
    fetch failed". NOT_ATTEMPTED leaves the board out of that day's manifest.
    """
    store = LocalRawStore(raw)
    all_days = sorted({n for days in fetches.values() for n in days})
    manifests = {n: [] for n in all_days}
    for (source, company), days in fetches.items():
        for n in all_days:
            dt = day(n).isoformat()
            outcome = days.get(n, Failed(500, "HTTPError: 500 Server Error"))
            if outcome is NOT_ATTEMPTED:
                continue
            entry = {"company": company, "source": source, "url": f"https://example.test/{company}"}
            if isinstance(outcome, Failed):
                entry.update(status="failed", http_status=outcome.http_status, error=outcome.error)
                if outcome.http_status is None:
                    del entry["http_status"]  # like ingest: no response, no status
            else:
                jobs = outcome
                body = jobs if source == "lever" else {"jobs": jobs}
                store.write(source, dt, company, json.dumps(body).encode(),
                            {"source": source, "company_slug": company, "dt": dt,
                             "http_status": 200, "n_postings": len(jobs), "run_id": "test",
                             "fetched_at": f"{dt}T06:00:00+00:00", "sha256": "x"})
                entry.update(status="ok", http_status=200, n_postings=len(jobs))
            manifests[n].append(entry)
    for n, results in manifests.items():
        store.write_run_manifest(day(n).isoformat(), "test", {
            "run_id": "test", "dt": day(n).isoformat(), "results": results,
            "n_ok": sum(r["status"] == "ok" for r in results),
            "n_failed": sum(r["status"] != "ok" for r in results)})


def write_companies(path: Path, fetches: dict, inactive: set = frozenset()) -> None:
    """companies.csv listing every board in the scenario; (source, slug) in
    `inactive` gets active=false."""
    lines = ["company_slug,company_name,source,active,discovered_via,discovered_at"]
    for source, company in fetches:
        active = "false" if (source, company) in inactive else "true"
        lines.append(f"{company},{company.title()},{source},{active},test,2026-01-01")
    path.write_text("\n".join(lines) + "\n")


def dbt_vars(tmp: Path, raw_root: str | None = None, extra_vars: dict | None = None) -> dict:
    return {"raw_root": raw_root or str(tmp / "raw"), "companies_csv": str(tmp / "companies.csv"),
            **(extra_vars or {})}


def run_dbt(tmp: Path, *args: str, name: str = "test", raw_root: str | None = None,
            env: dict | None = None, extra_vars: dict | None = None) -> None:
    """Run one dbt command (e.g. "build", or "run", "-s", "...") against
    tmp/<name>.duckdb, reading tmp/raw unless raw_root says otherwise."""
    result = subprocess.run(
        [str(DBT) if DBT.exists() else "dbt", *args,
         "--project-dir", "dbt", "--profiles-dir", "dbt",
         "--target-path", str(tmp / f"target_{name}"),
         "--vars", json.dumps(dbt_vars(tmp, raw_root, extra_vars))],
        cwd=REPO, env=dbt_env(tmp, name, env), capture_output=True, text=True)
    assert result.returncode == 0, result.stdout[-4000:]


def dbt_env(tmp: Path, name: str = "test", env: dict | None = None) -> dict:
    return {**os.environ, **(env or {}),
            "JOBPIPE_DUCKDB_PATH": str(tmp / f"{name}.duckdb"), "DBT_LOG_PATH": str(tmp / "logs")}


def build_warehouse(tmp: Path, fetches: dict, raw_root: str | None = None,
                    env: dict | None = None, name: str = "test",
                    inactive: set = frozenset(), extra_vars: dict | None = None) -> duckdb.DuckDBPyConnection:
    """Write the raw layer and a companies.csv under tmp, then `dbt build`
    into tmp/<name>.duckdb. raw_root overrides where dbt reads from (e.g. an
    s3:// copy of tmp/raw)."""
    write_raw(tmp / "raw", fetches)
    write_companies(tmp / "companies.csv", fetches, inactive)
    run_dbt(tmp, "build", name=name, raw_root=raw_root, env=env, extra_vars=extra_vars)
    return duckdb.connect(str(tmp / f"{name}.duckdb"), read_only=True)
