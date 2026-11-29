"""Airflow failure callbacks (airflow/dags/jobpipe_alerts.py, ADR-040).

The module is standard-library only, so it's tested here without Airflow:
fake contexts in, alert files and webhook requests out."""
import json
import sys
import threading
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "airflow" / "dags"))
import jobpipe_alerts as alerts  # noqa: E402


@pytest.fixture
def webhook():
    received = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            received.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
            self.send_response(204)
            self.end_headers()

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}/", received
    server.shutdown()


@pytest.fixture(autouse=True)
def no_env_webhook(monkeypatch):
    monkeypatch.delenv(alerts.WEBHOOK_VAR, raising=False)


def task_context(task_id="dbt_build", exc=None):
    ti = SimpleNamespace(dag_id="jobpipe_daily", run_id="scheduled__2026-01-15", task_id=task_id, try_number=1)
    return {"ti": ti, "exception": exc or RuntimeError("Bash command failed. The command returned a non-zero exit code 1.")}


def read_alerts(home):
    return [json.loads(line) for f in sorted((home / "data" / "alerts").rglob("alerts.jsonl"))
            for line in f.read_text().splitlines()]


def test_task_failure_is_recorded_and_pushed(tmp_path, webhook, monkeypatch):
    url, received = webhook
    (tmp_path / ".env").write_text(f"OTHER=1\n{alerts.WEBHOOK_VAR}='{url}'\n")
    monkeypatch.setattr(alerts, "HOME", tmp_path)
    alerts.send(alerts.build_alert(task_context(), "task_failed"), home=tmp_path)

    [a] = read_alerts(tmp_path)
    assert a["task_id"] == "dbt_build" and a["reason"].startswith("RuntimeError: Bash command failed")
    [msg] = received
    assert msg["text"] == msg["content"]
    assert msg["text"].startswith("jobpipe: jobpipe_daily.dbt_build task failed: RuntimeError")


def test_ingest_failure_goes_to_the_report_but_is_not_pushed(tmp_path, webhook):
    url, received = webhook
    (tmp_path / ".env").write_text(f"{alerts.WEBHOOK_VAR}={url}\n")
    alerts.send(alerts.build_alert(task_context("ingest"), "task_failed"), home=tmp_path)
    assert [a["task_id"] for a in read_alerts(tmp_path)] == ["ingest"]
    assert received == []


def test_alerts_are_filed_under_the_local_day(tmp_path):
    # 03:30 UTC on Jan 16 is still Jan 15 in Chicago, matching the schedules and reports
    now = datetime(2026, 1, 16, 3, 30, tzinfo=timezone.utc)
    path = alerts.write_alert(alerts.build_alert(task_context(), "task_failed", now=now), home=tmp_path)
    assert path.parent.name == "dt=2026-01-15"


def test_run_callback_only_alerts_on_timeout(tmp_path, monkeypatch):
    sent = []
    monkeypatch.setattr(alerts, "send", sent.append)
    run = SimpleNamespace(dag_id="jobpipe_daily", run_id="scheduled__2026-01-15")
    alerts.on_run_failure({"dag_run": run, "reason": "task_failure"})   # a task already reported it
    alerts.on_run_failure({"dag_run": run, "reason": "timed_out"})
    [a] = sent
    assert a["kind"] == "run_timed_out" and a["task_id"] is None and a["dag_id"] == "jobpipe_daily"
    assert "run timed out" in alerts.message(a)


def test_timeout_with_minimal_context_still_names_the_dag(tmp_path, monkeypatch):
    # Airflow's minimal DAG-callback context: no dag_run, no ti (processor.py)
    sent = []
    monkeypatch.setattr(alerts, "send", sent.append)
    alerts.on_run_failure({"dag": SimpleNamespace(dag_id="jobpipe_weekly_discovery"),
                           "run_id": "scheduled__2026-01-12", "reason": "timed_out"})
    [a] = sent
    assert (a["dag_id"], a["run_id"], a["task_id"]) == ("jobpipe_weekly_discovery", "scheduled__2026-01-12", None)
    assert alerts.message(a) == "jobpipe: jobpipe_weekly_discovery run timed out (run scheduled__2026-01-12)"


def test_timeout_stuck_in_ingest_is_still_pushed(tmp_path, webhook):
    # The full context carries the run's last UNFINISHED task. If that's
    # ingest, the report-only rule for ingest failures must not swallow it.
    url, received = webhook
    (tmp_path / ".env").write_text(f"{alerts.WEBHOOK_VAR}={url}\n")
    ctx = {**task_context("ingest"), "reason": "timed_out"}
    alerts.send(alerts.build_alert(ctx, "run_timed_out"), home=tmp_path)
    [msg] = received
    assert msg["text"] == "jobpipe: jobpipe_daily run timed out (unfinished: ingest) (run scheduled__2026-01-15)"


def test_env_var_wins_over_env_file(tmp_path, monkeypatch):
    (tmp_path / ".env").write_text(f"{alerts.WEBHOOK_VAR}=http://from-file.invalid/\n")
    assert alerts.webhook_url(tmp_path) == "http://from-file.invalid/"
    monkeypatch.setenv(alerts.WEBHOOK_VAR, "http://from-env.invalid/")
    assert alerts.webhook_url(tmp_path) == "http://from-env.invalid/"


def test_empty_or_missing_setting_sends_nothing(tmp_path):
    assert alerts.webhook_url(tmp_path) is None
    (tmp_path / ".env").write_text(f"{alerts.WEBHOOK_VAR}=\n")
    assert alerts.webhook_url(tmp_path) is None


def test_a_broken_webhook_never_raises(tmp_path):
    # Nothing listens on port 9: the POST fails, the callback must not.
    (tmp_path / ".env").write_text(f"{alerts.WEBHOOK_VAR}=http://127.0.0.1:9/\n")
    alerts.send(alerts.build_alert(task_context(), "task_failed"), home=tmp_path)
    assert len(read_alerts(tmp_path)) == 1   # still recorded for the report


def test_unwritable_alert_dir_never_raises(tmp_path):
    (tmp_path / "data").write_text("a file where the directory should be")
    alerts.send(alerts.build_alert(task_context(), "task_failed"), home=tmp_path)
