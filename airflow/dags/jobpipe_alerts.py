"""Failure alerts for the pipeline's scheduled runs (ADR-040).

Two callbacks, attached in jobpipe_common.py and the DAG definitions:

    on_task_failure  a task failed for good (retries used up, or killed by
                     its execution_timeout)
    on_run_failure   a whole run failed; we only alert when it was NOT
                     already reported by a task, i.e. dagrun_timeout

Each alert is:
  1. appended as one JSON line to data/alerts/dt=<YYYY-MM-DD>/alerts.jsonl,
     which the daily report shows (jobpipe.report), and
  2. POSTed to JOBPIPE_ALERT_WEBHOOK_URL if it's set (environment variable or
     the repo's .env), as {"text": ..., "content": ...}: Slack reads "text",
     Discord reads "content".

Standard library only: callbacks run in Airflow's own Python, which doesn't
have the pipeline's packages (ADR-027). They never raise: a broken alert must
not turn into a second failure.

Limit: these callbacks are code in the DAG folder. If the bind mounts are gone
(the reason this exists), Airflow can't load them either. That case is
covered by the mount guard in the image (airflow/bin/mount-guard), which
sends the webhook itself.
"""
from __future__ import annotations

import json
import logging
import os
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

log = logging.getLogger("jobpipe.alerts")

HOME = Path(os.environ.get("JOBPIPE_HOME", "/opt/jobpipe/project"))
LOCAL_TZ = ZoneInfo("America/Chicago")  # same calendar as the schedules and reports
WEBHOOK_VAR = "JOBPIPE_ALERT_WEBHOOK_URL"

# Recorded in the report, but not pushed. ingest exits 1 when ANY board fails
# (ADR-028), which happens most days somewhere among the boards; the report's
# board-health section already says which board and why (ADR-038). A push for
# that every morning would teach you to ignore the pushes.
REPORT_ONLY_TASKS = {"ingest"}


def _get(obj, name, default=None):
    """Context values are objects (TaskInstance, DagRun) or missing; be lenient."""
    if obj is None:
        return default
    if isinstance(obj, dict):
        return obj.get(name, default)
    return getattr(obj, name, default)


def build_alert(context: dict, kind: str, now: datetime | None = None) -> dict:
    """kind: task_failed | run_timed_out.

    For a run timeout, Airflow 3 builds one of two contexts (see
    dag_processing/processor.py): a minimal {"dag", "run_id", "reason"}, or a
    full task context for the run's last UNFINISHED task. task_id is then that
    task, i.e. where the run was stuck."""
    now = now or datetime.now(timezone.utc)
    ti = context.get("ti") or context.get("task_instance")
    run = context.get("dag_run")
    if kind == "run_timed_out":
        reason = ""  # the reason is always "timed_out"; `kind` already says so
    else:
        reason = context.get("exception") or context.get("reason") or ""
    return {
        "at": now.isoformat(timespec="seconds"),
        "kind": kind,
        "dag_id": _get(ti, "dag_id") or _get(run, "dag_id") or _get(context.get("dag"), "dag_id"),
        "run_id": _get(ti, "run_id") or _get(run, "run_id") or context.get("run_id"),
        "task_id": _get(ti, "task_id"),
        "try_number": _get(ti, "try_number"),
        "reason": f"{type(reason).__name__}: {reason}" if isinstance(reason, BaseException) else str(reason),
    }


def message(alert: dict) -> str:
    dag = alert["dag_id"] or "?"
    if alert["kind"] == "run_timed_out":
        text = f"jobpipe: {dag} run timed out"
        if alert["task_id"]:
            text += f" (unfinished: {alert['task_id']})"
    else:
        text = f"jobpipe: {dag}.{alert['task_id'] or '?'} task failed"
    if alert["reason"]:
        text += f": {alert['reason'][:300]}"
    return text + f" (run {alert['run_id']})"


def write_alert(alert: dict, home: Path = HOME) -> Path:
    """Append-only event log, one file per local day. Appending one short line
    with O_APPEND is atomic enough here: there's one writer at a time
    (one-slot pool, ADR-028)."""
    day = datetime.fromisoformat(alert["at"]).astimezone(LOCAL_TZ).date().isoformat()
    path = home / "data" / "alerts" / f"dt={day}" / "alerts.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(alert, sort_keys=True) + "\n")
    return path


def webhook_url(home: Path = HOME) -> str | None:
    """Environment variable first, then the repo's .env (same precedence as
    load_dotenv(override=False), ADR-009)."""
    if os.environ.get(WEBHOOK_VAR):
        return os.environ[WEBHOOK_VAR]
    try:
        lines = (home / ".env").read_text(encoding="utf-8").splitlines()
    except OSError:
        return None
    url = None
    for line in lines:
        key, sep, value = line.strip().partition("=")
        if sep and key.strip() == WEBHOOK_VAR:
            url = value.strip().strip("'\"") or None
    return url


def post_webhook(url: str, text: str, timeout: float = 10) -> None:
    body = json.dumps({"text": text, "content": text}).encode()
    req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310 (URL is the owner's own setting)
        resp.read()


def send(alert: dict, home: Path = HOME) -> None:
    try:
        write_alert(alert, home)
    except Exception:  # noqa: BLE001
        log.exception("could not record the alert")
    # Only a plain task failure of a report-only task stays quiet. A run that
    # timed out while ingest was unfinished is exactly what must be pushed.
    if alert["kind"] == "task_failed" and alert["task_id"] in REPORT_ONLY_TASKS:
        return
    url = webhook_url(home)
    if not url:
        return
    try:
        post_webhook(url, message(alert))
    except Exception:  # noqa: BLE001
        log.exception("could not send the alert webhook")


def on_task_failure(context: dict) -> None:
    send(build_alert(context, "task_failed"))


def on_run_failure(context: dict) -> None:
    # A run that failed because a task failed was already reported by
    # on_task_failure; only a timeout (dagrun_timeout) is new information.
    if "timed_out" not in str(context.get("reason") or ""):
        return
    send(build_alert(context, "run_timed_out"))
