"""Shared settings for the jobpipe DAGs (ADR-027, ADR-028).

Tasks run the pipeline's own interpreter from a separate virtualenv inside the
image (/opt/jobpipe/venv), in the bind-mounted repo (JOBPIPE_HOME), exactly
like the commands in CLAUDE.md. Airflow only schedules and observes them.
"""
from __future__ import annotations

import os
from datetime import timedelta

import pendulum

from jobpipe_alerts import on_run_failure, on_task_failure  # noqa: F401 (re-exported for the DAGs)

HOME = os.environ.get("JOBPIPE_HOME", "/opt/jobpipe/project")
VENV = "/opt/jobpipe/venv/bin"
TZ = pendulum.timezone("America/Chicago")

# Passed to every BashOperator. append_env=True keeps the container's own
# environment (PATH etc.) and adds these.
TASK_ENV = {"PYTHONPATH": f"{HOME}/src"}

# One-slot pool created by airflow-init: tasks that share companies.csv or the
# DuckDB file never overlap, even across DAGs.
POOL = "jobpipe"

DEFAULT_ARGS = {
    "owner": "jobpipe",
    "pool": POOL,
    "retries": 0,
    # Kills a task that runs too long. It can't help when a task never STARTS
    # (e.g. the scheduler lost its mounts), which is what dagrun_timeout on
    # each DAG is for (ADR-040).
    "execution_timeout": timedelta(minutes=30),
    # Final failure of a task -> data/alerts/ (shown in the report) and the
    # optional webhook (ADR-040).
    "on_failure_callback": on_task_failure,
}

# Whole-run limits (ADR-040). With max_active_runs=1, a run that hangs would
# otherwise block every later run (it blocked one for 27 h on 2026-11-26).
# Generous: a normal daily run takes minutes. A timed-out run is marked
# failed, so the next scheduled run can start.
DAILY_RUN_TIMEOUT = timedelta(hours=3)
WEEKLY_RUN_TIMEOUT = timedelta(hours=1)
