"""Weekly discovery: find new job boards and append them to config/companies.csv
(ADR-007, ADR-008, ADR-028).

Runs Monday 06:00 Chicago, an hour before the daily run, so new boards are
fetched the same morning. Needs BRAVE_API_KEY in the repo's .env (ADR-009);
without it the task fails with a clear message.

It edits a version-controlled file in your working tree: review the change
with `git diff config/companies.csv` and commit it.

Then `enrich` looks up company sizes on Diffbot (ADR-044) for companies never
looked up or last looked up over 90 days ago. Needs DIFFBOT_TOKEN in .env;
without it the task shows as skipped. New boards from discovery have no
company_domain yet, so they're looked up by name until you fill one in.
"""
from __future__ import annotations

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG
from airflow.timetables.trigger import CronTriggerTimetable

from jobpipe_common import WEEKLY_RUN_TIMEOUT, DEFAULT_ARGS, HOME, TASK_ENV, TZ, VENV, on_run_failure

with DAG(
    dag_id="jobpipe_weekly_discovery",
    description="Find boards hiring for the discovery titles (Brave Search), then look up company sizes (Diffbot)",
    schedule=CronTriggerTimetable("0 6 * * 1", timezone=TZ),   # Monday 06:00 Chicago
    start_date=TZ.datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=WEEKLY_RUN_TIMEOUT,          # ADR-040
    on_failure_callback=on_run_failure,   # alerts only on timeout; tasks report themselves
    default_args=DEFAULT_ARGS,
    doc_md=__doc__,
    tags=["jobpipe"],
) as dag:
    discover = BashOperator(
        task_id="discover",
        bash_command=f"{VENV}/python -m jobpipe.discover",
        cwd=HOME,
        env=TASK_ENV,
        append_env=True,
    )

    # Company size from Diffbot (ADR-044): companies never looked up, or last
    # looked up over 90 days ago, at most 20 calls (13 s apart: ~5 min).
    # After discover so newly added boards are included, but all_done: the
    # boards already listed still need sizes if discovery failed. Exits 99
    # ("skipped") while DIFFBOT_TOKEN isn't set. The next daily dbt build
    # picks the sizes up.
    enrich = BashOperator(
        task_id="enrich",
        bash_command=f"{VENV}/python -m jobpipe.enrich",
        cwd=HOME,
        env=TASK_ENV,
        append_env=True,
        trigger_rule="all_done",
    )

    discover >> enrich
