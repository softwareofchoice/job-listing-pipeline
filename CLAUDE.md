# job-listing-pipeline

A learning project for data engineering practices. The owner wants to fully
understand each part of the system.

## Working conventions

- **Ask before implementing a feature for the first time.** Lay out the design
  options and trade-offs and let the owner choose before writing code.
- **Record every design decision in [docs/decisions.md](docs/decisions.md)**
  as a new ADR (next number, Context / Decision / Alternatives / Consequences,
  dated). Never rewrite an accepted ADR: add a new one that supersedes it.
  Move items out of "Open questions" when they're decided.
- Keep the raw layer untouched (ADR-002); filtering and ranking belong in the
  final mart (ADR-006).
- Never commit secrets. They live in the git-ignored `.env` (ADR-009); add new
  variable names, without values, to `.env.example`.

## Commands

```bash
.venv/bin/pytest -q
PYTHONPATH=src .venv/bin/python -m jobpipe.ingest
PYTHONPATH=src .venv/bin/python -m jobpipe.discover --dry-run
PYTHONPATH=src .venv/bin/python -m jobpipe.enrich --dry-run   # company sizes from Diffbot (ADR-044)
.venv/bin/dbt build --project-dir dbt --profiles-dir dbt   # from repo root
PYTHONPATH=src .venv/bin/python -m jobpipe.rebuild   # rebuild from raw in batches (not --full-refresh, ADR-041)
PYTHONPATH=src .venv/bin/python -m jobpipe.report
PYTHONPATH=src .venv/bin/python -m jobpipe.upload --dry-run
PYTHONPATH=src .venv/bin/python -m jobpipe.export   # --write-schemas after model column changes
terraform -chdir=infra/terraform/main plan     # setup: infra/terraform/README.md
terraform -chdir=infra/terraform/snowflake plan   # Snowflake (ADR-048); setup: its README.md
docker compose -f airflow/docker-compose.yaml up -d --build   # Airflow UI: localhost:8080
```

Airflow is deliberately NOT installed in `.venv` (ADR-027); `tests/test_dags.py`
is skipped there and explains how to run it.
