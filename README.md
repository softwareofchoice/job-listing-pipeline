# job-listing-pipeline

Pipeline that finds companies hiring for data roles, pulls their job postings
from public job-board APIs (Greenhouse, Lever, Ashby), stores them raw, and
(soon) models and ranks them.

Design decisions and their trade-offs: [docs/decisions.md](docs/decisions.md).

## Setup

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/pytest -q
```

## Discovery (weekly)

Finds job boards hiring for the titles in `config/discovery_titles.txt` and
appends the valid ones to `config/companies.csv`.

```
discovery_titles.txt -> Brave Search (site:<board host> "<title>") -> slugs
                     -> validate against the board's API -> companies.csv
```

```bash
cp .env.example .env            # then set BRAVE_API_KEY (https://brave.com/search/api/)
PYTHONPATH=src .venv/bin/python -m jobpipe.discover --dry-run   # preview
PYTHONPATH=src .venv/bin/python -m jobpipe.discover             # append new boards
```

Default: 16 queries per run (4 titles x 4 hosts, 1 page), capped by
`--max-queries`. Roughly $0.08 a run at $5 per 1,000 requests.

Volume limits (ADR-039): a board needs at least one posting whose title
passes your title filter (`dbt/seeds/profile_titles.csv`). Boards are ranked
by that count of relevant postings; each run appends at most 50
(`--max-new`), switches on only the top 5 (`--activate-top`) and queues the
rest with `active=false`. Review the queue in `git diff config/companies.csv`
(columns `discovered_postings`, `discovered_relevant`, `discovery_flags`)
and set `active=true` on the ones you want. Boards in
`config/discovery_exclude.txt` (e.g. aggregators) are never added.

## Company size (weekly, Diffbot)

The job boards don't say how big a company is, so `jobpipe.enrich` asks
Diffbot's Knowledge Graph, keyed on the `company_domain` column of
`config/companies.csv` (by name when it's blank). It runs after discovery in
the weekly DAG and looks up only companies never looked up, or last looked up
over 90 days ago (ADR-044).

```bash
PYTHONPATH=src .venv/bin/python -m jobpipe.enrich --dry-run   # who's due, no calls
PYTHONPATH=src .venv/bin/python -m jobpipe.enrich             # needs DIFFBOT_TOKEN in .env
```

Responses are stored like raw postings, under `data/enrichment/`. dbt only
trusts a match whose homepage is the domain you gave (or, without a domain, an
exact name match with a high score). `int_company_size.size_status` says why a
company has no size. Scoring prefers companies of 200–1,000 employees: set the
window, the falloff per doubling outside it and the weight in
`dbt/seeds/profile_settings.csv`.

**Fill in `company_domain`** for new boards from discovery, and for `xai`,
`extend`, `arcadia` and `distributed-spectrum`, which were left blank on
purpose: their slugs don't say which company they are.

## Ingestion (daily)

```
config/companies.csv  ->  ingest  ->  data/raw/source=*/dt=*/company=*/response.json.gz
                                      data/raw/_runs/dt=*/run_*.json   (run manifest)
```

```bash
PYTHONPATH=src .venv/bin/python -m jobpipe.ingest            # today
PYTHONPATH=src .venv/bin/python -m jobpipe.ingest --dt 2026-11-10 --source lever
```

Key properties: raw bytes stored unchanged (gzip-compressed, ~10x smaller), Hive-style partitions, idempotent
per (source, dt, company), atomic writes, per-company failure isolation,
retries with backoff on 429/5xx, 1 request per board per run.

To add a company by hand, add a row to `config/companies.csv` with
`discovered_via=manual`. The slug is the part of the board URL after the host,
e.g. `jobs.lever.co/<slug>`.

## Transformation (dbt + DuckDB)

```
data/raw/**/response.json.gz ─┬─ stg_greenhouse__postings ─┐                       ┌─ int_posting_observations ─┐  (incremental:
                              ├─ stg_lever__postings ──────┼─ int_postings__daily ─┤                            │   new days only)
                              └─ stg_ashby__postings ──────┘   (view, all days)    └─ int_posting_attributes ───┤
data/raw/**/_metadata.json ───── stg_raw__fetches ──────────────────────────────────────────────────────────────┴─ int_postings__scd2
```

```bash
.venv/bin/dbt build --project-dir dbt --profiles-dir dbt     # run models + data tests
PYTHONPATH=src .venv/bin/python -m jobpipe.rebuild           # rebuild from raw, 7 days per batch
```

Run from the repo root. Output goes to `data/warehouse.duckdb`.

- **Staging** (views): one row per posting per fetch day, with the same columns
  for every provider, read straight from the raw files (ADR-011), and
  `description_text` cleaned from HTML (ADR-012).
- **Incremental tables** (ADR-041): each build parses only the newest raw
  days (plus 2 days of lookback, for same-day re-runs).
  `int_posting_observations` keeps one narrow row per posting per day (key +
  hash of its attributes). `int_posting_attributes` keeps the full attributes
  once per version.
- **`int_postings__scd2`** (table): one row per *version* of a posting, with
  `valid_from` / `valid_to` / `end_reason` (`changed` or `closed`), rebuilt
  every run from the observations (ADR-013). A posting closes when it's
  missing from a successful fetch of its board; failed fetches are skipped
  (ADR-014).
- **Rebuilding from raw** (after changing how staging parses or hashes):
  use `jobpipe.rebuild`, not `dbt build --full-refresh`, which would parse
  all of history in one query and run out of memory once there are weeks of
  data.

Example: what changed or closed recently?

```sql
select posting_key, title, valid_from, valid_to, end_reason
from int_postings__scd2
where end_reason is not null
order by valid_to desc;
```

## Feature extraction (dbt)

```
int_postings__scd2 ── int_posting_lines ─┬─ int_posting_skills ──────┐
seeds/skills.csv ────────────────────────┘                           ├─ int_posting_features
                                         └─ int_posting_experience ──┘
```

One row per posting **version** in `int_posting_features`:

- **Skills** from a regex dictionary, `dbt/seeds/skills.csv` (ADR-015, ADR-020), each
  tagged `required`, `preferred` or `unspecified` by the section it appears
  in (ADR-016). To track a new skill, add a row and run `dbt build`.
- **Years of experience:** every mention is kept in `int_posting_experience`;
  `years_min` / `years_max` summarize them (ADR-017).
- **Seniority** from title keywords, falling back to years (ADR-018), with
  `seniority_source` saying which rule decided.
- **Pay** (`int_posting_pay`, ADR-042): the provider's structured salary
  (Lever, Ashby) or a `$X - $Y` range from the description (`pay_source`),
  with sanity rules noted in `pay_note`. Shown in the report, not scored.

Which skills do data-engineering postings ask for?

```sql
select skill, requirement_level, count(*) as postings
from int_posting_skills s
join int_posting_features f using (posting_version_key)
where f.is_current and f.title ilike '%data engineer%'
group by all
order by postings desc;
```

## Scoring (Stage 4)

```
int_posting_features ─┐
int_postings__scd2 ───┼─ int_posting_scores ── mart_top_matches   (your ranked list)
profile_* seeds ──────┘
```

Your profile is five CSVs in `dbt/seeds/` (ADR-022): skills and weights,
settings (years of experience, score weights), level fit, title rules, and
location rules. Edit them and re-run `dbt build`.

- **Hard filters** (ADR-023): job function (title) and location (Chicago, or
  remote within the US). Applied only in `mart_top_matches`;
  `int_posting_scores` keeps every current posting with `passes_title` /
  `passes_location` flags so you can see why something was filtered.
- **Score** (ADR-024): 0–100, a weighted sum of skill match (50), experience
  fit (25), level fit (15) and freshness (10). Unknown parts count as 0.5.
- **Freshness** (ADR-025): halves every 14 days since the pipeline first saw
  the posting.

```sql
select rank, score, company_slug, title, location_match, why, posting_url
from mart_top_matches order by rank limit 20;
```

## Board health

dbt reads the run manifests (`data/raw/_runs/`) and gives each board a status
in `int_board_health` (ADR-038): `healthy`, `failing`, `dead` (3 days of
404/410, or 7 days of any failure), `empty` (7 days of `[]`), `inactive`,
`never_fetched` or `removed`. Only days the pipeline actually ran count.

Nothing is switched off automatically. Dead boards show up in the report's
*Board health* section and as a WARN in `dbt build`; set `active=false` for
them in `config/companies.csv`. Postings whose board hasn't been fetched
successfully for more than 7 days are marked `is_stale` and leave the
ranked list (they stay current in the SCD2 history).

## Scheduling (Stage 5a: Airflow)

```
jobpipe_daily             07:00 Chicago   ingest ─┬─> dbt_build ─┬─> report
                                                  │              └─> export_curated ──> upload_curated   (Athena, 5c)
                                                  └─> upload_raw   (S3, Stage 5b)
jobpipe_weekly_discovery  Mon 06:00       discover
```

Airflow 3 runs in Docker with a lean setup: LocalExecutor + Postgres (ADR-027).
Tasks run the pipeline from its own virtualenv inside the image, in the
bind-mounted repo, so they're the same commands you run by hand. Design:
ADR-028. Each run writes `data/reports/dt=<date>/top_matches.{csv,html}`
(ADR-029).

Requires Docker Desktop with **WSL integration** enabled for your distro
(Settings → Resources → WSL integration).

```bash
docker compose -f airflow/docker-compose.yaml up -d --build   # first time: builds the image
```

Open http://localhost:8080 and **unpause** the two DAGs (new DAGs start
paused). With `catchup=False`, unpausing after 07:00 runs today's slot once.

```bash
docker compose -f airflow/docker-compose.yaml ps        # health of each service
docker compose -f airflow/docker-compose.yaml down      # stop (keeps run history)
```

**When something goes wrong (ADR-040).**

- Failed tasks and timed-out runs are listed under *Pipeline alerts* at the
  top of the report. To also get a push, set `JOBPIPE_ALERT_WEBHOOK_URL` in
  `.env` (a Slack or Discord incoming webhook). Ingest failures aren't pushed:
  they're usually one board, shown under *Board health*.
- Runs end after 3 h (daily) or 1 h (discovery) whatever happened, so a hung
  run can't block the next day.
- After the laptop sleeps, Docker Desktop can resume the containers with their
  bind mounts empty. A guard in each Airflow container notices within a
  minute and restarts the container. If 3 restarts don't bring the files back,
  it stops trying (`ps` shows *unhealthy*, the logs and the webhook say
  so). Then recreate the containers:

  ```bash
  docker compose -f airflow/docker-compose.yaml up -d --force-recreate
  ```

  To see what the guard did: `docker compose -f airflow/docker-compose.yaml logs | grep mount-guard`.

Run the report by hand: `PYTHONPATH=src .venv/bin/python -m jobpipe.report`.

The list has **one row per role** (ADR-043): when a board posts the same title
in several cities that all pass your filters, the best-scoring posting stands
for the role and the others appear as "also in …". Pay is a display column,
marked "from text" when it was read from the description (ADR-042).

## S3 data lake (Stage 5b: S3 + Terraform)

```
data/raw/...  ──upload_raw──>  s3://jobpipe-data-<account>-<region>/raw/...   (same partitions)
```

Terraform (in `infra/terraform/`, setup steps in its
[README](infra/terraform/README.md)) creates a private, encrypted, versioned
bucket and a `jobpipe-pipeline` IAM user that may only list, read and write
`raw/` (ADR-030 to ADR-033). `jobpipe.upload` copies new or changed files
only (compared by MD5) and never deletes. Until `JOBPIPE_S3_BUCKET` is set in
`.env`, the Airflow task shows as *skipped*.

```bash
PYTHONPATH=src .venv/bin/python -m jobpipe.upload --dry-run   # what would be uploaded
PYTHONPATH=src .venv/bin/python -m jobpipe.upload
```

dbt still reads the local files (fast, offline). To build from the S3 copy
instead (ADR-031):

```bash
set -a; . ./.env; set +a
JOBPIPE_RAW_ROOT="s3://$JOBPIPE_S3_BUCKET/raw" JOBPIPE_DUCKDB_PATH=/tmp/s3.duckdb \
  .venv/bin/dbt build --project-dir dbt --profiles-dir dbt
```

## Athena (Stage 5c: Glue + Athena)

```
warehouse.duckdb ──export_curated──> data/curated/<table>/dt=<as_of>/data.parquet
                 ──upload_curated──> s3://<bucket>/curated/...  <── Glue tables ── Athena SQL
```

DuckDB still does every transformation; Athena queries a daily Parquet
snapshot of the finished tables (ADR-034): `postings_history`,
`posting_features`, `posting_scores`, `top_matches`, each partitioned by
`dt`. Terraform defines the Glue tables from
`infra/terraform/main/curated_schemas.json` (ADR-035); partition projection
means new days need no registration (ADR-036). The `jobpipe` workgroup caps
each query at 1 GB scanned (ADR-037).

```bash
PYTHONPATH=src .venv/bin/python -m jobpipe.export        # write today's Parquet
PYTHONPATH=src .venv/bin/python -m jobpipe.upload --root data/curated --prefix curated
```

Query in the Athena console (workgroup `jobpipe`, database `jobpipe`); see
[docs/athena_examples.sql](docs/athena_examples.sql). If a dbt model's
columns change, `tests/test_export.py` fails until you run
`python -m jobpipe.export --write-schemas` and `terraform apply`.

## Roadmap
1. ~~Ingestion~~, ~~title-based discovery~~
2. ~~DuckDB + dbt: staging models that unify the 3 schemas, SCD2 history~~
3. ~~Feature extraction: skills, years of experience, seniority~~ (dictionary audited with an LLM: ADR-019, ADR-020)
4. ~~Scoring against profile~~
5. ~~5a: Airflow + Docker~~ · ~~5b: S3 + Terraform~~ · ~~5c: Glue + Athena~~

Raw files are gzipped: inspect one with
`zcat data/raw/source=lever/dt=2026-11-11/company=zoox/response.json.gz | head -c 500`.
