"""Rebuild the warehouse from the raw layer, a few days at a time (ADR-041).

    python -m jobpipe.rebuild                     # all raw days, 7 per batch
    python -m jobpipe.rebuild --batch-days 3      # less memory per step
    python -m jobpipe.rebuild --threads 1         # even less (slower)
    python -m jobpipe.rebuild --dry-run           # print the dbt commands only

Why: the two incremental models (int_posting_observations and
int_posting_attributes) are the only ones that parse raw JSON. A normal
`dbt build` parses just the newest days. A full refresh would parse ALL of
history in one query, which is what ran out of memory before ADR-041 (at about
30 days of 22 boards with DuckDB's 3 GB limit). This replays history in
batches instead:

    batch 1   dbt run --full-refresh -s <incremental models>  --vars load_from/load_until
    batch 2+  dbt run                 -s <incremental models>  --vars load_from/load_until
    finally   dbt build                (everything else is rebuilt from the tables)

Use it after changing how staging parses or hashes postings, or to recover a
damaged warehouse. Each batch is idempotent (delete+insert per board-day), so
an interrupted rebuild can simply be run again.

Reads the dt= folders of a LOCAL raw root (JOBPIPE_RAW_ROOT or data/raw).
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import shutil
import subprocess
import sys
from datetime import date
from pathlib import Path

log = logging.getLogger("jobpipe.rebuild")

INCREMENTAL_MODELS = ["int_posting_observations", "int_posting_attributes"]


def raw_days(raw_root: Path) -> list[date]:
    """Every fetch date that has at least one raw response, sorted."""
    days = {p.name.removeprefix("dt=") for p in raw_root.glob("source=*/dt=*") if p.is_dir()}
    return sorted(date.fromisoformat(d) for d in days)


def batches(days: list[date], size: int) -> list[tuple[date, date]]:
    """Consecutive (first, last) windows of `size` fetch days each. Counting
    fetch days, not calendar days, keeps batches even across gaps."""
    return [(days[i], days[min(i + size, len(days)) - 1]) for i in range(0, len(days), size)]


def dbt_bin() -> str:
    local = Path(sys.executable).with_name("dbt")
    return str(local) if local.exists() else (shutil.which("dbt") or "dbt")


def commands(windows: list[tuple[date, date]], extra_vars: dict | None = None) -> list[list[str]]:
    base = [dbt_bin(), "--project-dir", "dbt", "--profiles-dir", "dbt"]
    base_cmd = lambda sub: [base[0], sub, *base[1:]]  # noqa: E731
    cmds = []
    for i, (first, last) in enumerate(windows):
        v = {**(extra_vars or {}), "load_from": first.isoformat(), "load_until": last.isoformat()}
        # "+" also builds the parents: the staging views (cheap) the models read from
        cmd = base_cmd("run") + ["-s", f"+{INCREMENTAL_MODELS[-1]}", "--vars", json.dumps(v)]
        if i == 0:
            cmd.append("--full-refresh")
        cmds.append(cmd)
    final = base_cmd("build")
    if extra_vars:
        final += ["--vars", json.dumps(extra_vars)]
    cmds.append(final)
    return cmds


def run(raw_root: Path, batch_days: int, dry_run: bool = False, extra_vars: dict | None = None,
        env: dict | None = None, threads: int = 2) -> int:
    days = raw_days(raw_root)
    if not days:
        raise SystemExit(f"no raw days under {raw_root}: run ingest first")
    windows = batches(days, batch_days)
    log.info("%d raw days (%s to %s) in %d batches of up to %d",
             len(days), days[0], days[-1], len(windows), batch_days)
    cmds = commands(windows, extra_vars)
    for i, cmd in enumerate(cmds, 1):
        log.info("[%d/%d] %s", i, len(cmds), " ".join(cmd))
        if dry_run:
            continue
        step_env = {**os.environ, **(env or {})}
        if i < len(cmds):
            # Batches parse raw JSON: fewer DuckDB threads, fewer JSON read
            # buffers. 4 threads ran out of memory now and then at 7 days;
            # 2 never did (180 days, 27 batches). The final build uses the
            # normal setting.
            step_env["JOBPIPE_DUCKDB_THREADS"] = str(threads)
        result = subprocess.run(cmd, env=step_env)
        if result.returncode != 0:
            log.error("step %d failed (exit %d); fix it and run the rebuild again", i, result.returncode)
            return result.returncode
    return 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--raw-root", type=Path, default=Path(os.environ.get("JOBPIPE_RAW_ROOT", "data/raw")))
    p.add_argument("--batch-days", type=int, default=7,
                   help="fetch days per batch (at 22 boards and 3 GB, 14 was at the edge; 7 leaves headroom)")
    p.add_argument("--threads", type=int, default=2, help="DuckDB threads while parsing batches")
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args(argv)
    if str(args.raw_root).startswith("s3:"):
        raise SystemExit("rebuild lists dt= folders locally; point --raw-root at a local copy")
    if args.batch_days < 1:
        raise SystemExit("--batch-days must be at least 1")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    return run(args.raw_root, args.batch_days, args.dry_run, threads=args.threads)


if __name__ == "__main__":
    sys.exit(main())
