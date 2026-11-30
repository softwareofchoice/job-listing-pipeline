"""Company size from Diffbot's Knowledge Graph (ADR-044).

    python -m jobpipe.enrich --dry-run       # which companies are due, no calls
    python -m jobpipe.enrich                 # look them up (needs DIFFBOT_TOKEN)
    python -m jobpipe.enrich --max-calls 5

The job boards don't say how big a company is, so this weekly step asks
Diffbot's Enhance API, one call per company:

    GET https://kg.diffbot.com/kg/v3/enhance?type=Organization&url=<domain>&token=...

keyed on `company_domain` from config/companies.csv, falling back to
`name=<company_name>` when the domain is blank. dbt decides whether a match
is trustworthy and turns it into employee counts (int_company_size); this step
only fetches and stores.

Which companies are due: active ones never looked up, looked up more than
--refresh-days (90) ago, or whose lookup key changed since (you filled in a
domain). Headcount changes slowly; 25 credits a lookup on a 10,000-credit
free month means about 400 lookups, so this stays far inside it.

Raw layer, like ingest (ADR-002), but under its OWN root so dbt's job-board
models never mistake these files for board fetches:

    data/enrichment/source=diffbot/dt=<YYYY-MM-DD>/company=<slug>/response.json.gz
    data/enrichment/source=diffbot/dt=<YYYY-MM-DD>/company=<slug>/_metadata.json
    data/enrichment/_runs/dt=<YYYY-MM-DD>/run_<id>.json

Safety:
  * The token goes in the URL (Diffbot's API), so it's scrubbed from every
    URL and error message this step logs or stores.
  * --max-calls (20) caps calls per run. 401/402/403/429 stop the run at once
    (bad token, out of credits, rate limited).
  * One call per --pause seconds (13): the free plan allows 5 a minute.

Exit codes: 0 ok, 1 some lookups failed, 99 DIFFBOT_TOKEN not set (Airflow's
BashOperator shows 99 as "skipped", like upload without a bucket).
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import logging
import os
import sys
import time
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path

import requests
from dotenv import load_dotenv

from .http import make_session
from .storage import LocalRawStore

log = logging.getLogger("jobpipe.enrich")

ENDPOINT = "https://kg.diffbot.com/kg/v3/enhance"
SOURCE = "diffbot"
TOKEN_VAR = "DIFFBOT_TOKEN"
EXIT_NOT_CONFIGURED = 99
STOP_STATUSES = {401, 402, 403, 429}


@dataclass(frozen=True)
class Company:
    slug: str
    name: str
    domain: str

    @property
    def lookup(self) -> tuple[str, str]:
        """(Enhance parameter, value). The domain is the reliable key; a name
        can match a different company, which dbt guards against (ADR-044)."""
        return ("url", self.domain) if self.domain else ("name", self.name)


class FatalLookupError(Exception):
    """Stop the whole run: bad token, no credits, rate limited."""


def normalize_domain(value: str) -> str:
    """'https://www.Discord.com/' -> 'discord.com'."""
    d = value.strip().lower()
    for prefix in ("https://", "http://"):
        d = d.removeprefix(prefix)
    return d.removeprefix("www.").split("/")[0]


def load_companies(path: Path) -> list[Company]:
    with open(path, newline="") as f:
        return [Company(r["company_slug"].strip(), r["company_name"].strip(),
                        normalize_domain(r.get("company_domain") or ""))
                for r in csv.DictReader(f) if r["active"].strip().lower() == "true"]


def last_lookups(root: Path) -> dict[str, dict]:
    """Latest SUCCESSFUL lookup per company slug, from the stored metadata."""
    latest: dict[str, dict] = {}
    for meta_path in root.glob(f"source={SOURCE}/dt=*/company=*/_metadata.json"):
        meta = json.loads(meta_path.read_text())
        slug = meta["company_slug"]
        if meta.get("http_status") == 200 and meta["dt"] >= latest.get(slug, {}).get("dt", ""):
            latest[slug] = meta
    return latest


def due(companies: list[Company], latest: dict[str, dict], today: date,
        refresh_days: int) -> list[tuple[Company, str]]:
    """(company, why) for every company that needs a lookup, oldest need first:
    never looked up, then changed key, then stale."""
    out = []
    for c in companies:
        prev = latest.get(c.slug)
        key, value = c.lookup
        if prev is None:
            out.append((c, "never looked up", "0"))
        elif (prev.get("lookup_param"), prev.get("lookup_value")) != (key, value):
            out.append((c, f"lookup changed to {key}={value}", "1"))
        elif (today - date.fromisoformat(prev["dt"])).days > refresh_days:
            out.append((c, f"last looked up {prev['dt']}", "2" + prev["dt"]))
    out.sort(key=lambda t: (t[2], t[0].slug))
    return [(c, why) for c, why, _ in out]


def scrub(text: str, token: str) -> str:
    return text.replace(token, "***") if token else text


def lookup(session: requests.Session, token: str, company: Company, timeout: float = 30) -> requests.Response:
    key, value = company.lookup
    resp = session.get(ENDPOINT, params={"type": "Organization", key: value, "token": token}, timeout=timeout)
    if resp.status_code in STOP_STATUSES:
        raise FatalLookupError(f"Diffbot returned {resp.status_code}: check {TOKEN_VAR}, credits and rate limit")
    resp.raise_for_status()
    return resp


def run(companies_csv: Path, root: Path, token: str | None, max_calls: int, refresh_days: int,
        pause_seconds: float, dry_run: bool, today: date | None = None,
        session: requests.Session | None = None) -> dict:
    today = today or datetime.now(timezone.utc).date()
    dt = today.isoformat()
    todo = due(load_companies(companies_csv), last_lookups(root), today, refresh_days)
    capped = todo[max_calls:]
    todo = todo[:max_calls]
    log.info("%d companies due (%d over the --max-calls cap, left for next run)", len(todo), len(capped))
    for c, why in todo:
        log.info("  due: %-28s %s=%-22s (%s)", c.slug, *c.lookup, why)
    if dry_run:
        return {"dry_run": True, "due": [c.slug for c, _ in todo], "capped": [c.slug for c, _ in capped]}

    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "_" + uuid.uuid4().hex[:6]
    store = LocalRawStore(root)
    session = session or make_session()
    results, stopped = [], None
    for i, (c, why) in enumerate(todo):
        if i:
            time.sleep(pause_seconds)
        key, value = c.lookup
        result = {"company": c.slug, "lookup_param": key, "lookup_value": value, "why": why}
        try:
            resp = lookup(session, token, c)
            payload = resp.json()
        except FatalLookupError as e:
            result.update(status="failed", error=scrub(str(e), token))
            results.append(result)
            stopped = result["error"]
            log.error("STOP  %s: %s", c.slug, stopped)
            break
        except (requests.RequestException, ValueError) as e:
            # requests puts the full URL, token included, into its messages
            result.update(status="failed", error=scrub(f"{type(e).__name__}: {e}", token))
            results.append(result)
            log.error("FAIL  %s: %s", c.slug, result["error"])
            continue

        data = (payload.get("data") or []) if isinstance(payload, dict) else []
        # an entry's entity "can be null if no entity was found" (Diffbot docs)
        hits = [h for h in data if isinstance(h, dict) and h.get("entity")]
        first = hits[0] if hits and isinstance(hits[0], dict) else {}
        entity = first.get("entity") or {}
        meta = {
            "run_id": run_id, "source": SOURCE, "company_slug": c.slug, "company_name": c.name,
            "dt": dt, "lookup_param": key, "lookup_value": value,
            "url": f"{ENDPOINT}?type=Organization&{key}={value}",   # no token
            "fetched_at": datetime.now(timezone.utc).isoformat(), "http_status": resp.status_code,
            "n_hits": len(hits), "bytes": len(resp.content),
            "sha256": hashlib.sha256(resp.content).hexdigest(),
        }
        store.write(SOURCE, dt, c.slug, resp.content, meta)
        result.update(status="ok", n_hits=len(hits), matched_name=entity.get("name"),
                      nb_employees=entity.get("nbEmployees"))
        results.append(result)
        log.info("OK    %-28s %d hit(s): %s, nbEmployees=%s", c.slug, len(hits),
                 entity.get("name"), entity.get("nbEmployees"))

    failed = [r for r in results if r["status"] != "ok"]
    manifest = {"run_id": run_id, "dt": dt, "finished_at": datetime.now(timezone.utc).isoformat(),
                "n_calls": len(results), "n_ok": len(results) - len(failed), "n_failed": len(failed),
                "stopped": stopped, "capped": [c.slug for c, _ in capped], "results": results}
    path = store.write_run_manifest(dt, run_id, manifest)
    log.info("done: %d ok, %d failed%s. manifest: %s", manifest["n_ok"], manifest["n_failed"],
             f", stopped: {stopped}" if stopped else "", path)
    return manifest


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--companies", type=Path, default=Path("config/companies.csv"))
    p.add_argument("--root", type=Path, default=Path("data/enrichment"))
    p.add_argument("--max-calls", type=int, default=20, help="Diffbot calls per run (25 credits each)")
    p.add_argument("--refresh-days", type=int, default=90)
    p.add_argument("--pause", type=float, default=13.0, help="seconds between calls (free plan: 5 a minute)")
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    load_dotenv(override=False)
    token = os.environ.get(TOKEN_VAR, "").strip()
    if not token and not args.dry_run:
        log.warning("%s is not set: skipping company enrichment. Put it in .env (see .env.example).", TOKEN_VAR)
        return EXIT_NOT_CONFIGURED
    manifest = run(args.companies, args.root, token, args.max_calls, args.refresh_days,
                   args.pause, args.dry_run)
    return 1 if manifest.get("n_failed") else 0


if __name__ == "__main__":
    sys.exit(main())
