"""jobpipe.enrich: Diffbot company lookups (ADR-044). No network: a fake
session returns canned responses."""
import json
from datetime import date

import pytest
import requests

from jobpipe import enrich
from jobpipe.storage import LocalRawStore

TOKEN = "secret-token-123"


class FakeResponse:
    def __init__(self, status, payload):
        self.status_code = status
        self.content = json.dumps(payload).encode()
        self._payload = payload

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            # like requests: the message contains the full URL, token included
            raise requests.HTTPError(f"{self.status_code} Error for url: {enrich.ENDPOINT}?token={TOKEN}")


class FakeSession:
    def __init__(self, responses):
        self.responses = responses   # {lookup value: FakeResponse}
        self.calls = []

    def get(self, url, params, timeout):
        self.calls.append(params)
        value = params.get("url") or params.get("name")
        return self.responses.get(value, FakeResponse(200, {"data": []}))


def org(name, homepage, employees, score=0.9):
    return {"data": [{"score": score, "entity": {"name": name, "homepageUri": homepage, "nbEmployees": employees}}]}


@pytest.fixture
def csv_path(tmp_path):
    p = tmp_path / "companies.csv"
    p.write_text("company_slug,company_name,company_domain,source,active\n"
                 "discord,Discord,https://www.Discord.com/,greenhouse,true\n"
                 "arcadia,Arcadia,,lever,true\n"
                 "old,Old Co,old.com,lever,false\n")
    return p


def go(csv_path, root, session, **kw):
    args = dict(token=TOKEN, max_calls=20, refresh_days=90, pause_seconds=0, dry_run=False,
                today=date(2026, 12, 1), session=session)
    args.update(kw)
    return enrich.run(csv_path, root, **args)


def test_looks_up_by_domain_or_falls_back_to_name(csv_path, tmp_path):
    s = FakeSession({"discord.com": FakeResponse(200, org("Discord", "discord.com", 800))})
    m = go(csv_path, tmp_path / "enr", s)
    # both never looked up -> by slug; arcadia has no domain, so by name
    assert [c.get("url") or c.get("name") for c in s.calls] == ["Arcadia", "discord.com"]
    assert all(c["type"] == "Organization" and c["token"] == TOKEN for c in s.calls)
    assert m["n_ok"] == 2
    meta = json.loads((tmp_path / "enr/source=diffbot/dt=2026-12-01/company=discord/_metadata.json").read_text())
    assert meta["lookup_param"] == "url" and meta["lookup_value"] == "discord.com" and meta["n_hits"] == 1
    store = LocalRawStore(tmp_path / "enr")
    assert json.loads(store.read("diffbot", "2026-12-01", "discord"))["data"][0]["entity"]["nbEmployees"] == 800


def test_token_never_stored_or_logged(csv_path, tmp_path, caplog):
    s = FakeSession({"discord.com": FakeResponse(500, {}), "Arcadia": FakeResponse(200, {"data": []})})
    m = go(csv_path, tmp_path / "enr", s)
    stored = "".join(p.read_text(errors="ignore") for p in (tmp_path / "enr").rglob("*.json"))
    assert TOKEN not in stored and TOKEN not in caplog.text and TOKEN not in json.dumps(m)
    assert "***" in json.dumps(m)  # the scrubbed error is still there


def test_only_due_companies_are_looked_up(csv_path, tmp_path):
    root = tmp_path / "enr"
    go(csv_path, root, FakeSession({}), today=date(2026, 9, 1))         # both looked up in September
    s = FakeSession({})
    go(csv_path, root, s, today=date(2026, 10, 1))                      # 30 days later: nothing due
    assert s.calls == []
    go(csv_path, root, s, today=date(2026, 12, 15))                     # 105 days: both due again
    assert len(s.calls) == 2


def test_filling_in_a_domain_makes_the_company_due(csv_path, tmp_path):
    root = tmp_path / "enr"
    go(csv_path, root, FakeSession({}), today=date(2026, 11, 1))
    csv_path.write_text(csv_path.read_text().replace("arcadia,Arcadia,,", "arcadia,Arcadia,arcadia.io,"))
    s = FakeSession({})
    go(csv_path, root, s, today=date(2026, 11, 2))
    assert s.calls == [{"type": "Organization", "url": "arcadia.io", "token": TOKEN}]


def test_failed_lookup_is_retried_next_run(csv_path, tmp_path):
    root = tmp_path / "enr"
    go(csv_path, root, FakeSession({"discord.com": FakeResponse(500, {})}), today=date(2026, 11, 1))
    s = FakeSession({})
    go(csv_path, root, s, today=date(2026, 11, 2))
    assert [c.get("url") for c in s.calls] == ["discord.com"]


@pytest.mark.parametrize("status", [401, 402, 403, 429])
def test_auth_credit_or_rate_errors_stop_the_run(csv_path, tmp_path, status):
    s = FakeSession({"Arcadia": FakeResponse(status, {}), "discord.com": FakeResponse(status, {})})
    m = go(csv_path, tmp_path / "enr", s)
    assert len(s.calls) == 1 and m["stopped"] and m["n_failed"] == 1


def test_max_calls_caps_the_run(csv_path, tmp_path):
    s = FakeSession({})
    m = go(csv_path, tmp_path / "enr", s, max_calls=1)
    assert len(s.calls) == 1 and len(m["capped"]) == 1


def test_dry_run_makes_no_calls_and_needs_no_token(csv_path, tmp_path):
    s = FakeSession({})
    m = go(csv_path, tmp_path / "enr", s, token=None, dry_run=True)
    assert s.calls == [] and sorted(m["due"]) == ["arcadia", "discord"]


def test_missing_token_exits_99(csv_path, tmp_path, monkeypatch):
    monkeypatch.delenv(enrich.TOKEN_VAR, raising=False)
    monkeypatch.chdir(tmp_path)   # no .env here
    assert enrich.main(["--companies", str(csv_path), "--root", str(tmp_path / "enr")]) == 99


def test_null_entity_is_not_a_hit(csv_path, tmp_path):
    s = FakeSession({"discord.com": FakeResponse(200, {"hits": 1, "data": [{"score": 0.2, "entity": None}]})})
    m = go(csv_path, tmp_path / "enr", s)
    assert next(r for r in m["results"] if r["company"] == "discord")["n_hits"] == 0


def test_inactive_companies_are_skipped(csv_path):
    assert [c.slug for c in enrich.load_companies(csv_path)] == ["discord", "arcadia"]
