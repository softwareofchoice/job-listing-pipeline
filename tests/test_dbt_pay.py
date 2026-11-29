"""Pay extraction (dbt/models/features/int_posting_pay.sql, ADR-042), end to end
on a hand-made raw layer: structured fields, the description-text fallback,
and the sanity rules."""
import pytest

from dbt_harness import build_warehouse, requires_dbt

pytestmark = requires_dbt


def lever(pid, salary=None, text="We use Python."):
    job = {"id": pid, "text": f"Data Engineer {pid}", "createdAt": 1767225600000,
           "categories": {"location": "Austin, TX", "allLocations": ["Austin, TX"], "commitment": "Full-time"},
           "workplaceType": "hybrid", "hostedUrl": f"https://example.test/{pid}", "descriptionPlain": text}
    if salary:
        job["salaryRange"] = salary
    return job


def ashby(pid, components, text="Uses dbt."):
    return {"id": pid, "title": f"Analytics Engineer {pid}", "location": "Remote", "secondaryLocations": [],
            "workplaceType": "Remote", "employmentType": "FullTime", "publishedAt": "2025-12-01T00:00:00Z",
            "jobUrl": f"https://example.test/{pid}", "descriptionPlain": text,
            "compensation": {"summaryComponents": components}}


def gh(pid, html):
    return {"id": pid, "title": f"Platform Engineer {pid}", "location": {"name": "Remote (US)"},
            "first_published": "2025-12-20T10:00:00-05:00", "absolute_url": f"https://example.test/{pid}",
            "content": html}


SALARY = {"compensationType": "Salary", "interval": "1 YEAR", "currencyCode": "GBP", "minValue": 60000, "maxValue": 70000}
EQUITY = {"compensationType": "EquityCashValue", "interval": "1 YEAR", "currencyCode": "USD", "minValue": 1, "maxValue": 9}

FETCHES = {
    ("lever", "lv"): {1: [
        lever("yearly", {"min": 150000, "max": 190000, "currency": "usd", "interval": "per-year-salary"}),
        lever("hourly", {"min": 45.5, "max": 60, "currency": "USD", "interval": "per-hour-wage"}),
        # a yearly salary entered as bi-weekly: corrected, with a note
        lever("mislabeled", {"min": 290000, "max": 322000, "currency": "USD", "interval": "bi-week-salary"}),
        # "$45 - $60 an hour" in text has no comma/K: not read as a yearly range
        lever("hourly_text", text="Pay: $45 - $60 an hour."),
    ]},
    ("ashby", "ab"): {1: [
        ashby("salary", [EQUITY, SALARY]),                       # Salary picked, equity ignored
        # a placeholder: ignored, and the text range is used instead
        ashby("placeholder", [{"compensationType": "Salary", "interval": "1 HOUR", "currencyCode": "USD",
                               "minValue": 0, "maxValue": 0.01}],
              text="The base salary range is $100,000 - $120,000."),
    ]},
    ("greenhouse", "gh"): {1: [
        # escaped HTML, two location tiers, K amounts and a currency code
        gh(1, "&lt;p&gt;NYC: $150K - $180K USD&lt;/p&gt;&lt;p&gt;Remote: $135,000.00 to $165,000.00 USD&lt;/p&gt;"),
        gh(2, "&lt;p&gt;No pay listed. Bonus up to $10,000.&lt;/p&gt;"),
    ]},
}


@pytest.fixture(scope="module")
def pay(tmp_path_factory):
    con = build_warehouse(tmp_path_factory.mktemp("pay"), FETCHES)
    rows = con.execute("""
        select split_part(posting_key, ':', 3), pay_min, pay_max, pay_currency, pay_period, pay_source,
               pay_note, pay_max_yearly, pay_label
        from int_posting_scores""").fetchall()
    con.close()
    return {r[0]: r[1:] for r in rows}


def test_structured_fields_are_read(pay):
    assert pay["yearly"] == (150000, 190000, "USD", "year", "structured", None, 190000, "$150K–$190K")
    assert pay["hourly"] == (45.5, 60, "USD", "hour", "structured", None, 60 * 2080, "$45.50–$60.00/hr")
    assert pay["salary"][:5] == (60000, 70000, "GBP", "year", "structured")
    assert pay["salary"][-1] == "£60K–£70K"


def test_wrong_interval_is_corrected_with_a_note(pay):
    assert pay["mislabeled"][3] == "year" and pay["mislabeled"][-1] == "$290K–$322K"
    assert pay["mislabeled"][5] == "period corrected: given as biweek, amount is yearly"


def test_placeholder_is_ignored_and_text_used_instead(pay):
    assert pay["placeholder"][:5] == (100000, 120000, None, "year", "text")


def test_text_ranges_span_all_tiers(pay):
    assert pay["1"][:5] == (135000, 180000, "USD", "year", "text")
    assert pay["1"][5] == "2 ranges in text (span of all)"


def test_no_range_no_pay(pay):
    for key in ("2", "hourly_text"):
        assert pay[key][:5] == (None, None, None, None, None), key
