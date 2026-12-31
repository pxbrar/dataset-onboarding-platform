"""The scripts around the platform, the generated documentation and the job definitions."""
import datetime as dt
import pathlib
import urllib.error

import pytest
import yaml

import check_contracts
import download
import draft_contract
from onboard import config, contract, docs, report, sample

ROOT = pathlib.Path(__file__).resolve().parents[1]


def test_the_data_dictionaries_in_the_repository_match_the_contracts(contracts):
    for name, loaded in contracts.items():
        page = ROOT / "docs" / "products" / f"{name}.md"
        assert page.exists(), f"run python scripts/build_docs.py: {page.name} is missing"
        assert page.read_text() == docs.render(loaded), f"run python scripts/build_docs.py: {page.name} is out of date"
    assert sorted(p.stem for p in (ROOT / "docs" / "products").glob("*.md")) == sorted(contracts)


def test_ci_review_passes_the_repository_and_refuses_an_unversioned_breaking_change(tmp_path, contracts):
    assert check_contracts.review_all(None) == {}
    current = (ROOT / "contracts" / "treasury_yield_curve.yml").read_text()
    older = yaml.safe_load(current)
    older["columns"].append({"name": "yield_50y", "from": "50 Yr", "type": "double", "description": "50-year par yield."})
    # Compared with a base that had one more column, today's contract removes it without a new version number.
    problems = check_contracts.review_all("base", read_base=lambda base, path: yaml.safe_dump(older) if path.endswith("treasury_yield_curve.yml") else None)
    assert list(problems) == ["treasury_yield_curve.yml"]
    assert "column_removed (yield_50y)" in problems["treasury_yield_curve.yml"][0]
    older["version"] = 1
    assert check_contracts.review_all("base", read_base=lambda base, path: yaml.safe_dump(older) if path.endswith("treasury_yield_curve.yml") else None) == {}


def test_a_drafted_contract_guesses_types_and_keys_but_cannot_pass_review_until_a_person_finishes_it(tmp_path):
    data = sample.write_landing(str(tmp_path))
    drafted = draft_contract.draft(tmp_path / "treasury_yield_curve" / "yield_curve_2026-12.csv", "yields_draft")
    by_name = {c["from"]: c for c in drafted["columns"]}
    assert (by_name["Date"]["type"], by_name["Date"]["format"], by_name["Date"]["required"]) == ("date", "MM/dd/yyyy", True)
    import csv
    sent = [float(row["10 Yr"]) for row in csv.DictReader(data["treasury_yield_curve"]["yield_curve_2026-12.csv"].splitlines())]
    assert by_name["10 Yr"]["type"] == "double" and by_name["10 Yr"]["min"] <= min(sent) and by_name["10 Yr"]["max"] >= max(sent)
    assert (drafted["keys"], drafted["write"]) == (["date"], "upsert")
    problems = contract.validate({**drafted, "rules": [], "quality": contract.DEFAULT_QUALITY})
    assert "owner is missing" in problems and "date: description is missing" in problems

    events = draft_contract.draft(tmp_path / "edgar_filing_events" / "events_0001.json", "events_draft")
    assert {c["from"]: c["type"] for c in events["columns"]}["cik"] == "long"
    assert events["source"]["format"] == "json" and events["keys"] == ["accession_number"]


def test_download_asks_for_one_file_per_business_day_and_skips_days_with_no_index(tmp_path):
    calls = []

    def fake_fetch(url, headers):
        calls.append((url, headers))
        if "master.20261225" in url:
            raise urllib.error.HTTPError(url, 403, "Forbidden", None, None)
        return b"content"

    done = download.download(dt.date(2026, 12, 24), dt.date(2026, 12, 28), "Test Person test@example.com", tmp_path, today=dt.date(2026, 12, 31), fetch=fake_fetch, pause=0)
    assert done == {
        "sec_company_tickers/company_tickers_2026-12-31.json": 7,
        "edgar_daily_index/master.20261224.idx": 7,
        "edgar_daily_index/master.20261225.idx": "skipped: HTTP 403",
        "edgar_daily_index/master.20261228.idx": 7,
        "treasury_yield_curve/yield_curve_2026.csv": 7,
    }
    assert calls[1][0] == "https://www.sec.gov/Archives/edgar/daily-index/2026/QTR4/master.20261224.idx"
    assert "daily-treasury-rates.csv/2026/all?type=daily_treasury_yield_curve" in calls[-1][0]
    assert all(h["User-Agent"] == "Test Person test@example.com" for _, h in calls)
    assert (tmp_path / "edgar_daily_index" / "master.20261228.idx").read_bytes() == b"content"
    assert not (tmp_path / "edgar_daily_index" / "master.20261225.idx").exists()


def test_download_refuses_to_start_without_saying_who_is_asking(monkeypatch):
    monkeypatch.delenv("SEC_USER_AGENT", raising=False)
    with pytest.raises(SystemExit, match="SEC_USER_AGENT"):
        download.main(["--start", "2026-12-01", "--end", "2026-12-02"])


def test_jobs_point_at_notebooks_that_exist_and_run_in_order():
    daily = yaml.safe_load((ROOT / "resources" / "onboarding_daily_job.yml").read_text())["resources"]["jobs"]["onboarding_daily"]
    assert [t["task_key"] for t in daily["tasks"]] == ["batch", "stream", "catalog"]
    assert [t.get("depends_on", [{}])[0].get("task_key") for t in daily["tasks"]] == [None, "batch", "stream"]
    for task, call in zip(daily["tasks"], ['mode="batch"', 'mode="stream"', "steps.gate("]):
        notebook = (ROOT / "resources" / task["notebook_task"]["notebook_path"]).resolve()
        assert notebook.exists() and call in notebook.read_text()
    setup = yaml.safe_load((ROOT / "resources" / "onboarding_setup_job.yml").read_text())["resources"]["jobs"]["onboarding_setup"]
    assert (ROOT / "resources" / setup["tasks"][0]["notebook_task"]["notebook_path"]).resolve().name == "00_setup.py"
    for job in (daily, setup):
        assert {p["name"] for p in job["parameters"]} == {"catalog", "data"}
    bundle = yaml.safe_load((ROOT / "databricks.yml").read_text())
    assert bundle["include"] == ["resources/*.yml"] and set(bundle["variables"]) == {"catalog", "data"}


def test_sample_and_real_files_cannot_share_a_catalog():
    assert config.databricks_env("onboarding_sample", "sample").landing_root == "/Volumes/onboarding_sample/landing/raw"
    assert config.databricks_env("onboarding", "real").use_autoloader is True
    for catalog, data in [("onboarding", "sample"), ("onboarding_sample", "real")]:
        with pytest.raises(ValueError, match="do not go together"):
            config.databricks_env(catalog, data)


def test_plain_text_report_of_the_sample(spark, sample_run):
    text = report.summary(spark, sample_run["env"])
    for expected in [
        "edgar_daily_index (contract v1, batch, append): published",
        "  bronze 302, quarantined 2, published 300; rules 8 checked, 6 with failures; newest 2026-12-30, fresh",
        "sec_company_tickers (contract v1, batch, history): published",
        "treasury_yield_curve (contract v2, batch, upsert): published",
        "  bronze 45, quarantined 1, published 43;",
        "edgar_filing_events (contract v1, stream, upsert): published",
        "    quarantined 1: yield_5y_at_most_30",
        "    1 rows replaced by a later version of the same key",
        "  treasury_yield_curve: missing_field '1.5 Month' in 1 file(s)",
        "files loaded: edgar_daily_index 2 in 1 run(s); sec_company_tickers 3 in 1 run(s); treasury_yield_curve 3 in 1 run(s)",
        "sec_company_tickers history: 43 versions of 41 tickers, 41 current",
    ]:
        assert expected in text, (expected, text)
