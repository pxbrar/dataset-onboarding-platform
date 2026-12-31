"""The whole platform on the invented sample: every planted case ends up where it should."""
import copy
import csv
import datetime as dt
import json
import pathlib

import pytest
from pyspark.sql import functions as F

from conftest import AS_OF
from onboard import config, conform, sample, steps

D = dt.date


def product(spark, run, name):
    return spark.table(run["env"].table(f"products.{name}"))


def test_every_dataset_is_published_with_the_expected_counts(sample_run):
    got = {name: (e["status"], e["rows_in_bronze"], e["rows_quarantined"], e["rows_published"]) for name, e in sample_run["entries"].items()}
    assert got == {
        "sec_company_tickers": ("published", 121, 1, 43),
        "edgar_daily_index": ("published", 302, 2, 300),
        "treasury_yield_curve": ("published", 45, 1, 43),
        "edgar_filing_events": ("published", 204, 1, 201),
    }


def test_quarantine_says_which_rule_each_row_broke(spark, sample_run):
    env = sample_run["env"]
    reasons = {
        name: sorted(r[0] for r in spark.table(env.table(f"ops.quarantine_{name}")).select("failed_rules").collect())
        for name in sample_run["entries"]
    }
    assert reasons["sec_company_tickers"] == ["cik_is_long"]
    assert reasons["treasury_yield_curve"] == ["yield_5y_at_most_30"]
    assert reasons["edgar_filing_events"] == ["accession_number_present"]
    assert reasons["edgar_daily_index"] == [
        "cik_present,company_name_present,form_type_present,date_filed_present,file_name_present",  # the line with a field missing
        "date_filed_is_date",
    ]


def test_history_keeps_every_version_a_record_has_had(spark, sample_run):
    # Dates are read as text inside Spark: collected timestamps come back in the machine's own time zone.
    rows = product(spark, sample_run, "sec_company_tickers").where("ticker IN ('ZZAB', 'ZZAC', 'ZZNEW', 'ZZBAD')").select(
        "ticker", "company_name", F.col("valid_from").cast("date").cast("string").alias("valid_from"),
        F.coalesce(F.col("valid_to").cast("date").cast("string"), F.lit("None")).alias("valid_to"), "is_current")
    got = sorted((r["ticker"], r["company_name"], r["valid_from"], r["valid_to"], r["is_current"]) for r in rows.collect())
    assert got == [
        ("ZZAB", "Sample Company 02 Holdings Inc.", "2026-12-29", "None", True),   # renamed
        ("ZZAB", "Sample Company 02 Inc.", "2026-12-28", "2026-12-29", False),
        ("ZZAC", "Sample Company 03 Inc.", "2026-12-28", "2026-12-29", False),      # gone for a day
        ("ZZAC", "Sample Company 03 Inc.", "2026-12-30", "None", True),             # and back
        ("ZZNEW", "Sample Newly Listed Corp.", "2026-12-30", "None", True),
    ]
    everything = product(spark, sample_run, "sec_company_tickers")
    assert everything.where("is_current").count() == 41
    assert everything.where("is_current").groupBy("ticker").count().where("count > 1").count() == 0


def test_text_files_lose_their_preamble_and_keep_every_filing(spark, sample_run):
    index = product(spark, sample_run, "edgar_daily_index")
    assert {str(r[0]) for r in index.select("date_filed").distinct().collect()} == {"2026-12-29", "2026-12-30"}
    assert index.where("company_name LIKE 'Description%' OR company_name = 'Company Name'").count() == 0
    assert index.where("NOT file_name RLIKE '^edgar/data/[0-9]+/.+[.]txt$'").count() == 0


def test_a_column_that_arrives_later_is_empty_before_it_existed(spark, sample_run):
    curve = product(spark, sample_run, "treasury_yield_curve")
    november, december = curve.where("month(curve_date) = 11"), curve.where("month(curve_date) = 12")
    assert november.where("yield_6w IS NOT NULL").count() == 0 and november.count() == 20
    assert december.where("yield_6w IS NULL").count() == 0 and december.count() == 23
    # The new column sits in the middle of the file. Every other column must still line up.
    written = next(csv.DictReader(sample_run["data"]["treasury_yield_curve"]["yield_curve_2026-12.csv"].splitlines()))
    first = curve.where(F.col("curve_date") == F.lit(dt.datetime.strptime(written["Date"], "%m/%d/%Y").date())).first()
    assert (first["yield_1m"], first["yield_6w"], first["yield_2m"], first["yield_30y"]) == tuple(
        float(written[c]) for c in ("1 Mo", "1.5 Month", "2 Mo", "30 Yr"))
    drift = spark.table(sample_run["env"].table("ops.schema_drift")).where("dataset = 'treasury_yield_curve'").collect()
    assert [(r["kind"], r["field"], r["files"]) for r in drift] == [("missing_field", "1.5 Month", 1)]


def test_a_later_file_restates_a_day_and_null_markers_become_null(spark, sample_run):
    curve = product(spark, sample_run, "treasury_yield_curve")
    restated = curve.where("curve_date = DATE'2026-12-08'").first()
    sent = next(csv.DictReader(sample_run["data"]["treasury_yield_curve"]["yield_curve_2026-12_restated.csv"].splitlines()))
    assert restated["yield_10y"] == float(sent["10 Yr"]) and restated["_restated"] is True
    assert restated["_source_file"].endswith("yield_curve_2026-12_restated.csv")
    assert curve.where("_restated").count() == 1
    assert curve.where("curve_date = DATE'2026-11-25'").first()["yield_4m"] is None   # the publisher wrote N/A
    assert curve.where("curve_date = DATE'2026-11-17'").count() == 0                    # the 250% day is in quarantine


def test_stream_keeps_late_events_and_the_newest_version_of_a_repeated_one(spark, sample_run):
    events = product(spark, sample_run, "edgar_filing_events")
    assert events.groupBy("accession_number").count().where("count > 1").count() == 0
    sent = [json.loads(line) for content in sample_run["data"]["edgar_filing_events"].values() for line in content.splitlines()]
    corrected = next(e for e in sent if e["form_type"] == "CORRECTED")
    row = events.where(F.col("accession_number") == corrected["accession_number"]).first()
    assert (row["form_type"], row["_restated"]) == ("CORRECTED", True)
    assert events.where(F.col("accession_number") == sample.LATE_EVENT).count() == 1
    assert events.where("_restated").count() == 2   # the corrected one and the one delivered twice


def test_running_again_loads_nothing_and_changes_nothing(spark, sample_run, contracts):
    env = sample_run["env"]
    before = {name: (spark.table(env.table(f"bronze.{name}")).count(), product(spark, sample_run, name).count()) for name in contracts}
    again = {e["dataset"]: e for e in steps.onboard_all(spark, env, contracts, as_of=AS_OF)}
    assert [again[n]["files_this_run"] for n in ("sec_company_tickers", "edgar_daily_index", "treasury_yield_curve")] == [0, 0, 0]
    after = {name: (spark.table(env.table(f"bronze.{name}")).count(), product(spark, sample_run, name).count()) for name in contracts}
    assert after == before
    assert {e["status"] for e in again.values()} == {"published"}


def test_the_catalog_lists_every_product_and_the_table_carries_the_contract_words(spark, sample_run, contracts):
    env = sample_run["env"]
    catalog = {r["dataset"]: r for r in steps.gate(spark, env)}
    assert sorted(catalog) == sorted(contracts)
    assert catalog["treasury_yield_curve"]["contract_version"] == 2
    assert (catalog["treasury_yield_curve"]["newest_value"], catalog["treasury_yield_curve"]["freshness"]) == ("2026-12-31", "fresh")
    assert (catalog["edgar_daily_index"]["newest_value"], catalog["edgar_filing_events"]["freshness"]) == ("2026-12-30", "not tracked")
    described = {r["col_name"]: r["comment"] for r in spark.sql(f"DESCRIBE TABLE {env.table('products.treasury_yield_curve')}").collect()}
    assert described["yield_10y"] == "10-year par yield."
    detail = spark.sql(f"SHOW TBLPROPERTIES {env.table('products.treasury_yield_curve')}").collect()
    assert {r["key"]: r["value"] for r in detail}["contract.licence"] == "Public domain (U.S. government work)"


def test_a_dataset_goes_stale_when_nothing_new_arrives(spark, sample_run, contracts):
    env = sample_run["env"]
    assert steps.freshness(spark, env.table("products.treasury_yield_curve"), contracts["treasury_yield_curve"], D(2027, 1, 7))[1] == "fresh"
    assert steps.freshness(spark, env.table("products.treasury_yield_curve"), contracts["treasury_yield_curve"], D(2027, 1, 8))[1] == "stale"


# --- one small dataset of its own, for the cases that need a second and third delivery ---

HEADER = ["Date", "1 Mo", "10 Yr"]


@pytest.fixture()
def small(spark, contracts, tmp_path, request):
    name = "t_" + request.node.name.replace("test_", "")[:40]
    contract = copy.deepcopy(contracts["treasury_yield_curve"])
    contract.update(dataset=name, version=1)
    contract["columns"] = [c for c in contract["columns"] if c["name"] in {"curve_date", "yield_1m", "yield_10y"}]
    contract["source"]["landing"] = name
    env = config.Env(landing_root=str(tmp_path / "landing"), checkpoint_root=str(tmp_path / "checkpoints"),
                     schema_prefix=f"x{abs(hash(request.node.name)) % 10**8}_")
    folder = pathlib.Path(env.landing_root) / name
    folder.mkdir(parents=True)

    def deliver(file_name, rows, header=HEADER):
        with open(folder / file_name, "w", newline="") as f:
            csv.writer(f).writerows([header] + rows)

    steps.setup(spark, env)
    return env, contract, deliver


def test_a_new_file_loads_only_itself_and_a_changed_file_is_loaded_again(spark, small):
    env, contract, deliver = small
    deliver("a.csv", [["12/01/2026", "3.6", "4.1"], ["12/02/2026", "3.6", "4.2"]])
    assert steps.onboard(spark, env, contract, as_of=AS_OF)["files_this_run"] == 1
    deliver("b.csv", [["12/03/2026", "3.7", "4.3"]])
    second = steps.onboard(spark, env, contract, as_of=AS_OF)
    assert (second["files_this_run"], second["rows_in_bronze"], second["rows_published"]) == (1, 3, 3)
    deliver("a.csv", [["12/01/2026", "3.6", "4.1"], ["12/02/2026", "3.6", "4.25"], ["12/04/2026", "3.7", "4.3"]])
    third = steps.onboard(spark, env, contract, as_of=AS_OF)
    assert (third["files_this_run"], third["rows_in_bronze"], third["rows_published"]) == (1, 6, 4)
    table = spark.table(env.table(f"products.{contract['dataset']}"))
    assert table.where("curve_date = DATE'2026-12-02'").first()["yield_10y"] == 4.25


def test_too_many_bad_rows_hold_the_table_and_the_last_good_version_stays(spark, small):
    env, contract, deliver = small
    deliver("a.csv", [["12/01/2026", "3.6", "4.1"], ["12/02/2026", "3.6", "4.2"]])
    assert steps.onboard(spark, env, contract, as_of=AS_OF)["status"] == "published"
    deliver("b.csv", [["12/03/2026", "3.7", "not a number"], ["12/04/2026", "3.7", "99"]])
    held = steps.onboard(spark, env, contract, as_of=AS_OF)
    assert held["status"] == "held" and held["reason"] == "2 of 4 rows quarantined (50.00%, limit 5.00%)"
    assert spark.table(env.table(f"products.{contract['dataset']}")).count() == 2
    steps.save_catalog(spark, env, [held])
    with pytest.raises(steps.OnboardingHeld, match="2 of 4 rows quarantined"):
        steps.gate(spark, env)


def test_a_file_without_a_required_field_is_refused_before_anything_is_loaded(spark, small):
    env, contract, deliver = small
    deliver("a.csv", [["12/01/2026", "3.6"]], header=["Date", "1 Mo"])
    held = steps.onboard(spark, env, contract, as_of=AS_OF)
    assert held["status"] == "held" and "10 Yr is required and missing from 1 file(s)" in held["reason"]
    assert not spark.catalog.tableExists(env.table(f"bronze.{contract['dataset']}"))
    drift = spark.table(env.table("ops.schema_drift")).where(F.col("dataset") == contract["dataset"]).collect()
    assert [(r["kind"], r["field"]) for r in drift] == [("missing_field", "10 Yr")]


def test_a_field_the_contract_does_not_name_is_reported_and_loaded_or_refused(spark, small):
    env, contract, deliver = small
    deliver("a.csv", [["12/01/2026", "3.6", "3.7", "4.1"]], header=["Date", "1 Mo", "1.5 Month", "10 Yr"])
    loaded = steps.onboard(spark, env, contract, as_of=AS_OF)
    assert (loaded["status"], loaded["schema_changes_this_run"], loaded["rows_published"]) == ("published", 1, 1)
    row = spark.table(env.table(f"products.{contract['dataset']}")).first()
    assert (row["yield_1m"], row["yield_10y"]) == (3.6, 4.1)   # read by name, not by position
    strict = copy.deepcopy(contract)
    strict["quality"]["on_new_column"] = "fail"
    deliver("b.csv", [["12/02/2026", "3.6", "3.7", "4.1"]], header=["Date", "1 Mo", "1.5 Month", "10 Yr"])
    assert "on_new_column is fail" in steps.onboard(spark, env, strict, as_of=AS_OF)["reason"]


def test_every_type_parses_or_is_reported(spark):
    contract = {
        "nulls": ["", "N/A"], "rules": [{"name": "b_bigger", "condition": "b > a", "severity": "warn"}],
        "columns": [
            {"name": "a", "from": "A", "type": "long", "required": True},
            {"name": "b", "from": "B", "type": "double", "min": 0},
            {"name": "c", "from": "C", "type": "decimal(10,2)"},
            {"name": "d", "from": "D", "type": "date", "format": "dd-MMM-yyyy"},
            {"name": "e", "from": "E", "type": "timestamp"},
            {"name": "f", "from": "F", "type": "boolean"},
            {"name": "g", "from": "G", "type": "string", "accepted_values": ["x", "y"], "pattern": "^[a-z]$"},
        ],
    }
    records = [
        {"A": "1,234", "B": " 2.5 ", "C": "10.129", "D": "05-Mar-2026", "E": "2026-03-05T14:30:00Z", "F": "true", "G": "x"},
        {"A": "N/A", "B": "-1", "C": "abc", "D": "2026-03-05", "E": "yesterday", "F": "maybe", "G": "zz"},
    ]
    bronze = spark.createDataFrame(
        [(r, "f.csv", dt.datetime(2026, 1, 1), "l", dt.datetime(2026, 1, 1)) for r in records],
        "record MAP<STRING,STRING>, _source_file STRING, _file_modified TIMESTAMP, _load_id STRING, _ingested_at TIMESTAMP",
    )
    silver = conform.conformed(bronze, contract).cache()
    good, quarantined, results = silver.where("failed_rules = ''"), silver.where("failed_rules <> ''"), conform.rule_results(silver, contract)
    row = good.withColumn("e", F.col("e").cast("string")).first()
    assert (row["a"], row["b"], str(row["c"]), row["d"], row["f"], row["g"]) == (1234, 2.5, "10.13", D(2026, 3, 5), True, "x")
    assert row["e"] == "2026-03-05 14:30:00"
    assert quarantined.first()["failed_rules"].split(",") == [
        "a_present", "b_at_least_0", "c_is_decimal", "d_is_date", "e_is_timestamp", "f_is_boolean",
        "g_is_an_accepted_value", "g_matches_pattern",
    ]
    assert {r["rule"]: r["rows_failed"] for r in results}["b_bigger"] == 2   # warn only: counted, not quarantined
