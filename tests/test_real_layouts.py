"""The first lines of the real files, as downloaded on 31 December 2026.

All three publishers are U.S. government bodies and the data is public domain.
These few lines are kept so the contracts are tested against the layouts the
publishers actually send, not only against the invented sample.
"""
import datetime as dt
import pathlib

from pyspark.sql import functions as F

from onboard import config, steps

EDGAR = """Description:           Daily Index of EDGAR Dissemination Feed
Last Data Received:    Dec 30, 2026
Comments:              webmaster@sec.gov
Anonymous FTP:         ftp://ftp.sec.gov/edgar/
 
CIK|Company Name|Form Type|Date Filed|File Name
--------------------------------------------------------------------------------
1000191|RIVERSOURCE VARIABLE ACCOUNT 10|497VPI|20261230|edgar/data/1000191/0001193125-26-514114.txt
1000191|RIVERSOURCE VARIABLE ACCOUNT 10|497VPI|20261230|edgar/data/1000191/0001193125-26-514122.txt
1000191|RIVERSOURCE VARIABLE ACCOUNT 10|497VPI|20261230|edgar/data/1000191/0001193125-26-514133.txt
1000191|RIVERSOURCE VARIABLE ACCOUNT 10|497VPI|20261230|edgar/data/1000191/0001193125-26-514143.txt
1000191|RIVERSOURCE VARIABLE ACCOUNT 10|497VPI|20261230|edgar/data/1000191/0001193125-26-514152.txt
"""
TREASURY = """Date,"1 Mo","1.5 Month","2 Mo","3 Mo","4 Mo","6 Mo","1 Yr","2 Yr","3 Yr","5 Yr","7 Yr","10 Yr","20 Yr","30 Yr"
12/31/2026,4.37,4.42,4.41,4.46,4.56,4.66,4.82,4.98,5.00,5.04,5.12,5.21,5.62,5.59
12/30/2026,4.33,4.43,4.44,4.46,4.55,4.62,4.74,4.83,4.84,4.87,4.95,5.06,5.50,5.47
"""
TICKERS = ('{"0":{"cik_str":320193,"ticker":"AAPL","title":"Apple Inc."},"1":{"cik_str":1652044,"ticker":"GOOGL","title":"Alphabet Inc."},'
           '"2":{"cik_str":789019,"ticker":"MSFT","title":"MICROSOFT CORP"},"3":{"cik_str":1045810,"ticker":"NVDA","title":"NVIDIA CORP"}}')


def test_the_contracts_read_the_real_layouts_with_nothing_quarantined(spark, contracts, tmp_path):
    env = config.Env(landing_root=str(tmp_path / "landing"), checkpoint_root=str(tmp_path / "checkpoints"), schema_prefix="real_")
    for folder, name, content in [
        ("edgar_daily_index", "master.20261230.idx", EDGAR),
        ("treasury_yield_curve", "yield_curve_2026.csv", TREASURY),
        ("sec_company_tickers", "company_tickers_2026-12-31.json", TICKERS),
        ("edgar_filing_events", None, None),   # no live feed is connected: the folder exists and is empty
    ]:
        (pathlib.Path(env.landing_root) / folder).mkdir(parents=True)
        if name:
            (pathlib.Path(env.landing_root) / folder / name).write_text(content)
    steps.setup(spark, env)
    entries = {e["dataset"]: e for e in steps.onboard_all(spark, env, contracts, as_of=dt.date(2026, 12, 31))}

    assert {n: (e["status"], e["rows_in_bronze"], e["rows_quarantined"], e["rows_published"], e["schema_changes_this_run"]) for n, e in entries.items()} == {
        "edgar_daily_index": ("published", 5, 0, 5, 0),
        "treasury_yield_curve": ("published", 2, 0, 2, 0),
        "sec_company_tickers": ("published", 4, 0, 4, 0),
        "edgar_filing_events": ("empty", 0, None, None, 0),
    }
    assert entries["edgar_filing_events"]["reason"] == "no records have arrived yet"
    assert [e["freshness"] for e in entries.values() if e["status"] == "published"] == ["fresh", "fresh", "fresh"]
    steps.gate(spark, env)   # an empty dataset is not a held one

    filing = spark.table(env.table("products.edgar_daily_index")).orderBy("file_name").first()
    assert (filing["cik"], filing["company_name"], filing["form_type"], str(filing["date_filed"])) == (1000191, "RIVERSOURCE VARIABLE ACCOUNT 10", "497VPI", "2026-12-30")
    curve = spark.table(env.table("products.treasury_yield_curve")).where("curve_date = DATE'2026-12-31'").first()
    assert (curve["yield_1m"], curve["yield_6w"], curve["yield_10y"], curve["yield_30y"]) == (4.37, 4.42, 5.21, 5.59)
    apple = spark.table(env.table("products.sec_company_tickers")).where("ticker = 'AAPL'").select(
        "cik", "company_name", "is_current", F.col("valid_from").cast("date").cast("string").alias("valid_from")).first()
    assert tuple(apple) == (320193, "Apple Inc.", True, "2026-12-31")
