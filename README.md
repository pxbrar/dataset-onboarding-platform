# Dataset onboarding platform

A new dataset is onboarded by adding one reviewed YAML file. From that contract the platform loads the publisher's files, types and checks every record, quarantines what fails, publishes a table, writes its data dictionary, and keeps a catalog of what is published and how fresh it is. There is no dataset-specific code. Built with PySpark for Databricks.

It is a learning project, modelled on the work of a data marketplace team: taking in other organisations' data and making it reliable for the people who use it.

## Status (31 December 2026)

| | |
|---|---|
| Tests | 45 pass on my machine and on GitHub on every push (Spark 4.3). A second GitHub job reviews the contracts without Spark |
| Example datasets | Four contracts, run end to end on invented sample files in the publishers' real layouts |
| Run in Databricks | Yes, on the sample, 31 December 2026: Free Edition, serverless compute. The bundle deployed, `onboarding_setup` and `onboarding_daily` ran green (batch, stream, catalog: 2 minutes 52 seconds), and the report is identical to the local run, all 27 lines after the catalog name |
| Real files | Downloaded with `scripts/download.py` and run in Databricks on 31 December 2026: 22 files from the SEC and the Treasury. All three batch datasets published with no row quarantined and no rule failing. Details under "The real-file run" |
| Streaming | The stream path reads a replayed feed of sample events, not a live one |

## What it does for each contract

```
landing files                  one folder per dataset, files exactly as sent
   |  ledger of files loaded: each file once; a file re-sent with new contents is loaded again
bronze.<dataset>               every record as a map of field name to text, plus its file
   |  typed from the contract; every rule the record breaks is written beside it
silver.<dataset>               every record, typed, with failed_rules and warned_rules. Nothing removed
   |        \__ ops.quarantine_<dataset>   the rows that broke a fail rule, and which
   |  held here if too many rows failed: the last good table stays as it was
products.<dataset>             append, upsert or history, with the contract's descriptions on the table
   |
ops.products                   the catalog: version, owner, status, row counts, newest value, fresh or stale
ops.rule_results, ops.schema_drift, ops.files     what happened on every run
```

## The contract

```yaml
dataset: treasury_yield_curve
version: 2
description: U.S. Treasury daily par yield curve rates, one row per business day, in percent.
publisher: U.S. Department of the Treasury
source:
  landing: treasury_yield_curve
  format: csv
nulls: ["", "N/A"]
columns:
  - {name: curve_date, from: Date, type: date, format: MM/dd/yyyy, required: true, description: Business day the rates are for.}
  - {name: yield_10y, from: 10 Yr, type: double, required: true, min: -5, max: 30, description: 10-year par yield.}
keys: [curve_date]
write: upsert
freshness: {column: curve_date, max_age_days: 7}
```

Each column names the publisher's field it comes from, its type and its checks. `write` is one of:

- `append`: keep every distinct row.
- `upsert`: one row per key. When a later file restates a key, the later file wins and the row is marked.
- `history`: each file is a full snapshot. The table holds every version a key has had, with the dates it was current, including records that disappear and come back.

## Onboarding a dataset

1. `python scripts/draft_contract.py sample.csv --dataset my_dataset` proposes types, ranges and a key from a sample file. It leaves every description empty, and an empty description fails the contract check, so a draft cannot be merged until someone who knows the data has finished it.
2. Save it as `contracts/my_dataset.yml`, run `python scripts/build_docs.py`, open a pull request.
3. On the pull request, CI checks that the contract is valid and compares it with the version on the main branch. A change that would break a consumer (a column removed, a type changed, a column no longer required, a different key or write mode) is refused unless the version number goes up.
4. After merge, the next run of the job picks the contract up. Nothing else is deployed.

## The four examples

| Contract | Layout | Written as | What it exercises |
|---|---|---|---|
| [sec_company_tickers](docs/products/sec_company_tickers.md) | One JSON object whose values are the records | history | Daily snapshots turned into versions: a rename, a record that vanishes for a day, a new listing |
| [edgar_daily_index](docs/products/edgar_daily_index.md) | Pipe-delimited text with lines of description before the data | append | Dropping a preamble, a line with a field missing, an impossible date |
| [treasury_yield_curve](docs/products/treasury_yield_curve.md) | CSV whose columns change over time | upsert | A column that appears in the middle of the file, a restated day, a null marker, an impossible rate |
| [edgar_filing_events](docs/products/edgar_filing_events.md) | JSON events in small files, read as a stream | upsert | An event delivered twice, a correction, an event that arrives two hours late |

All four publishers are U.S. government bodies and their data is public domain. The sample files are invented.

## How it lines up with the job it is modelled on

| The work | Where it is here |
|---|---|
| Data onboarding and automation | One contract per dataset; a drafting script; generated documentation; nothing to deploy per dataset |
| Ingestion pipelines for structured and unstructured data | CSV, JSON, a JSON object of records, and free text with a preamble, all into one bronze shape |
| Automated QA for completeness, accuracy and reliability | Rules generated from the contract, a quarantine that says which rule each row broke, a hold when too many fail, freshness tracking |
| Real-time and batch pipelines | A ledger-driven batch path and a Structured Streaming path (Auto Loader in Databricks), feeding the same checks |
| Code review culture | Contracts and their documentation change in the same pull request, and CI refuses unversioned breaking changes |

## What the tests check

- **Contracts**: 12 ways of damaging a contract each give a sentence saying what is wrong; additive changes pass; four kinds of breaking change are refused until the version goes up.
- **The planted cases**: every awkward record in the sample ends up where it should, with the right rule named.
- **Columns are read by name, not position**: a column inserted in the middle of a later file does not shift the others.
- **Reruns**: a second run loads nothing and changes nothing; a new file loads only itself; a file re-sent with different contents is loaded again and its rows win.
- **The hold**: too many bad rows leave the last good table untouched and turn the gate red; a file missing a required field is refused before anything is loaded.
- **Late data**: an event that arrives two hours late is still published.
- **Real layouts**: the first lines of the real SEC and Treasury files are read with nothing quarantined, and a feed with no data yet is reported as empty, not as a failure.
- **Documentation**: the data dictionaries in `docs/products` must match the contracts.

## Layout

```
contracts/        one YAML file per dataset
src/onboard/      contract.py   validate a contract, compare two versions (no Spark)
                  readers.py    landing to bronze: the ledger, the four formats, schema changes, the stream
                  conform.py    bronze to silver: types and rules from the contract
                  publish.py    append, upsert, history; descriptions onto the table
                  steps.py      onboarding one dataset or all, the catalog, the gate
                  docs.py, report.py, sample.py, config.py
notebooks/        thin wrappers the Databricks jobs run
resources/        two jobs: onboarding_setup (once per catalog) and onboarding_daily (batch, stream, catalog)
scripts/          draft_contract.py, check_contracts.py, build_docs.py, download.py, run_local.py
docs/             products/ (generated data dictionaries), decisions.md, runs/ (reports from Databricks runs)
tests/            45 tests
```

## Run it on your own machine

Needs Python 3.10 or later and Java 17 or later.

```
pip install -r requirements-dev.txt
python -m pytest -q            # about a minute
python scripts/run_local.py    # onboards the four samples and prints the report
```

The tests use local stand-ins for two Databricks features: a plain Spark file stream in place of Auto Loader, and local tables in place of Unity Catalog and Delta. They cannot check how Databricks itself behaves.

## Run it in Databricks

Done for the sample on 31 December 2026, in Free Edition:

1. Create a catalog named `onboarding_sample`.
2. Clone this repository as a Git folder and deploy the bundle (Deploy on the Git folder).
3. Run the `onboarding_setup` job, then `onboarding_daily`.
4. The last task prints a plain-text report. It matched `python scripts/run_local.py` line for line: the same rows in bronze, quarantined and published for all four datasets, the same nine rule failures, the same schema change, and the same 43 versions of 41 tickers. The Databricks output is in [docs/runs](docs/runs).

Real files go in a second catalog, `onboarding`, with `data` set to `real`.

## The real-file run

31 December 2026, Databricks Free Edition, `onboarding_daily` with `catalog` = `onboarding` and `data` = `real`. The three contracts were used exactly as written before any real file had been seen.

| Dataset | Files | Records in | Quarantined | Published |
|---|---|---|---|---|
| `edgar_daily_index` | 20 daily indexes, 1 to 30 December 2026 | 88,089 | 0 | 86,793 filings |
| `sec_company_tickers` | 1 snapshot, 31 December 2026 | 9,390 | 0 | 9,390 tickers, all current |
| `treasury_yield_curve` | 1 file, all of 2026 | 250 | 0 | 250 days |
| `edgar_filing_events` | none: no live feed is connected | 0 | | reported as empty |

No rule failed on any of the 97,729 records, and no schema change was seen. All three datasets were fresh.

The filing index published 1,296 fewer rows than it read. `append` keeps each distinct row once, so those are lines that repeat another line exactly. I checked the downloaded files directly with `sort` and `uniq`, outside the platform: 88,089 data lines and 86,793 distinct ones, the same two numbers. At least 1,241 of the repeats sit inside a single day's file. The most repeated lines appear three times and are all ABS-15G filings. The check did not separate the remaining 55 into third copies within a file and repeats across days.

With one ticker snapshot there is no history yet: every record has a single version. A second day's file would start it.

The report is in [docs/runs](docs/runs).

## Limits

- Published tables are rebuilt from bronze on every run. That is simple and always reproducible, and it suits data this size. [docs/decisions.md](docs/decisions.md) says what would change at scale.
- The stream is read until caught up and then stops, which is what Databricks serverless compute supports. It is incremental, not continuous.
- Rules look at one row at a time, plus keys. There are no checks across datasets (for example, that every filing's company number exists in the ticker list).
- No access control, delivery to consumers, or billing: the parts of a marketplace that sit after publishing.

## How it was built

I planned this project with an AI coding assistant (Claude) and approved the design. The platform code, the sample data generator and the tests were written by the assistant. On 31 December 2026 I set it up in Databricks, deployed the jobs, ran them on the sample, downloaded the real files, loaded them and ran again, and sent back both reports. The assistant compared the sample report with its local run and wrote up the real one.
