# edgar_filing_events

Filings as they are announced, one event each, read as a stream. A later event for the same filing replaces the earlier one.

| | |
|---|---|
| Table | `products.edgar_filing_events` |
| Publisher | U.S. Securities and Exchange Commission (the sample is a replay, not a live feed) |
| Licence | Public domain (U.S. government work) |
| Owner | Prabhdeep Brar |
| Updated | continuous |
| Contract version | 1 |
| Arrives as | json files in `landing/edgar_filing_events`, read as a stream |
| Key | `accession_number` |
| Written as | upsert: one row per key; when a later file restates a key, the later file wins |
| Fresh when | not tracked |
| Held when | more than 1% of rows are quarantined |

## Columns

| Column | Type | Required | Source field | Checks | Description |
|---|---|---|---|---|---|
| `accession_number` | string | yes | `accession_number` | matches `^\d{10}-\d{2}-\d{6}$` | The SEC's identifier for one filing. |
| `cik` | long | yes | `cik` |  | SEC Central Index Key of the filer. |
| `company_name` | string | yes | `company_name` |  | Filer name. |
| `form_type` | string | yes | `form_type` |  | Form type. |
| `filed_at` | timestamp | yes | `filed_at` |  | When the SEC accepted the filing (UTC). |
| `url` | string |  | `url` |  | Link to the filing. |

## Added by the platform

| Column | Type | Description |
|---|---|---|
| `_restated` | boolean | True when a later file replaced an earlier version of this row. |
| `_source_file` | string | The landing file this row came from. |
| `_file_modified` | timestamp | When that file was written. |
| `_load_id` | string | The run that loaded it. |
| `_ingested_at` | timestamp | When the row reached the platform. |

Generated from `contracts/edgar_filing_events.yml`. Do not edit by hand: run `python scripts/build_docs.py`.
