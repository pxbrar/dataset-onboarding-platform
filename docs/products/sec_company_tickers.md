# sec_company_tickers

Every ticker the SEC lists, with the company's name and its SEC company number (CIK), and the dates each version of that record was current.

| | |
|---|---|
| Table | `products.sec_company_tickers` |
| Publisher | U.S. Securities and Exchange Commission |
| Licence | Public domain (U.S. government work) |
| Owner | Prabhdeep Brar |
| Updated | daily |
| Contract version | 1 |
| Arrives as | json_object_values files in `landing/sec_company_tickers`, read as a batch |
| Key | `ticker` |
| Written as | history: one row for every version of a key, with the dates that version was current |
| Fresh when | newest `valid_from` is no more than 7 days old |
| Held when | more than 1% of rows are quarantined |

## Columns

| Column | Type | Required | Source field | Checks | Description |
|---|---|---|---|---|---|
| `ticker` | string | yes | `ticker` | matches `^[A-Z0-9.\-]+$`; (warning only) | Exchange ticker symbol. |
| `cik` | long | yes | `cik_str` | 1 to | SEC Central Index Key, the number that identifies the company in every filing. |
| `company_name` | string | yes | `title` |  | Company name as the SEC records it. |

## Added by the platform

| Column | Type | Description |
|---|---|---|
| `valid_from` | timestamp | When this version of the record first appeared. |
| `valid_to` | timestamp | When it was replaced or disappeared. Empty for the current version. |
| `is_current` | boolean | True for the version in the newest snapshot. |
| `_source_file` | string | The landing file this row came from. |
| `_file_modified` | timestamp | When that file was written. |
| `_load_id` | string | The run that loaded it. |
| `_ingested_at` | timestamp | When the row reached the platform. |

Generated from `contracts/sec_company_tickers.yml`. Do not edit by hand: run `python scripts/build_docs.py`.
