# edgar_daily_index

One row for every filing the SEC received, from EDGAR's daily index files.

| | |
|---|---|
| Table | `products.edgar_daily_index` |
| Publisher | U.S. Securities and Exchange Commission |
| Licence | Public domain (U.S. government work) |
| Owner | Prabhdeep Brar |
| Updated | daily |
| Contract version | 1 |
| Arrives as | text files in `landing/edgar_daily_index`, read as a batch |
| Key | `cik`, `form_type`, `file_name` |
| Written as | append: every distinct row is kept |
| Fresh when | newest `date_filed` is no more than 5 days old |
| Held when | more than 1% of rows are quarantined |

## Columns

| Column | Type | Required | Source field | Checks | Description |
|---|---|---|---|---|---|
| `cik` | long | yes | `cik` |  | SEC Central Index Key of the filer. |
| `company_name` | string | yes | `company_name` |  | Filer name as it appears in the index. |
| `form_type` | string | yes | `form_type` |  | Form type, for example 10-K, 10-Q, 8-K or 4. |
| `date_filed` | date | yes | `date_filed` |  | The day the SEC received the filing. |
| `file_name` | string | yes | `file_name` | matches `^edgar/data/\d+/.+\.txt$`; (warning only) | Path of the filing on sec.gov, under https://www.sec.gov/Archives/. |

## Added by the platform

| Column | Type | Description |
|---|---|---|
| `_source_file` | string | The landing file this row came from. |
| `_file_modified` | timestamp | When that file was written. |
| `_load_id` | string | The run that loaded it. |
| `_ingested_at` | timestamp | When the row reached the platform. |

Generated from `contracts/edgar_daily_index.yml`. Do not edit by hand: run `python scripts/build_docs.py`.
