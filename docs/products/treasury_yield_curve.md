# treasury_yield_curve

U.S. Treasury daily par yield curve rates, one row per business day, in percent.

| | |
|---|---|
| Table | `products.treasury_yield_curve` |
| Publisher | U.S. Department of the Treasury |
| Licence | Public domain (U.S. government work) |
| Owner | Prabhdeep Brar |
| Updated | daily |
| Contract version | 2 |
| Arrives as | csv files in `landing/treasury_yield_curve`, read as a batch |
| Key | `curve_date` |
| Written as | upsert: one row per key; when a later file restates a key, the later file wins |
| Fresh when | newest `curve_date` is no more than 7 days old |
| Held when | more than 5% of rows are quarantined |

## Columns

| Column | Type | Required | Source field | Checks | Description |
|---|---|---|---|---|---|
| `curve_date` | date | yes | `Date` |  | Business day the rates are for. |
| `yield_1m` | double |  | `1 Mo` | -5 to 30 | 1-month par yield. |
| `yield_6w` | double |  | `1.5 Month` | -5 to 30 | 6-week par yield. Empty before the publisher introduced it. |
| `yield_2m` | double |  | `2 Mo` | -5 to 30 | 2-month par yield. |
| `yield_3m` | double |  | `3 Mo` | -5 to 30 | 3-month par yield. |
| `yield_4m` | double |  | `4 Mo` | -5 to 30 | 4-month par yield. |
| `yield_6m` | double |  | `6 Mo` | -5 to 30 | 6-month par yield. |
| `yield_1y` | double |  | `1 Yr` | -5 to 30 | 1-year par yield. |
| `yield_2y` | double |  | `2 Yr` | -5 to 30 | 2-year par yield. |
| `yield_3y` | double |  | `3 Yr` | -5 to 30 | 3-year par yield. |
| `yield_5y` | double |  | `5 Yr` | -5 to 30 | 5-year par yield. |
| `yield_7y` | double |  | `7 Yr` | -5 to 30 | 7-year par yield. |
| `yield_10y` | double | yes | `10 Yr` | -5 to 30 | 10-year par yield. |
| `yield_20y` | double |  | `20 Yr` | -5 to 30 | 20-year par yield. |
| `yield_30y` | double |  | `30 Yr` | -5 to 30 | 30-year par yield. |

## Row rules

| Rule | Severity | A good row satisfies |
|---|---|---|
| `weekday_only` | warn | `dayofweek(curve_date) BETWEEN 2 AND 6` |

## Added by the platform

| Column | Type | Description |
|---|---|---|
| `_restated` | boolean | True when a later file replaced an earlier version of this row. |
| `_source_file` | string | The landing file this row came from. |
| `_file_modified` | timestamp | When that file was written. |
| `_load_id` | string | The run that loaded it. |
| `_ingested_at` | timestamp | When the row reached the platform. |

Generated from `contracts/treasury_yield_curve.yml`. Do not edit by hand: run `python scripts/build_docs.py`.
