"""Checked rows to the published table, in one of three ways.

    append    keep every distinct row
    upsert    one row per key; when a later file restates a key, the later file wins
    history   every version a key has had, with the dates each version was current

The published table is always rebuilt from everything in bronze. Bronze is the
only place that grows, so a product can be recreated at any time, and a rerun
gives the same table. docs/decisions.md says what would change at scale.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

def newest_first():
    return [F.col("_file_modified").desc(), F.col("_source_file").desc()]


def append(rows: DataFrame, contract: dict) -> DataFrame:
    columns = [c["name"] for c in contract["columns"]]
    newest = Window.partitionBy(*columns).orderBy(*newest_first())
    return rows.withColumn("_n", F.row_number().over(newest)).where(F.col("_n") == 1).drop("_n")


def upsert(rows: DataFrame, contract: dict) -> DataFrame:
    by_key = Window.partitionBy(*contract["keys"])
    return (
        rows.withColumn("_versions", F.count("*").over(by_key))
        .withColumn("_n", F.row_number().over(by_key.orderBy(*newest_first())))
        .where(F.col("_n") == 1)
        .withColumn("_restated", F.col("_versions") > 1)
        .drop("_n", "_versions")
    )


def snapshot_time(contract: dict):
    """When a snapshot file describes: a date in its name if the contract says so, else when it was written."""
    rule = contract["source"].get("snapshot_date_from_file_name")
    if not rule:
        return F.col("_file_modified")
    name = F.element_at(F.split(F.col("_source_file"), "/"), -1)
    return F.try_to_timestamp(F.regexp_extract(name, rule["pattern"], 1), F.lit(rule["format"]))


def history(rows: DataFrame, contract: dict) -> DataFrame:
    """Each file is a full snapshot. Turn the run of snapshots into one row per version of each key.

    A version starts when a key first appears, when any of its other columns
    changes, or when it comes back after being absent. It ends at the next
    snapshot in which it has changed or gone.
    """
    keys = contract["keys"]
    attributes = [c["name"] for c in contract["columns"] if c["name"] not in keys]
    stamped = rows.withColumn("_snapshot", snapshot_time(contract))
    snapshots = (
        stamped.select("_snapshot").distinct()
        .withColumn("_snapshot_no", F.row_number().over(Window.orderBy("_snapshot")))
        .withColumn("_next_snapshot", F.lead("_snapshot").over(Window.orderBy("_snapshot")))
    )
    by_key = Window.partitionBy(*keys).orderBy("_snapshot_no")
    one_per_snapshot = Window.partitionBy(*keys, "_snapshot").orderBy(*newest_first())
    versions = (
        stamped.withColumn("_n", F.row_number().over(one_per_snapshot)).where(F.col("_n") == 1)
        .join(snapshots, "_snapshot")
        .withColumn("_fingerprint", F.sha2(F.concat_ws("\u241f", *[F.coalesce(F.col(a).cast("string"), F.lit("\u2400")) for a in attributes]), 256))
        .withColumn("_previous", F.lag("_fingerprint").over(by_key))
        .withColumn("_previous_no", F.lag("_snapshot_no").over(by_key))
        .withColumn(
            "_starts",
            (F.col("_previous").isNull() | (F.col("_previous") != F.col("_fingerprint")) | (F.col("_previous_no") != F.col("_snapshot_no") - 1)).cast("int"),
        )
        .withColumn("_version", F.sum("_starts").over(by_key.rowsBetween(Window.unboundedPreceding, 0)))
    )
    spans = versions.groupBy(*keys, "_version").agg(
        F.min("_snapshot").alias("valid_from"),
        F.max_by("_next_snapshot", "_snapshot_no").alias("valid_to"),
        *[F.min_by(a, "_snapshot_no").alias(a) for a in attributes],
        *[F.min_by(c, "_snapshot_no").alias(c) for c in ("_source_file", "_file_modified", "_load_id", "_ingested_at")],
    )
    columns = [c["name"] for c in contract["columns"]]
    return spans.select(
        *columns, "valid_from", "valid_to", F.col("valid_to").isNull().alias("is_current"),
        "_source_file", "_file_modified", "_load_id", "_ingested_at",
    )


def build(rows: DataFrame, contract: dict) -> DataFrame:
    return {"append": append, "upsert": upsert, "history": history}[contract["write"]](rows, contract)


def describe(spark, table: str, contract: dict) -> None:
    """Put the contract's words on the table, so the catalog explains the data without the repository."""
    def quoted(text) -> str:
        return str(text).replace("\\", "\\\\").replace("'", "\\'")

    spark.sql(f"COMMENT ON TABLE {table} IS '{quoted(contract['description'])}'")
    properties = {
        "contract.version": contract["version"], "contract.owner": contract["owner"],
        "contract.publisher": contract["publisher"], "contract.licence": contract["licence"],
        "contract.update_frequency": contract["update_frequency"], "contract.write": contract["write"],
    }
    listed = ", ".join(f"'{k}' = '{quoted(v)}'" for k, v in properties.items())
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ({listed})")
    for column in contract["columns"]:
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN {column['name']} COMMENT '{quoted(column['description'])}'")
