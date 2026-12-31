"""Onboarding one dataset, or all of them. The notebooks and the tests both call these."""
from __future__ import annotations

import datetime as dt
import uuid

from pyspark.sql import functions as F

from . import config, conform, publish, readers
from .config import Env

RESULTS = "ops.rule_results"
RESULTS_SCHEMA = (
    "run_id STRING, checked_at TIMESTAMP, dataset STRING, rule STRING, severity STRING, rows_checked BIGINT, rows_failed BIGINT"
)
CATALOG = "ops.products"
CATALOG_SCHEMA = (
    "dataset STRING, contract_version INT, status STRING, reason STRING, write STRING, mode STRING, "
    "rows_published BIGINT, rows_quarantined BIGINT, rows_in_bronze BIGINT, files_this_run BIGINT, "
    "rules_checked INT, rules_with_failures INT, schema_changes_this_run INT, "
    "newest_value STRING, freshness STRING, owner STRING, publisher STRING, licence STRING, "
    "update_frequency STRING, description STRING, run_id STRING, updated_at TIMESTAMP"
)


def setup(spark, env: Env) -> None:
    for schema, comment in config.SCHEMAS.items():
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {env.table(schema)} COMMENT '{comment}'")


def _now():
    return dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)


def freshness(spark, table: str, contract: dict, as_of: dt.date):
    """(newest value of the freshness column, 'fresh' | 'stale' | 'not tracked')."""
    rule = contract.get("freshness")
    if not rule:
        return None, "not tracked"
    newest = spark.table(table).agg(F.max(F.col(rule["column"]).cast("date"))).first()[0]
    if newest is None:
        return None, "stale"
    return str(newest), "fresh" if (as_of - newest).days <= rule["max_age_days"] else "stale"


def onboard(spark, env: Env, contract: dict, as_of: dt.date | None = None, run_id: str | None = None) -> dict:
    """Ingest, check, publish and describe one dataset. Returns its catalog entry.

    Status is `published` when the table was rebuilt, `held` when the load was
    refused or too many rows were quarantined (the previous table is left as it
    was), and `empty` when there is nothing in bronze yet.
    """
    name = contract["dataset"]
    run_id = run_id or uuid.uuid4().hex
    as_of = as_of or dt.date.today()
    bronze_table, product_table = env.table(f"bronze.{name}"), env.table(f"products.{name}")

    if contract["mode"] == "stream":
        loaded = readers.ingest_stream(spark, env, contract)
    else:
        loaded = readers.ingest_batch(spark, env, contract, load_id=run_id)

    entry = {
        "dataset": name, "contract_version": contract["version"], "status": "published", "reason": None,
        "write": contract["write"], "mode": contract["mode"], "rows_published": None, "rows_quarantined": None,
        "rows_in_bronze": None, "files_this_run": loaded["files"], "rules_checked": 0, "rules_with_failures": 0,
        "schema_changes_this_run": len(loaded["drift"]), "newest_value": None, "freshness": "not tracked",
        "owner": contract["owner"], "publisher": contract["publisher"], "licence": contract["licence"],
        "update_frequency": contract["update_frequency"], "description": contract["description"],
        "run_id": run_id, "updated_at": _now(),
    }
    if loaded["blocked"]:
        return {**entry, "status": "held", "reason": "; ".join(loaded["blocked"])}
    if not readers.table_exists(spark, bronze_table):
        return {**entry, "status": "empty", "reason": "no files have arrived yet"}

    bronze = spark.table(bronze_table)
    if bronze.limit(1).count() == 0:
        return {**entry, "status": "empty", "reason": "no records have arrived yet", "rows_in_bronze": 0}
    silver_table = env.table(f"silver.{name}")
    conform.conformed(bronze, contract).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(silver_table)
    silver = spark.table(silver_table)
    results = conform.rule_results(silver, contract)
    columns = [c["name"] for c in contract["columns"]]
    good = silver.where(F.col("failed_rules") == "").select(*columns, *conform.LINEAGE)
    quarantined = silver.where(F.col("failed_rules") != "").select("failed_rules", "record", *conform.LINEAGE)
    quarantined.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(env.table(f"ops.quarantine_{name}"))
    rows = [(run_id, entry["updated_at"], name, r["rule"], r["severity"], r["rows_checked"], r["rows_failed"]) for r in results]
    if rows:
        spark.createDataFrame(rows, RESULTS_SCHEMA).write.mode("append").saveAsTable(env.table(RESULTS))

    in_bronze = bronze.count()
    held_back = spark.table(env.table(f"ops.quarantine_{name}")).count()
    entry.update(
        rows_in_bronze=in_bronze, rows_quarantined=held_back, rules_checked=len(results),
        rules_with_failures=sum(1 for r in results if r["rows_failed"]),
    )
    limit = contract["quality"]["max_quarantine_share"]
    if in_bronze and held_back / in_bronze > limit:
        reason = f"{held_back} of {in_bronze} rows quarantined ({held_back / in_bronze:.2%}, limit {limit:.2%})"
        return {**entry, "status": "held", "reason": reason}

    publish.build(good, contract).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(product_table)
    publish.describe(spark, product_table, contract)
    newest, state = freshness(spark, product_table, contract, as_of)
    entry.update(rows_published=spark.table(product_table).count(), newest_value=newest, freshness=state)
    return entry


def onboard_all(spark, env: Env, contracts: dict | None = None, mode: str | None = None, as_of: dt.date | None = None) -> list[dict]:
    """Onboard every contract (or only the batch ones, or only the streams) and update the catalog."""
    contracts = contracts if contracts is not None else config.load_contracts()
    run_id = uuid.uuid4().hex
    entries = [
        onboard(spark, env, contract, as_of=as_of, run_id=run_id)
        for contract in contracts.values() if mode is None or contract["mode"] == mode
    ]
    save_catalog(spark, env, entries)
    return entries


def save_catalog(spark, env: Env, entries: list[dict]) -> None:
    """One row per dataset: what it is, who owns it, and how its newest run went."""
    fields = [f.split()[0] for f in CATALOG_SCHEMA.split(", ")]
    updated = spark.createDataFrame([tuple(e[f] for f in fields) for e in entries], CATALOG_SCHEMA)
    table = env.table(CATALOG)
    if readers.table_exists(spark, table):
        kept = [tuple(r) for r in spark.table(table).where(~F.col("dataset").isin([e["dataset"] for e in entries])).collect()]
        if kept:
            updated = updated.unionByName(spark.createDataFrame(kept, CATALOG_SCHEMA))
    updated.write.mode("overwrite").saveAsTable(table)


class OnboardingHeld(Exception):
    pass


def gate(spark, env: Env) -> list[dict]:
    """Raise if any dataset is held, so the job goes red and someone looks."""
    entries = [r.asDict() for r in spark.table(env.table(CATALOG)).orderBy("dataset").collect()]
    held = [f"{e['dataset']}: {e['reason']}" for e in entries if e["status"] == "held"]
    if held:
        raise OnboardingHeld("; ".join(held))
    return entries
