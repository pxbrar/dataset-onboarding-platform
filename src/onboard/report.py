"""One run in plain text: short enough to paste into a message, exact enough to check against."""
from __future__ import annotations

from pyspark.sql import functions as F

from . import readers
from .config import Env


def summary(spark, env: Env) -> str:
    def table(name):
        return spark.table(env.table(name))

    out = [f"DATASET ONBOARDING PLATFORM, catalog {env.catalog or '(local)'}"]
    for e in table("ops.products").orderBy("dataset").collect():
        out.append(
            f"{e['dataset']} (contract v{e['contract_version']}, {e['mode']}, {e['write']}): {e['status']}"
            + (f" because {e['reason']}" if e["reason"] else "")
        )
        out.append(
            f"  bronze {e['rows_in_bronze']}, quarantined {e['rows_quarantined']}, published {e['rows_published']}; "
            f"rules {e['rules_checked']} checked, {e['rules_with_failures']} with failures; "
            f"newest {e['newest_value']}, {e['freshness']}"
        )
        silver = env.table(f"silver.{e['dataset']}")
        if e["status"] == "published" and e["write"] in {"append", "upsert"} and readers.table_exists(spark, silver):
            passed = spark.table(silver).where(F.col("failed_rules") == "").count()
            folded = passed - e["rows_published"]
            if folded:
                what = "identical rows kept once" if e["write"] == "append" else "rows replaced by a later version of the same key"
                out.append(f"    {folded} {what}")
        quarantine = env.table(f"ops.quarantine_{e['dataset']}")
        if readers.table_exists(spark, quarantine):
            for r in spark.table(quarantine).groupBy("failed_rules").count().orderBy(F.col("count").desc(), "failed_rules").limit(8).collect():
                out.append(f"    quarantined {r['count']}: {r['failed_rules']}")
    if readers.table_exists(spark, env.table("ops.rule_results")):
        results = table("ops.rule_results")
        newest = results.groupBy("dataset").agg(F.max("checked_at").alias("checked_at"))
        failing = results.join(newest, ["dataset", "checked_at"]).where("rows_failed > 0").orderBy("dataset", "rule").collect()
        out.append(f"rules with failures in the newest run of each dataset: {len(failing)}")
        out += [f"  {r['severity']:<4} {r['dataset']}.{r['rule']}: {r['rows_failed']} of {r['rows_checked']}" for r in failing[:40]]
    if readers.table_exists(spark, env.table("ops.schema_drift")):
        drift = table("ops.schema_drift").groupBy("dataset", "kind", "field").agg(F.sum("files").alias("files")).orderBy("dataset", "kind", "field").collect()
        out.append(f"schema changes seen: {len(drift)}")
        out += [f"  {r['dataset']}: {r['kind']} '{r['field']}' in {r['files']} file(s)" for r in drift[:40]]
    files = table("ops.files").groupBy("dataset").agg(F.count("*").alias("files"), F.countDistinct("load_id").alias("runs")).orderBy("dataset").collect()
    out.append("files loaded: " + "; ".join(f"{r['dataset']} {r['files']} in {r['runs']} run(s)" for r in files))
    history = env.table("products.sec_company_tickers")
    if readers.table_exists(spark, history):
        h = spark.table(history).agg(
            F.count("*").alias("versions"), F.sum(F.col("is_current").cast("int")).alias("current"), F.countDistinct("ticker").alias("tickers")
        ).first()
        out.append(f"sec_company_tickers history: {h['versions']} versions of {h['tickers']} tickers, {h['current']} current")
    return "\n".join(out)
