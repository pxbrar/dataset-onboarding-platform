"""Bronze records to typed, checked rows, entirely from the contract.

Every cast is a try: a value that does not parse becomes NULL and is reported
by a rule, it never stops the job. Each rule is a name, a severity and a
condition a good row satisfies. Rows that break a `fail` rule go to quarantine
with the names of the rules they broke; `warn` rules are counted and the row
is published.

The typed rows and their verdicts are saved as the silver table before
anything reads them again. That keeps each later query small: filtering on the
verdict in the same query that computes thirty typed columns makes Spark's
planner run out of memory, which the first full test run found.
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

LINEAGE = ["_source_file", "_file_modified", "_load_id", "_ingested_at"]


def _raw(column: dict, nulls: list[str]) -> Column:
    value = F.trim(F.col("record")[column["from"]])
    return F.when(value.isin([str(n) for n in nulls]), F.lit(None)).otherwise(value)


def _typed(column: dict, raw: Column) -> Column:
    kind = str(column["type"]).replace(" ", "")
    if kind == "string":
        return raw
    if kind in {"long", "double"} or kind.startswith("decimal"):
        target = "bigint" if kind == "long" else kind
        return F.regexp_replace(raw, ",", "").try_cast(target)
    if kind == "boolean":
        return raw.try_cast("boolean")
    if kind == "date":
        return F.try_to_timestamp(raw, F.lit(column["format"])).cast("date") if column.get("format") else raw.try_cast("date")
    if kind == "timestamp":
        return F.try_to_timestamp(raw, F.lit(column["format"])) if column.get("format") else raw.try_cast("timestamp")
    raise ValueError(f"unsupported type {kind}")


def typed_rows(bronze: DataFrame, contract: dict) -> DataFrame:
    """One typed column per contract column, plus `_raw_<name>` holding what the publisher sent."""
    selected = []
    for column in contract["columns"]:
        raw = _raw(column, contract["nulls"])
        selected += [_typed(column, raw).alias(column["name"]), raw.alias(f"_raw_{column['name']}")]
    return bronze.select(*selected, "record", *LINEAGE)


def rules_for(contract: dict) -> list[tuple[str, str, Column]]:
    """(name, severity, condition a good row satisfies) for every check the contract implies."""
    rules = []
    for column in contract["columns"]:
        name, severity = column["name"], column.get("severity", "fail")
        value, raw = F.col(name), F.col(f"_raw_{name}")
        if column.get("required"):
            rules.append((f"{name}_present", "fail", raw.isNotNull()))
        if column["type"] != "string":
            rules.append((f"{name}_is_{str(column['type']).split('(')[0]}", "fail", raw.isNull() | value.isNotNull()))
        if "min" in column:
            rules.append((f"{name}_at_least_{column['min']}", severity, value.isNull() | (value >= F.lit(column["min"]))))
        if "max" in column:
            rules.append((f"{name}_at_most_{column['max']}", severity, value.isNull() | (value <= F.lit(column["max"]))))
        if column.get("accepted_values"):
            rules.append((f"{name}_is_an_accepted_value", severity, value.isNull() | value.isin(column["accepted_values"])))
        if column.get("pattern"):
            rules.append((f"{name}_matches_pattern", severity, value.isNull() | value.rlike(column["pattern"])))
    for rule in contract["rules"]:
        rules.append((rule["name"], rule.get("severity", "fail"), F.expr(rule["condition"])))
    return [(name, severity, F.coalesce(condition, F.lit(False))) for name, severity, condition in rules]


def conformed(bronze: DataFrame, contract: dict) -> DataFrame:
    """The silver table: every record typed, with the names of the rules it broke. Nothing is removed here."""
    rules = rules_for(contract)

    def broken(severity: str) -> Column:
        return F.concat_ws(",", *[F.when(~cond, F.lit(name)) for name, level, cond in rules if level == severity])

    columns = [c["name"] for c in contract["columns"]]
    return typed_rows(bronze, contract).select(
        *columns, broken("fail").alias("failed_rules"), broken("warn").alias("warned_rules"), "record", *LINEAGE
    )


def rule_results(silver: DataFrame, contract: dict) -> list[dict]:
    """How many rows broke each rule, read back from the saved silver table."""
    total = silver.count()
    broken = (
        silver.select(F.explode(F.split(F.concat_ws(",", "failed_rules", "warned_rules"), ",")).alias("rule"))
        .where(F.col("rule") != "")
        .groupBy("rule").count().collect()
    )
    counts = {r["rule"]: r["count"] for r in broken}
    return [
        {"rule": name, "severity": severity, "rows_checked": total, "rows_failed": counts.get(name, 0)}
        for name, severity, _ in rules_for(contract)
    ]
