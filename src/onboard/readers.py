"""Landing files to bronze: which files are new, and how each format is read.

Bronze has the same shape for every dataset: one row per source record, held
as a map of field name to text, plus the file it came from. Nothing is typed
or dropped here, so a publisher can add, remove or reorder fields without
breaking the load. What the contract makes of those fields is decided later,
in conform.py.

A ledger table records every file loaded (path, size, modified time). A file
is loaded once. If a publisher sends a file again under the same name with
different contents, it is loaded again and both versions are kept.
"""
from __future__ import annotations

import csv
import datetime as dt
import json
import os
import pathlib
import uuid

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .config import Env

LEDGER = "ops.files"
LEDGER_SCHEMA = (
    "dataset STRING, path STRING, size BIGINT, modified BIGINT, load_id STRING, loaded_at TIMESTAMP, "
    "source_fields ARRAY<STRING>"
)
DRIFT = "ops.schema_drift"
DRIFT_SCHEMA = "load_id STRING, dataset STRING, kind STRING, field STRING, example_file STRING, files BIGINT, detected_at TIMESTAMP"
BRONZE_COLUMNS = ["record", "_source_file", "_file_modified", "_load_id", "_ingested_at"]


def table_exists(spark, name: str) -> bool:
    return spark.catalog.tableExists(name)


def list_landing(env: Env, contract: dict) -> list[dict]:
    folder = pathlib.Path(env.landing_root) / contract["source"]["landing"]
    if not folder.exists():
        return []
    files = []
    for entry in sorted(os.scandir(folder), key=lambda e: e.name):
        if entry.is_file() and not entry.name.startswith((".", "_")):
            stat = entry.stat()
            files.append({"path": str(folder / entry.name), "size": stat.st_size, "modified": int(stat.st_mtime)})
    return files


def new_files(spark, env: Env, contract: dict) -> list[dict]:
    """Files in the landing folder that the ledger has not seen in this exact form."""
    files = list_landing(env, contract)
    ledger = env.table(LEDGER)
    if not files or not table_exists(spark, ledger):
        return files
    seen = {
        (r["path"], r["size"], r["modified"])
        for r in spark.table(ledger).where(F.col("dataset") == contract["dataset"]).select("path", "size", "modified").collect()
    }
    return [f for f in files if (f["path"], f["size"], f["modified"]) not in seen]


def source_fields(path: str, contract: dict) -> list[str]:
    """The field names one file actually carries, read cheaply without Spark."""
    source = contract["source"]
    if source["format"] == "text":
        return list(source["fields"])
    with open(path, newline="", encoding="utf-8-sig") as f:
        if source["format"] == "csv":
            return next(csv.reader(f), [])
        text = f.read(2_000_000)
    try:
        if source["format"] == "json_object_values":
            first = next(iter(json.loads(text).values()), {})
            return list(first)
        first = json.loads(text.splitlines()[0]) if not text.lstrip().startswith("[") else json.loads(text)[0]
        return list(first)
    except (ValueError, IndexError, AttributeError, StopIteration):
        return []


def _as_map(df: DataFrame, fields: list[str]) -> DataFrame:
    pairs = []
    for field in fields:
        pairs += [F.lit(field), F.col(f"`{field}`").cast("string")]
    return df.select(
        F.create_map(*pairs).alias("record"),
        F.col("_metadata.file_path").alias("_source_file"),
        F.col("_metadata.file_modification_time").alias("_file_modified"),
    )


def read_files(spark, contract: dict, paths: list[str], fields: list[str]) -> DataFrame:
    """Files that share one set of fields, as rows of (record map, file, modified time)."""
    source = contract["source"]
    kind = source["format"]
    options = {str(k): str(v) for k, v in (source.get("options") or {}).items()}
    if kind == "csv":
        df = spark.read.options(**{"header": "true", "inferSchema": "false", **options}).csv(paths)
        df = df.toDF(*[c.lstrip("\ufeff") for c in df.columns])  # a byte-order mark is not part of the first field's name
        return _as_map(df, [c for c in df.columns])
    if kind == "json":
        df = spark.read.options(**{"primitivesAsString": "true", **options}).json(paths)
        return _as_map(df, [c for c in df.columns if c != "_corrupt_record"])
    if kind == "json_object_values":
        # One JSON object whose values are the records: {"0": {...}, "1": {...}}
        whole = spark.read.option("wholetext", "true").text(paths)
        return whole.select(
            F.explode(F.map_values(F.from_json("value", "MAP<STRING, MAP<STRING, STRING>>"))).alias("record"),
            F.col("_metadata.file_path").alias("_source_file"),
            F.col("_metadata.file_modification_time").alias("_file_modified"),
        )
    if kind == "text":
        lines = spark.read.text(paths).select(
            "value",
            F.col("_metadata.file_path").alias("_source_file"),
            F.col("_metadata.file_modification_time").alias("_file_modified"),
        )
        if source.get("keep_lines_matching"):
            lines = lines.where(F.col("value").rlike(source["keep_lines_matching"]))
        names = F.array(*[F.lit(f) for f in source["fields"]])
        parts = F.split("value", source["delimiter"], -1)
        return lines.select(
            F.when(F.size(parts) == len(source["fields"]), F.map_from_arrays(names, parts))
            .otherwise(F.create_map(F.lit("_unparsed_line"), F.col("value")))
            .alias("record"),
            "_source_file",
            "_file_modified",
        )
    raise ValueError(f"unknown format {kind}")


def ingest_batch(spark, env: Env, contract: dict, load_id: str | None = None) -> dict:
    """Load every new file for one dataset into its bronze table. Returns what happened."""
    name = contract["dataset"]
    load_id = load_id or uuid.uuid4().hex
    now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    files = new_files(spark, env, contract)
    expected = [c["from"] for c in contract["columns"]]
    required = {c["from"] for c in contract["columns"] if c.get("required")}

    groups: dict[tuple, list[dict]] = {}
    for f in files:
        f["fields"] = source_fields(f["path"], contract)
        groups.setdefault(tuple(f["fields"]), []).append(f)

    drift, blocked = [], []
    for fields, members in groups.items():
        example = members[0]["path"]
        for field in fields:
            if field not in expected:
                drift.append((load_id, name, "new_field", field, example, len(members), now))
        for field in expected:
            if field not in fields:
                drift.append((load_id, name, "missing_field", field, example, len(members), now))
                if field in required:
                    blocked.append(f"{field} is required and missing from {len(members)} file(s), for example {example}")
    if any(d[2] == "new_field" for d in drift) and contract["quality"]["on_new_column"] == "fail":
        blocked.append("the source sent fields the contract does not name, and on_new_column is fail")
    if drift:
        spark.createDataFrame(drift, DRIFT_SCHEMA).write.mode("append").saveAsTable(env.table(DRIFT))
    if blocked:
        return {"dataset": name, "load_id": load_id, "files": 0, "rows": 0, "drift": drift, "blocked": blocked}

    rows = 0
    for fields, members in groups.items():
        loaded = (
            read_files(spark, contract, [m["path"] for m in members], list(fields))
            .withColumn("_load_id", F.lit(load_id))
            .withColumn("_ingested_at", F.lit(now).cast("timestamp"))
            .select(*BRONZE_COLUMNS)
        )
        loaded.write.mode("append").saveAsTable(env.table(f"bronze.{name}"))
        ledger = [(name, m["path"], m["size"], m["modified"], load_id, now, list(fields)) for m in members]
        spark.createDataFrame(ledger, LEDGER_SCHEMA).write.mode("append").saveAsTable(env.table(LEDGER))
    if files:
        rows = spark.table(env.table(f"bronze.{name}")).where(F.col("_load_id") == load_id).count()
    return {"dataset": name, "load_id": load_id, "files": len(files), "rows": rows, "drift": drift, "blocked": []}


def ingest_stream(spark, env: Env, contract: dict) -> dict:
    """Read an event feed as a stream and append new events to bronze, then stop when caught up.

    The checkpoint remembers which files have been read, so a rerun loads
    nothing twice. Every event is kept, including repeats and late arrivals:
    which version of a filing wins is decided when the table is published,
    where nothing can be lost. (An earlier version dropped repeats inside the
    stream with a watermark. A test with a late event showed that would also
    drop any event that arrived after the watermark had passed it.)
    """
    name, source = contract["dataset"], contract["source"]
    fields = [c["from"] for c in contract["columns"]]
    schema = ", ".join(f"`{f}` STRING" for f in fields)
    reader = spark.readStream
    if env.use_autoloader:
        reader = reader.format("cloudFiles").option("cloudFiles.format", "json")
    else:
        reader = reader.format("json")
    events = (
        reader.schema(schema)
        .load(f"{env.landing_root}/{source['landing']}")
    )
    pairs = []
    for field in fields:
        pairs += [F.lit(field), F.col(f"`{field}`")]
    (
        events.select(
            F.create_map(*pairs).alias("record"),
            F.col("_metadata.file_path").alias("_source_file"),
            F.col("_metadata.file_modification_time").alias("_file_modified"),
            F.lit("stream").alias("_load_id"),
            F.current_timestamp().alias("_ingested_at"),
        )
        .writeStream.option("checkpointLocation", f"{env.checkpoint_root}/{name}")
        .trigger(availableNow=True)
        .toTable(env.table(f"bronze.{name}"))
        .awaitTermination()
    )
    rows = spark.table(env.table(f"bronze.{name}")).count()
    return {"dataset": name, "load_id": "stream", "files": None, "rows": rows, "drift": [], "blocked": []}
