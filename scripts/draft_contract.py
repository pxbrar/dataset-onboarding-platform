"""Draft a contract from a sample file, for a person to finish and review.

    python scripts/draft_contract.py landing/treasury_yield_curve/yield_curve_2026.csv --dataset treasury_yield_curve

Reads a CSV file or a file of JSON lines, works out each field's type, whether
it is ever empty, and its range, and proposes a key. Descriptions, owner,
publisher and licence are left empty on purpose: an empty description fails
the contract check, so a draft cannot be merged until someone who knows the
data has written them.
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import math
import pathlib
import re
import sys

import yaml

DATE_FORMATS = [("%Y-%m-%d", None), ("%m/%d/%Y", "MM/dd/yyyy"), ("%Y%m%d", "yyyyMMdd"), ("%d-%b-%Y", "dd-MMM-yyyy")]
NULLS = {"", "N/A", "NA", "null", "NULL"}


def column_name(field: str) -> str:
    name = re.sub(r"[^a-z0-9]+", "_", field.strip().lower()).strip("_")
    return name if name and name[0].isalpha() else f"c_{name}"


def read_rows(path: pathlib.Path, limit: int = 5000) -> list[dict]:
    with open(path, newline="", encoding="utf-8-sig") as f:
        if path.suffix.lower() == ".csv":
            return [row for _, row in zip(range(limit), csv.DictReader(f))]
        return [json.loads(line) for _, line in zip(range(limit), f) if line.strip()]


def profile(field: str, values: list) -> dict:
    present = [str(v).strip() for v in values if v is not None and str(v).strip() not in NULLS]
    column = {"name": column_name(field), "from": field, "type": "string", "description": ""}
    if present and len(present) == len(values):
        column["required"] = True
    numbers = []
    try:
        numbers = [float(v.replace(",", "")) for v in present]
    except ValueError:
        numbers = []
    if present and numbers:
        whole = all(n.is_integer() for n in numbers) and not any("." in v for v in present)
        column["type"] = "long" if whole else "double"
        spread = max(numbers) - min(numbers) or abs(max(numbers)) or 1
        low, high = min(numbers) - spread, max(numbers) + spread
        column["min"], column["max"] = (math.floor(low), math.ceil(high))
    elif present:
        for python_format, spark_format in DATE_FORMATS:
            try:
                for v in present:
                    dt.datetime.strptime(v, python_format)
            except ValueError:
                continue
            column["type"] = "date"
            if spark_format:
                column["format"] = spark_format
            break
        else:
            if {v.lower() for v in present} <= {"true", "false"}:
                column["type"] = "boolean"
    return column


def draft(path: pathlib.Path, dataset: str) -> dict:
    rows = read_rows(path)
    fields = list(rows[0]) if rows else []
    columns = [profile(field, [row.get(field) for row in rows]) for field in fields]
    unique = [c["name"] for c, field in zip(columns, fields) if c.get("required") and len({row.get(field) for row in rows}) == len(rows)]
    return {
        "dataset": dataset, "version": 1, "description": "", "publisher": "", "licence": "", "owner": "",
        "update_frequency": "", "mode": "batch",
        "source": {"landing": dataset, "format": "csv" if path.suffix.lower() == ".csv" else "json"},
        "nulls": sorted(NULLS & {str(v).strip() for row in rows for v in row.values() if v is not None} | {""}),
        "columns": columns, "keys": unique[:1], "write": "upsert" if unique else "append",
    }


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("sample", type=pathlib.Path)
    parser.add_argument("--dataset", required=True)
    args = parser.parse_args(argv)
    sys.stdout.write("# DRAFT, written by scripts/draft_contract.py from one sample file. Fill in every empty field and check every guess.\n")
    yaml.safe_dump(draft(args.sample, args.dataset), sys.stdout, sort_keys=False, default_flow_style=False, width=120)


if __name__ == "__main__":
    main()
