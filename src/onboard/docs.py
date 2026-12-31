"""The data dictionary for each product, written from its contract.

The pages in docs/products are generated. A test fails if one is out of date,
so a contract cannot change without its documentation changing in the same
commit.
"""
from __future__ import annotations

import pathlib

from . import config

WRITTEN_AS = {
    "append": "append: every distinct row is kept",
    "upsert": "upsert: one row per key; when a later file restates a key, the later file wins",
    "history": "history: one row for every version of a key, with the dates that version was current",
}
PLATFORM_COLUMNS = {
    "append": [],
    "upsert": [("_restated", "boolean", "True when a later file replaced an earlier version of this row.")],
    "history": [
        ("valid_from", "timestamp", "When this version of the record first appeared."),
        ("valid_to", "timestamp", "When it was replaced or disappeared. Empty for the current version."),
        ("is_current", "boolean", "True for the version in the newest snapshot."),
    ],
}
LINEAGE = [
    ("_source_file", "string", "The landing file this row came from."),
    ("_file_modified", "timestamp", "When that file was written."),
    ("_load_id", "string", "The run that loaded it."),
    ("_ingested_at", "timestamp", "When the row reached the platform."),
]


def checks(column: dict) -> str:
    out = []
    if "min" in column or "max" in column:
        out.append(f"{column.get('min', '')} to {column.get('max', '')}".strip())
    if column.get("accepted_values"):
        out.append("one of " + ", ".join(map(str, column["accepted_values"])))
    if column.get("pattern"):
        out.append(f"matches `{column['pattern']}`")
    if out and column.get("severity") == "warn":
        out.append("(warning only)")
    return "; ".join(out)


def render(contract: dict) -> str:
    source = contract["source"]
    keys = ", ".join(f"`{k}`" for k in contract["keys"]) or "none"
    fresh = contract.get("freshness")
    lines = [
        f"# {contract['dataset']}",
        "",
        contract["description"],
        "",
        "| | |",
        "|---|---|",
        f"| Table | `products.{contract['dataset']}` |",
        f"| Publisher | {contract['publisher']} |",
        f"| Licence | {contract['licence']} |",
        f"| Owner | {contract['owner']} |",
        f"| Updated | {contract['update_frequency']} |",
        f"| Contract version | {contract['version']} |",
        f"| Arrives as | {source['format']} files in `landing/{source['landing']}`, read as a {contract['mode']} |",
        f"| Key | {keys} |",
        f"| Written as | {WRITTEN_AS[contract['write']]} |",
        f"| Fresh when | {'newest `' + fresh['column'] + '` is no more than ' + str(fresh['max_age_days']) + ' days old' if fresh else 'not tracked'} |",
        f"| Held when | more than {contract['quality']['max_quarantine_share']:.0%} of rows are quarantined |",
        "",
        "## Columns",
        "",
        "| Column | Type | Required | Source field | Checks | Description |",
        "|---|---|---|---|---|---|",
    ]
    for column in contract["columns"]:
        lines.append(
            f"| `{column['name']}` | {column['type']} | {'yes' if column.get('required') else ''} | `{column['from']}` | "
            f"{checks(column).replace('|', chr(92) + '|')} | {column['description']} |"
        )
    if contract["rules"]:
        lines += ["", "## Row rules", "", "| Rule | Severity | A good row satisfies |", "|---|---|---|"]
        lines += [f"| `{r['name']}` | {r.get('severity', 'fail')} | `{r['condition']}` |" for r in contract["rules"]]
    lines += ["", "## Added by the platform", "", "| Column | Type | Description |", "|---|---|---|"]
    lines += [f"| `{n}` | {t} | {d} |" for n, t, d in PLATFORM_COLUMNS[contract["write"]] + LINEAGE]
    lines += ["", "Generated from `contracts/" + contract["dataset"] + ".yml`. Do not edit by hand: run `python scripts/build_docs.py`.", ""]
    return "\n".join(lines)


def write_all(folder: pathlib.Path | None = None) -> list[pathlib.Path]:
    folder = folder or config.ROOT / "docs" / "products"
    folder.mkdir(parents=True, exist_ok=True)
    written = []
    for name, contract in config.load_contracts().items():
        path = folder / f"{name}.md"
        path.write_text(render(contract))
        written.append(path)
    return written
