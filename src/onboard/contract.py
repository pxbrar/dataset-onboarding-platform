"""Data contracts: reading them, checking them, and comparing two versions.

A contract is one YAML file in contracts/. It says where a dataset's files
land, what each published column is called and how it is typed and checked,
what makes a row unique, and how the table is written. The platform has no
dataset-specific code: everything it does for a dataset comes from this file.

Plain Python, no Spark, so the checks here can run on every pull request in
seconds.
"""
from __future__ import annotations

import pathlib
import re

import yaml

FORMATS = {"csv", "json", "json_object_values", "text"}
WRITE_MODES = {"append", "upsert", "history"}
MODES = {"batch", "stream"}
SIMPLE_TYPES = {"string", "long", "double", "date", "timestamp", "boolean"}
DECIMAL = re.compile(r"^decimal\(\d{1,2},\d{1,2}\)$")
NAME = re.compile(r"^[a-z][a-z0-9_]*$")
DEFAULT_QUALITY = {"max_quarantine_share": 0.01, "on_new_column": "warn"}


def load(path) -> dict:
    with open(path) as f:
        contract = yaml.safe_load(f)
    contract.setdefault("mode", "batch")
    contract.setdefault("nulls", [""])
    contract.setdefault("rules", [])
    contract.setdefault("keys", [])
    contract["quality"] = {**DEFAULT_QUALITY, **(contract.get("quality") or {})}
    return contract


def load_all(folder) -> dict[str, dict]:
    contracts = {}
    for path in sorted(pathlib.Path(folder).glob("*.yml")):
        contract = load(path)
        contracts[contract.get("dataset", path.stem)] = contract
    return contracts


def valid_type(text: str) -> bool:
    return text in SIMPLE_TYPES or bool(DECIMAL.match(str(text).replace(" ", "")))


def validate(contract: dict, file_name: str | None = None) -> list[str]:
    """Everything wrong with a contract, as sentences. An empty list means it can be onboarded."""
    errors = []
    name = contract.get("dataset")
    if not name or not NAME.match(str(name)):
        errors.append("dataset must be lower-case letters, digits and underscores, starting with a letter")
    if file_name and name and pathlib.Path(file_name).stem != name:
        errors.append(f"the file should be named {name}.yml")
    if not isinstance(contract.get("version"), int) or contract.get("version", 0) < 1:
        errors.append("version must be a whole number, 1 or more")
    for field in ("description", "publisher", "licence", "owner", "update_frequency"):
        if not contract.get(field):
            errors.append(f"{field} is missing")
    if contract.get("mode") not in MODES:
        errors.append(f"mode must be one of {sorted(MODES)}")
    if contract.get("write") not in WRITE_MODES:
        errors.append(f"write must be one of {sorted(WRITE_MODES)}")

    source = contract.get("source") or {}
    if not source.get("landing"):
        errors.append("source.landing is missing")
    if source.get("format") not in FORMATS:
        errors.append(f"source.format must be one of {sorted(FORMATS)}")
    if source.get("format") == "text" and not (source.get("delimiter") and source.get("fields")):
        errors.append("a text source needs source.delimiter and source.fields")
    if contract.get("mode") == "stream":
        if source.get("format") != "json":
            errors.append("a stream source must be json")

    columns = contract.get("columns") or []
    if not columns:
        errors.append("columns is empty")
    names = [c.get("name") for c in columns]
    for column in columns:
        label = column.get("name") or "(unnamed column)"
        if not column.get("name") or not NAME.match(str(column["name"])):
            errors.append(f"{label}: name must be lower-case letters, digits and underscores")
        if not column.get("from"):
            errors.append(f"{label}: from (the source field) is missing")
        if not valid_type(str(column.get("type"))):
            errors.append(f"{label}: type '{column.get('type')}' is not supported")
        if not column.get("description"):
            errors.append(f"{label}: description is missing")
        if ("min" in column or "max" in column) and column.get("type") not in {"long", "double"} and not DECIMAL.match(str(column.get("type"))):
            errors.append(f"{label}: min and max only apply to numbers")
    for duplicate in sorted({n for n in names if n and names.count(n) > 1}):
        errors.append(f"{duplicate}: the column name is used more than once")
    if source.get("format") == "text":
        for column in columns:
            if column.get("from") and column["from"] not in (source.get("fields") or []):
                errors.append(f"{column.get('name')}: from '{column['from']}' is not in source.fields")

    keys = contract.get("keys") or []
    for key in keys:
        if key not in names:
            errors.append(f"key '{key}' is not a column")
    if contract.get("write") in {"upsert", "history"} and not keys:
        errors.append(f"write: {contract.get('write')} needs keys")
    required = {c.get("name") for c in columns if c.get("required")}
    for key in keys:
        if key in names and key not in required:
            errors.append(f"key '{key}' must be required")

    rule_names = [r.get("name") for r in contract.get("rules") or []]
    for rule in contract.get("rules") or []:
        if not rule.get("name") or not rule.get("condition"):
            errors.append("every rule needs a name and a condition")
        if rule.get("severity", "fail") not in {"fail", "warn"}:
            errors.append(f"rule {rule.get('name')}: severity must be fail or warn")
    for duplicate in sorted({n for n in rule_names if n and rule_names.count(n) > 1}):
        errors.append(f"rule {duplicate}: the name is used more than once")

    freshness = contract.get("freshness")
    dated = set(names) | ({"valid_from"} if contract.get("write") == "history" else set())
    if freshness and (freshness.get("column") not in dated or not isinstance(freshness.get("max_age_days"), int)):
        errors.append("freshness needs a column that exists and max_age_days as a whole number")
    if contract.get("quality", {}).get("on_new_column") not in {"warn", "fail"}:
        errors.append("quality.on_new_column must be warn or fail")
    return errors


def compare(old: dict, new: dict) -> list[dict]:
    """What changed between two versions of a contract, and whether each change breaks a consumer.

    Breaking means someone reading the published table could get an error or a
    wrong answer without changing their own code: a column gone, a type changed,
    a column that may now be empty, a different key or write mode.
    """
    changes = []

    def add(kind, detail, breaking):
        changes.append({"kind": kind, "detail": detail, "breaking": breaking})

    old_cols = {c["name"]: c for c in old.get("columns", [])}
    new_cols = {c["name"]: c for c in new.get("columns", [])}
    for name in old_cols.keys() - new_cols.keys():
        add("column_removed", name, True)
    for name in new_cols.keys() - old_cols.keys():
        add("column_added", name, False)
    for name in old_cols.keys() & new_cols.keys():
        before, after = old_cols[name], new_cols[name]
        if str(before.get("type")) != str(after.get("type")):
            add("type_changed", f"{name}: {before.get('type')} to {after.get('type')}", True)
        if before.get("required") and not after.get("required"):
            add("no_longer_required", name, True)
        if not before.get("required") and after.get("required"):
            add("now_required", name, False)
        if before.get("from") != after.get("from"):
            add("source_field_changed", f"{name}: {before.get('from')} to {after.get('from')}", False)
        for bound in ("min", "max", "accepted_values", "pattern"):
            if before.get(bound) != after.get(bound):
                add("check_changed", f"{name}: {bound}", False)
    if old.get("keys") != new.get("keys"):
        add("keys_changed", f"{old.get('keys')} to {new.get('keys')}", True)
    if old.get("write") != new.get("write"):
        add("write_mode_changed", f"{old.get('write')} to {new.get('write')}", True)
    if old.get("rules") != new.get("rules"):
        add("rules_changed", "row rules", False)
    return sorted(changes, key=lambda c: (not c["breaking"], c["kind"], c["detail"]))


def review(old: dict | None, new: dict) -> list[str]:
    """The reasons a change to a contract cannot be merged. Empty means it can."""
    problems = validate(new)
    if old is None:
        return problems
    if new.get("dataset") != old.get("dataset"):
        problems.append("the dataset name changed: onboard it as a new dataset instead")
    if isinstance(new.get("version"), int) and isinstance(old.get("version"), int):
        if new["version"] < old["version"]:
            problems.append(f"version went down, from {old['version']} to {new['version']}")
        breaking = [c for c in compare(old, new) if c["breaking"]]
        if breaking and new["version"] == old["version"]:
            listed = "; ".join(f"{c['kind']} ({c['detail']})" for c in breaking)
            problems.append(f"breaking change without a new version number: {listed}")
    return problems
