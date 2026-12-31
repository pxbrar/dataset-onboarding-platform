"""Where things live."""
from __future__ import annotations

import pathlib
from dataclasses import dataclass

from . import contract as contracts

ROOT = pathlib.Path(__file__).resolve().parents[2]
CONTRACTS = ROOT / "contracts"
SCHEMAS = {
    "bronze": "Every record as its publisher sent it, append-only, with the file it came from.",
    "silver": "Every record typed, with the names of the rules it broke. Nothing removed.",
    "products": "The published datasets: only rows that passed, one table per contract.",
    "ops": "What the platform knows about its own runs: files loaded, rule results, schema changes, the catalog.",
}


@dataclass(frozen=True)
class Env:
    """One run's surroundings.

    In Databricks `catalog` is a Unity Catalog catalog and files sit on a
    volume. In the local tests `catalog` is None, so `bronze.x` is a local
    Spark table and files sit in a temporary folder.
    """

    landing_root: str
    checkpoint_root: str
    catalog: str | None = None
    use_autoloader: bool = False
    schema_prefix: str = ""  # lets several local runs share one Spark session without sharing tables

    def table(self, name: str) -> str:
        name = f"{self.schema_prefix}{name}"
        return f"{self.catalog}.{name}" if self.catalog else name


def databricks_env(catalog: str, data: str) -> Env:
    """Sample files and real files must never share a catalog, so the two settings are checked against each other."""
    if (data == "sample") != ("sample" in catalog):
        raise ValueError(
            f"catalog '{catalog}' and data '{data}' do not go together. Use data 'sample' only with a catalog "
            "that has 'sample' in its name (onboarding_sample), and data 'real' with any other catalog (onboarding)."
        )
    return Env(
        landing_root=f"/Volumes/{catalog}/landing/raw",
        checkpoint_root=f"/Volumes/{catalog}/landing/checkpoints",
        catalog=catalog,
        use_autoloader=True,
    )


def load_contracts(folder: pathlib.Path | None = None) -> dict[str, dict]:
    loaded = contracts.load_all(folder or CONTRACTS)
    problems = {name: contracts.validate(c) for name, c in loaded.items()}
    bad = {name: errors for name, errors in problems.items() if errors}
    if bad:
        raise ValueError(f"contracts that cannot be onboarded: {bad}")
    return loaded
