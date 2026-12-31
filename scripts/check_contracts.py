"""Review every contract against an earlier commit. Run by CI on each pull request.

    python scripts/check_contracts.py --base origin/main

Fails when a contract is invalid, when a change that would break a consumer
does not come with a new version number, or when a version number goes down.
"""
from __future__ import annotations

import argparse
import pathlib
import subprocess
import sys

import yaml

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from onboard import contract  # noqa: E402


def at_commit(base: str, relative_path: str) -> str | None:
    """The file's text at `base`, or None if it did not exist there."""
    shown = subprocess.run(["git", "show", f"{base}:{relative_path}"], cwd=ROOT, capture_output=True, text=True)
    return shown.stdout if shown.returncode == 0 else None


def review_all(base: str | None, read_base=at_commit, folder: pathlib.Path | None = None) -> dict[str, list[str]]:
    """{file name: problems} for every contract that has any."""
    problems = {}
    for path in sorted((folder or ROOT / "contracts").glob("*.yml")):
        new = contract.load(path)
        found = contract.validate(new, path.name)
        if base:
            old_text = read_base(base, f"contracts/{path.name}")
            if old_text is not None:
                old = yaml.safe_load(old_text)
                found = [p for p in contract.review(old, new) if p not in found] + found
        if found:
            problems[path.name] = found
    return problems


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--base", help="commit or branch to compare with, for example origin/main")
    args = parser.parse_args(argv)
    problems = review_all(args.base)
    for name, found in problems.items():
        for problem in found:
            print(f"{name}: {problem}")
    if not problems:
        print("contracts: all valid" + (f", no unversioned breaking change since {args.base}" if args.base else ""))
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
