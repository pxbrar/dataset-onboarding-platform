"""Contracts: what makes one valid, and which changes need a new version number."""
import copy

import pytest

from onboard import config, contract


def test_every_contract_in_the_repository_is_valid(contracts):
    assert sorted(contracts) == ["edgar_daily_index", "edgar_filing_events", "sec_company_tickers", "treasury_yield_curve"]
    for name, loaded in contracts.items():
        assert contract.validate(loaded, f"{name}.yml") == []


@pytest.mark.parametrize("damage, expected", [
    (lambda c: c.pop("owner"), "owner is missing"),
    (lambda c: c.update(version=0), "version must be a whole number"),
    (lambda c: c.update(write="merge"), "write must be one of"),
    (lambda c: c["columns"][0].update(type="money"), "type 'money' is not supported"),
    (lambda c: c["columns"][0].pop("description"), "description is missing"),
    (lambda c: c["columns"].append(dict(c["columns"][1])), "used more than once"),
    (lambda c: c.update(keys=["nope"]), "key 'nope' is not a column"),
    (lambda c: c["columns"][0].update(required=False), "must be required"),
    (lambda c: c.update(keys=[]), "needs keys"),
    (lambda c: c["source"].update(format="xml"), "source.format must be one of"),
    (lambda c: c.update(rules=[{"name": "x"}]), "needs a name and a condition"),
    (lambda c: c["columns"][1].update(type="string"), "min and max only apply to numbers"),
])
def test_a_damaged_contract_says_what_is_wrong(contracts, damage, expected):
    damaged = copy.deepcopy(contracts["treasury_yield_curve"])
    damage(damaged)
    assert any(expected in problem for problem in contract.validate(damaged)), contract.validate(damaged)


def changed(contracts, change):
    old = contracts["treasury_yield_curve"]
    new = copy.deepcopy(old)
    change(new)
    return old, new


def test_adding_a_column_or_a_rule_does_not_need_a_new_version(contracts):
    old, new = changed(contracts, lambda c: (
        c["columns"].append({"name": "yield_50y", "from": "50 Yr", "type": "double", "description": "50-year par yield."}),
        c["rules"].append({"name": "ten_year_positive", "condition": "yield_10y > 0", "severity": "warn"}),
    ))
    assert [(c["kind"], c["breaking"]) for c in contract.compare(old, new)] == [("column_added", False), ("rules_changed", False)]
    assert contract.review(old, new) == []


@pytest.mark.parametrize("change, kind", [
    (lambda c: c["columns"].pop(3), "column_removed"),
    (lambda c: c["columns"][1].update(type="string", min=None) or c["columns"][1].pop("min") or c["columns"][1].pop("max"), "type_changed"),
    (lambda c: c["columns"][12].update(required=False), "no_longer_required"),
    (lambda c: c.update(write="append"), "write_mode_changed"),
])
def test_a_breaking_change_is_refused_until_the_version_goes_up(contracts, change, kind):
    old, new = changed(contracts, change)
    assert kind in [c["kind"] for c in contract.compare(old, new) if c["breaking"]]
    assert any("breaking change without a new version number" in p for p in contract.review(old, new))
    new["version"] = old["version"] + 1
    assert contract.review(old, new) == []


def test_a_version_cannot_go_down_and_a_dataset_cannot_be_renamed(contracts):
    old, new = changed(contracts, lambda c: c.update(version=1))
    assert any("version went down" in p for p in contract.review(old, new))
    old, new = changed(contracts, lambda c: c.update(dataset="yields"))
    assert any("onboard it as a new dataset" in p for p in contract.review(old, new))


def test_a_new_contract_only_has_to_be_valid(contracts):
    assert contract.review(None, contracts["edgar_daily_index"]) == []


def test_loading_refuses_a_folder_with_an_invalid_contract(tmp_path):
    (tmp_path / "broken.yml").write_text("dataset: broken\nversion: 1\n")
    with pytest.raises(ValueError, match="cannot be onboarded"):
        config.load_contracts(tmp_path)
