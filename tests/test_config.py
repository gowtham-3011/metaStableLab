"""Every config file loads, and typos fail loudly."""

import pytest

from experiments.campaign import expand
from experiments.lab import (CONFIG_DIR, MITIGATIONS, deep_merge, load_scenario, load_yaml, resolve_system,
                             trigger_window)


def test_all_mitigation_profiles_resolve():
    for path in (CONFIG_DIR / "mitigations").glob("*.yaml"):
        cfg = resolve_system(path.stem if path.stem != "none" else None)
        assert set(cfg["mitigations"]) == set(MITIGATIONS)


def test_each_single_mitigation_profile_flips_exactly_one_flag():
    for name in MITIGATIONS:
        flags = resolve_system(name)["mitigations"]
        assert [k for k, v in flags.items() if v] == [name]


def test_all_scenarios_load_and_have_a_trigger():
    for path in (CONFIG_DIR / "scenarios").glob("*.yaml"):
        sc = load_scenario(path.stem)
        if sc["name"] != "steady":
            start, end = trigger_window(sc)
            assert sc["warmup_s"] < start <= end < sc["duration_s"] - 35, sc["name"]


def test_deep_merge_rejects_unknown_keys():
    with pytest.raises(KeyError):
        deep_merge({"a": {"b": 1}}, {"a": {"typo": 2}})


def test_deep_merge_overrides_nested_values():
    assert deep_merge({"a": {"b": 1, "c": 2}}, {"a": {"b": 5}}) == {"a": {"b": 5, "c": 2}}


def test_campaign_files_expand():
    for path in (CONFIG_DIR / "experiments").glob("*.yaml"):
        specs = expand(load_yaml(path))
        assert specs, path.name
        ids = [s.run_id for s in specs]
        assert len(ids) == len(set(ids)), f"duplicate run ids in {path.name}"
        for s in specs:
            s.resolve()  # every variant must produce a valid config
