"""Shared configuration utilities for experiments, simulator and model.

Every result in this lab is produced from YAML: ``configs/system.yaml`` (the
baseline system) plus a mitigation overlay plus a scenario. This module
resolves those into one dictionary so that the real system, the simulator
and the analytical model are guaranteed to see the same parameters.
"""

from __future__ import annotations

import copy
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Mapping

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
CONFIG_DIR = REPO_ROOT / "configs"
RESULTS_DIR = REPO_ROOT / "results"

# Top-level keys the Go services understand (everything else, e.g. the
# scenario block, is stripped before a config is pushed to them).
SYSTEM_KEYS = ("seed", "keys", "client", "gateway", "app", "cache", "db",
               "mitigations", "policies", "sim")

MITIGATIONS = ("deadline_propagation", "backoff_jitter", "retry_budget",
               "load_shedding", "circuit_breaker", "single_flight")


def load_yaml(path: Path | str) -> dict[str, Any]:
    """Load a YAML file into a dict, with a helpful error if it is missing."""
    p = Path(path)
    if not p.is_absolute() and not p.exists():
        p = REPO_ROOT / p
    if not p.exists():
        raise FileNotFoundError(f"config file not found: {path} (looked in {p})")
    with p.open(encoding="utf-8") as fh:
        data = yaml.safe_load(fh) or {}
    if not isinstance(data, dict):
        raise ValueError(f"{p}: expected a mapping at the top level")
    return data


def deep_merge(base: Mapping[str, Any], overlay: Mapping[str, Any]) -> dict[str, Any]:
    """Return ``base`` with ``overlay`` merged in recursively (overlay wins).

    Unknown keys in the overlay are an error: a typo such as
    ``retry_budgt: true`` would otherwise silently test the baseline.
    """
    out = copy.deepcopy(dict(base))
    for key, val in overlay.items():
        if key not in out:
            raise KeyError(f"unknown config key {key!r} (valid: {sorted(out)})")
        if isinstance(val, Mapping) and isinstance(out[key], Mapping):
            out[key] = deep_merge(out[key], val)
        else:
            out[key] = copy.deepcopy(val)
    return out


def mitigation_overlay(path_or_name: str | Path) -> dict[str, Any]:
    """Load a mitigation profile by name (``retry_budget``) or path."""
    p = Path(path_or_name)
    if p.suffix != ".yaml":
        p = CONFIG_DIR / "mitigations" / f"{path_or_name}.yaml"
    data = load_yaml(p)
    data.pop("description", None)
    data.pop("name", None)
    return data


def resolve_system(mitigation: str | Path | None = None,
                   overrides: Iterable[Mapping[str, Any]] = (),
                   seed: int | None = None) -> dict[str, Any]:
    """Build the full system config: baseline + mitigation + overrides."""
    cfg = load_yaml(CONFIG_DIR / "system.yaml")
    if mitigation:
        cfg = deep_merge(cfg, mitigation_overlay(mitigation))
    for ov in overrides:
        cfg = deep_merge(cfg, ov)
    if seed is not None:
        cfg["seed"] = int(seed)
    return cfg


def load_scenario(name_or_path: str | Path) -> dict[str, Any]:
    """Load a scenario by name (``spike``) or path and validate its events."""
    p = Path(name_or_path)
    if p.suffix != ".yaml":
        p = CONFIG_DIR / "scenarios" / f"{name_or_path}.yaml"
    sc = load_yaml(p)
    for field in ("name", "duration_s", "warmup_s", "base_load"):
        if field not in sc:
            raise ValueError(f"scenario {p.name}: missing required field {field!r}")
    for ev in sc.get("events", []):
        if ev.get("kind") not in EVENT_KINDS:
            raise ValueError(f"scenario {p.name}: unknown event kind {ev.get('kind')!r}; "
                             f"valid: {sorted(EVENT_KINDS)}")
    return sc


# Event kinds a scenario may contain. "Trigger" events define the trigger
# window; operator actions (scale_out) do not.
TRIGGER_EVENTS = {"spike", "cache_flush", "replica_down", "db_slowdown", "db_latency"}
EVENT_KINDS = TRIGGER_EVENTS | {"scale_out"}


def trigger_window(scenario: Mapping[str, Any]) -> tuple[float, float] | None:
    """Return (start_s, end_s) spanning all trigger events, or None.

    A cache flush is instantaneous, so its window is [at, at] and the
    "trigger has ended" the moment it happens.
    """
    evs = [e for e in scenario.get("events", []) if e["kind"] in TRIGGER_EVENTS]
    if not evs:
        return None
    start = min(float(e["at_s"]) for e in evs)
    end = max(float(e["at_s"]) + float(e.get("duration_s", 0.0)) for e in evs)
    return start, end


def capacity_rps(system: Mapping[str, Any]) -> float:
    """System capacity in user requests/s used to size the base load.

    Uses the capacity MEASURED by ``experiments.find_capacity`` if present
    (configs/capacity.yaml); otherwise falls back to the analytical estimate
    from the fluid model. Measuring is preferred: the model ignores
    overheads such as the proxy hop and cache round trips.
    """
    measured = CONFIG_DIR / "capacity.yaml"
    if measured.exists():
        data = load_yaml(measured)
        if "capacity_rps" in data:
            return float(data["capacity_rps"])
    from model.fluid import SystemParams  # local import: avoid a cycle
    return SystemParams.from_config(system).capacity


def base_rate(scenario: Mapping[str, Any], system: Mapping[str, Any]) -> float:
    """Base arrival rate (req/s) for a scenario: base_load x capacity."""
    return float(scenario["base_load"]) * capacity_rps(system)


def service_config(cfg: Mapping[str, Any]) -> dict[str, Any]:
    """The subset of a resolved config that the Go services accept."""
    return {k: copy.deepcopy(cfg[k]) for k in SYSTEM_KEYS if k in cfg}


@dataclass(frozen=True)
class Endpoints:
    """Host-side URLs of every service (see configs/deployment.yaml)."""

    loadgen: str
    gateway: str
    cache: str
    db: str
    faultproxy: str
    apps: tuple[str, ...]

    @classmethod
    def load(cls) -> "Endpoints":
        dep = load_yaml(CONFIG_DIR / "deployment.yaml")
        host, ports = dep["host"], dep["ports"]
        url = lambda p: f"http://{host}:{p}"  # noqa: E731
        return cls(loadgen=url(ports["loadgen"]), gateway=url(ports["gateway"]),
                   cache=url(ports["cache"]), db=url(ports["db"]),
                   faultproxy=url(ports["faultproxy"]),
                   apps=tuple(url(p) for p in ports["apps"]))

    def app_names(self) -> list[str]:
        return [f"app-{i + 1}" for i in range(len(self.apps))]
