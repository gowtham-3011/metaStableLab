"""Start and stop the multi-service system.

Two interchangeable backends:

* ``docker`` (default): ``docker compose`` with per-container CPU and memory
  limits. This is the configuration used for headline results.
* ``local``: the same Go binaries as plain local processes on 127.0.0.1.
  This is the fallback when Docker is not available. It needs a Go
  toolchain to build the binaries (or prebuilt binaries in ``bin/``).

Both backends expose the same ports (configs/deployment.yaml), so the
runner and the dashboard do not care which one is running.

Usage::

    python -m experiments.cluster up   [--backend docker|local]
    python -m experiments.cluster down [--backend docker|local]
    python -m experiments.cluster status
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

import requests

from experiments.lab import CONFIG_DIR, REPO_ROOT, RESULTS_DIR, Endpoints, load_yaml

log = logging.getLogger("cluster")

SERVICES = ("loadgen", "gateway", "app", "cache", "db", "faultproxy")
BIN_DIR = REPO_ROOT / "bin"
LOG_DIR = RESULTS_DIR / "logs"
PID_FILE = LOG_DIR / "local_pids.json"
EXE = ".exe" if os.name == "nt" else ""


def health_urls(ep: Endpoints) -> dict[str, str]:
    urls = {"loadgen": ep.loadgen, "gateway": ep.gateway, "cache": ep.cache,
            "db": ep.db, "faultproxy": ep.faultproxy}
    urls.update(dict(zip(ep.app_names(), ep.apps)))
    return {name: f"{u}/health" for name, u in urls.items()}


def wait_healthy(timeout_s: float = 90.0) -> None:
    """Block until every service answers /health, or raise with the laggards."""
    pending = health_urls(Endpoints.load())
    deadline = time.monotonic() + timeout_s
    while pending and time.monotonic() < deadline:
        for name, url in list(pending.items()):
            try:
                if requests.get(url, timeout=1).status_code == 200:
                    pending.pop(name)
            except requests.RequestException:
                pass
        if pending:
            time.sleep(0.5)
    if pending:
        raise RuntimeError(f"services not healthy after {timeout_s:.0f}s: {sorted(pending)}. "
                           f"Check logs (docker compose logs, or {LOG_DIR}).")
    log.info("all services healthy")


# --------------------------------------------------------------------------
# Local processes
# --------------------------------------------------------------------------

def build_binaries(force: bool = False) -> None:
    """Compile the Go services into bin/ (skipped if already built)."""
    missing = [s for s in SERVICES if not (BIN_DIR / f"{s}{EXE}").exists()]
    if not force and not missing:
        return
    go = shutil.which("go")
    if go is None:
        raise RuntimeError("Go toolchain not found; it is needed to build bin/. Install Go 1.24+ "
                           "(https://go.dev/dl) or use --backend docker.")
    BIN_DIR.mkdir(exist_ok=True)
    for svc in SERVICES:
        log.info("building %s", svc)
        subprocess.run([go, "build", "-o", str(BIN_DIR / f"{svc}{EXE}"), f"./{svc}"],
                       cwd=REPO_ROOT / "services", check=True)


def local_commands(config_path: Path) -> dict[str, list[str]]:
    """Command line for every local process, derived from deployment.yaml."""
    dep = load_yaml(CONFIG_DIR / "deployment.yaml")
    h, p = dep["host"], dep["ports"]
    b = lambda s: str(BIN_DIR / f"{s}{EXE}")  # noqa: E731
    cfg = ["--config", str(config_path)]
    # Bind to 127.0.0.1 (not all interfaces): nothing needs to be reachable
    # from outside, and on Windows it avoids a firewall prompt per service.
    addr = lambda port: f"{h}:{port}"  # noqa: E731
    replicas = ",".join(f"app-{i + 1}=http://{h}:{ap}" for i, ap in enumerate(p["apps"]))
    cmds = {
        "db": [b("db"), "--addr", addr(p["db"]), *cfg],
        "cache": [b("cache"), "--addr", addr(p["cache"]), *cfg],
        "faultproxy": [b("faultproxy"), "--control", addr(p["faultproxy"]),
                       "--routes", f"db={addr(p['faultproxy_db'])}=http://{h}:{p['db']}",
                       "--replicas", replicas, "--cache", f"http://{h}:{p['cache']}"],
        "gateway": [b("gateway"), "--addr", addr(p["gateway"]), *cfg, "--upstreams", replicas],
        "loadgen": [b("loadgen"), "--addr", addr(p["loadgen"]), *cfg,
                    "--target", f"http://{h}:{p['gateway']}", "--results", str(RESULTS_DIR)],
    }
    for i, port in enumerate(p["apps"]):
        cmds[f"app-{i + 1}"] = [b("app"), "--name", f"app-{i + 1}", "--addr", addr(port), *cfg,
                                "--cache", f"http://{h}:{p['cache']}",
                                "--db", f"http://{h}:{p['faultproxy_db']}"]
    return cmds


def local_up(rebuild: bool = False) -> None:
    if PID_FILE.exists():
        raise RuntimeError(f"{PID_FILE} exists: local cluster already running? Run 'down' first.")
    build_binaries(force=rebuild)
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    # Own process group, so a Ctrl+C in this terminal does not kill the lab.
    flags = subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
    procs: dict[str, subprocess.Popen] = {}
    for name, cmd in local_commands(CONFIG_DIR / "system.yaml").items():
        logf = (LOG_DIR / f"{name}.log").open("w", encoding="utf-8")
        procs[name] = subprocess.Popen(cmd, cwd=REPO_ROOT, stdout=logf, stderr=subprocess.STDOUT,
                                       creationflags=flags, start_new_session=os.name != "nt")
        log.info("started %s (pid %d)", name, procs[name].pid)
    PID_FILE.write_text(json.dumps({n: p.pid for n, p in procs.items()}, indent=2))
    time.sleep(1.0)
    dead = [n for n, p in procs.items() if p.poll() is not None]
    if dead:
        local_down()
        tails = {n: (LOG_DIR / f"{n}.log").read_text(encoding="utf-8").strip().splitlines()[-1:] for n in dead}
        raise RuntimeError(f"services exited at startup: {tails}. A port in configs/deployment.yaml "
                           f"may already be in use by another program.")
    wait_healthy()


def local_down() -> None:
    if not PID_FILE.exists():
        log.info("no local cluster running")
        return
    for name, pid in json.loads(PID_FILE.read_text()).items():
        try:
            os.kill(pid, signal.SIGTERM)
            log.info("stopped %s (pid %d)", name, pid)
        except OSError:
            pass
    PID_FILE.unlink()


# --------------------------------------------------------------------------
# Docker Compose
# --------------------------------------------------------------------------

def docker_up(rebuild: bool = False) -> None:
    cmd = ["docker", "compose", "up", "-d"]
    if rebuild:
        cmd.append("--build")
    subprocess.run(cmd, cwd=REPO_ROOT, check=True)
    wait_healthy()


def docker_down() -> None:
    subprocess.run(["docker", "compose", "down"], cwd=REPO_ROOT, check=True)


def up(backend: str, rebuild: bool = False) -> None:
    (docker_up if backend == "docker" else local_up)(rebuild)


def down(backend: str) -> None:
    (docker_down if backend == "docker" else local_down)()


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("action", choices=["up", "down", "status"])
    ap.add_argument("--backend", choices=["docker", "local"], default="docker")
    ap.add_argument("--rebuild", action="store_true", help="rebuild images/binaries first")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    if args.action == "up":
        up(args.backend, args.rebuild)
    elif args.action == "down":
        down(args.backend)
    else:
        wait_healthy(timeout_s=3)
    return 0


if __name__ == "__main__":
    sys.exit(main())
