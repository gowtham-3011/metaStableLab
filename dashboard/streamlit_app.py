"""Live dashboard for the Metastable Failure Lab.

    streamlit run dashboard/streamlit_app.py

Start the system first (python -m experiments.cluster up). The dashboard
drives the load generator in LIVE mode: pick a load, then trigger faults and
flip mitigations while you watch goodput, retries, queues and health.

It talks to the same control endpoints as the experiment runner. Do not use
it while an experiment campaign is running: both would fight over the load
generator and the configuration.
"""

from __future__ import annotations

import sys
import time
from collections import deque
from pathlib import Path

import pandas as pd
import requests
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from experiments.lab import MITIGATIONS, capacity_rps, resolve_system  # noqa: E402
from experiments.runner import Lab  # noqa: E402

# Validated palette (see analysis/plots.py); offered load is the grey reference.
GREY, BLUE, ORANGE, AQUA, VIOLET, MAGENTA, GREEN = (
    "#52514e", "#2a78d6", "#eb6834", "#1baf7a", "#4a3aa7", "#e87ba4", "#008300")
HISTORY_S = 180

st.set_page_config(page_title="Metastable Failure Lab", layout="wide")


@st.cache_resource
def lab() -> Lab:
    return Lab()


def state() -> dict:
    if "server" not in st.session_state:
        st.session_state.server = deque(maxlen=HISTORY_S)
        st.session_state.prev = None
        st.session_state.events = deque(maxlen=50)
    return st.session_state


def safe(fn, *args, **kwargs) -> bool:
    """Call a control endpoint; report failure in the UI instead of crashing."""
    try:
        fn(*args, **kwargs)
        return True
    except (requests.RequestException, RuntimeError, TimeoutError) as e:
        st.toast(f"Request failed: {e}", icon="⚠️")
        return False


def log_event(text: str) -> None:
    state().events.appendleft(f"{time.strftime('%H:%M:%S')}  {text}")


# ---------------------------------------------------------------- sidebar

def sidebar() -> None:
    L = lab()
    st.sidebar.header("Load")
    try:
        cap = capacity_rps(resolve_system())
    except Exception:  # noqa: BLE001 - capacity file optional
        cap = 300.0
    rate = st.sidebar.slider("Offered load (new requests/s)", 0, int(cap * 1.3), int(0.7 * cap), step=5,
                             help=f"Measured capacity: {cap:.0f} req/s. 70% is the lab's standard load.")
    c1, c2 = st.sidebar.columns(2)
    if c1.button("Start / retune", use_container_width=True):
        if safe(L.post, f"{L.ep.loadgen}/live", {"rate": rate}):
            log_event(f"live load {rate} req/s")
    if c2.button("Stop", use_container_width=True):
        safe(L.post, f"{L.ep.loadgen}/stop")
        log_event("load stopped")

    st.sidebar.header("Mitigations")
    flags = {m: st.sidebar.toggle(m.replace("_", " ").capitalize(), key=f"mit_{m}") for m in MITIGATIONS}
    if st.sidebar.button("Apply mitigations", type="primary", use_container_width=True):
        cfg = resolve_system(overrides=[{"mitigations": flags}])
        if safe(L.push_config, cfg):
            on = [k for k, v in flags.items() if v] or ["none"]
            log_event("mitigations: " + ", ".join(on))

    st.sidebar.header("System")
    if st.sidebar.button("Reset (flush queues, re-warm cache)", use_container_width=True):
        cfg = resolve_system(overrides=[{"mitigations": flags}])
        safe(L.post, f"{L.ep.loadgen}/stop")
        time.sleep(0.5)
        if safe(L.reset, cfg):
            log_event("system reset")


# ---------------------------------------------------------------- triggers

def triggers() -> None:
    L = lab()
    st.subheader("Triggers")
    c1, c2, c3, c4 = st.columns(4)
    with c1:
        mult = st.number_input("Spike multiplier", 1.1, 5.0, 2.0, 0.1)
        dur = st.number_input("Spike seconds", 1, 60, 10)
        if st.button("Traffic spike", use_container_width=True):
            if safe(L.post, f"{L.ep.loadgen}/spike", {"multiplier": mult, "duration_s": dur}):
                log_event(f"spike x{mult} for {dur}s")
    with c2:
        st.caption("Empties the cache: every request misses until it re-warms.")
        if st.button("Flush cache", use_container_width=True):
            if safe(L.post, f"{L.ep.faultproxy}/fault/cache_flush"):
                log_event("cache flushed")
    with c3:
        rep = st.selectbox("Replica", [1, 2, 3], index=0)
        down = st.number_input("Down for (s)", 1, 120, 15)
        if st.button("Kill replica", use_container_width=True):
            body = {"target": f"app-{rep}", "kind": "down", "duration_s": down}
            if safe(L.post, f"{L.ep.faultproxy}/fault", body):
                log_event(f"app-{rep} down for {down}s")
    with c4:
        factor = st.number_input("DB slowdown factor", 1.5, 50.0, 10.0, 0.5)
        sdur = st.number_input("Slow for (s)", 1, 120, 10)
        if st.button("Slow database", use_container_width=True):
            body = {"factor": factor, "duration_s": sdur}
            if safe(L.post, f"{L.ep.faultproxy}/fault/db_slowdown", body):
                log_event(f"DB x{factor} slower for {sdur}s")


# ---------------------------------------------------------------- live data

def poll_server() -> None:
    """Append one row of server-side rates/gauges to the history."""
    s = state()
    row = lab().scrape()
    if "ts" not in row:
        return
    prev, s.prev = s.prev, row
    if prev is None:
        return
    dt = max(1e-3, row["ts"] - prev["ts"])
    rate = lambda k: (row.get(k, 0) - prev.get(k, 0)) / dt  # noqa: E731
    apps = [k[: -len(".queue.len")] for k in row if k.startswith("app-") and k.endswith(".queue.len")]
    hits, misses = rate("cache.hits"), rate("cache.misses")
    s.server.append({
        "t": pd.Timestamp(row["ts"], unit="s"),
        "app queues": sum(row.get(f"{a}.queue.len", 0) for a in apps),
        "DB queue": row.get("db.queue.len", 0),
        "healthy replicas": row.get("gateway.healthy_active", 0),
        "replicas in pool": row.get("gateway.replicas_active", 0),
        "cache hit rate": hits / (hits + misses) if hits + misses > 0 else None,
    })


def client_stats() -> pd.DataFrame:
    since = int(time.time()) - HISTORY_S
    data = lab().get(f"{lab().ep.loadgen}/stats?since={since}", timeout=2)
    df = pd.DataFrame(data.get("seconds", []))
    if df.empty:
        return df
    df["t"] = pd.to_datetime(df["t"], unit="s")
    return df.set_index("t")


@st.fragment(run_every="1s")
def live() -> None:
    try:
        poll_server()
        cs = client_stats()
        status = lab().get(f"{lab().ep.loadgen}/status", timeout=2)
    except requests.RequestException as e:
        st.error(f"Cannot reach the lab services ({e}). Start them with `python -m experiments.cluster up`.")
        return
    srv = pd.DataFrame(list(state().server)).set_index("t") if state().server else pd.DataFrame()

    last = cs.iloc[-5:] if not cs.empty else None
    k = st.columns(6)
    if last is not None and last["offered"].sum() > 0:
        good_share = last["goodput"].sum() / last["offered"].sum()
        k[0].metric("Goodput (last 5 s)", f"{good_share:.0%}", help="Successes within the deadline / offered")
        k[1].metric("Offered load", f"{last['offered'].mean():.0f}/s")
        k[2].metric("Attempts per request", f"{last['attempts'].sum() / last['offered'].sum():.2f}")
        p99 = last["p99_ms"].replace(0, float("nan")).mean()
        k[3].metric("p99 latency", "—" if pd.isna(p99) else f"{p99:.0f} ms")
    else:
        k[0].metric("Goodput (last 5 s)", "—")
        k[1].metric("Offered load", "idle" if status.get("state") != "running" else "…")
    if not srv.empty:
        k[4].metric("Healthy replicas", f"{int(srv['healthy replicas'].iloc[-1])}/{int(srv['replicas in pool'].iloc[-1])}")
        hr = srv["cache hit rate"].dropna()
        k[5].metric("Cache hit rate", "—" if hr.empty else f"{hr.iloc[-1]:.0%}")

    c1, c2 = st.columns(2)
    if not cs.empty:
        with c1:
            st.caption("Requests per second: offered (grey), goodput (blue), attempts incl. retries (orange)")
            st.line_chart(cs[["offered", "goodput", "attempts"]], color=[GREY, BLUE, ORANGE], height=240)
        with c2:
            st.caption("Latency of successful requests (ms): p50 (aqua), p99 (violet)")
            lat = cs[["p50_ms", "p99_ms"]].replace(0, float("nan"))
            st.line_chart(lat, color=[AQUA, VIOLET], height=240)
    if not srv.empty:
        c3, c4 = st.columns(2)
        with c3:
            st.caption("Queued requests: app replicas (magenta), database (green)")
            st.line_chart(srv[["app queues", "DB queue"]], color=[MAGENTA, GREEN], height=200)
        with c4:
            st.caption("Replicas passing health checks (orange) vs in the pool (grey)")
            st.line_chart(srv[["replicas in pool", "healthy replicas"]], color=[GREY, ORANGE], height=200)
    st.caption(f"Load generator: {status.get('state', '?')}"
               + (f" · run {status.get('run_id')}" if status.get("run_id") else ""))


def main() -> None:
    st.title("Metastable Failure Lab")
    st.write("Set a load, trigger a fault, and watch whether the system comes back after the trigger ends. "
             "Then switch on mitigations and try again.")
    sidebar()
    triggers()
    live()
    with st.expander("Event log"):
        st.text("\n".join(state().events) or "no events yet")


main()
