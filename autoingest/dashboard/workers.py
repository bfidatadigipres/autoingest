import pandas as pd
import streamlit as st
from celery import Celery

from autoingest.dashboard.charts import worker_utilisation_bar
from autoingest.dashboard.config import (
    CELERY_BROKER_URL,
    CELERY_INSPECT_TIMEOUT,
    EXPECTED_CELERY_WORKERS,
    REFRESH_SECONDS,
)


def _worker_key(name: str) -> tuple[str, str]:
    prefix, _, host = name.partition("@")
    return prefix.strip().lower(), host.split(".")[0].strip().lower()


def _safe_error(exc: Exception) -> str:
    message = f"{type(exc).__name__}: {exc}"
    if CELERY_BROKER_URL in message:
        message = message.replace(CELERY_BROKER_URL, "[broker]")
    return message


def _format_uptime(seconds) -> str:
    if seconds is None:
        return "—"
    try:
        seconds = int(seconds)
    except (TypeError, ValueError):
        return "—"
    days, rem = divmod(seconds, 86400)
    hours, rem = divmod(rem, 3600)
    minutes, _ = divmod(rem, 60)
    if days:
        return f"{days}d {hours}h"
    if hours:
        return f"{hours}h {minutes}m"
    return f"{minutes}m"


def _total_tasks(stats: dict | None) -> int | None:
    if not stats:
        return None
    total = stats.get("total")
    if isinstance(total, dict):
        return sum(int(value) for value in total.values())
    if isinstance(total, (int, float)):
        return int(total)
    return None


def _utilisation(active: int, concurrency) -> str:
    if not concurrency:
        return "—"
    return f"{active / concurrency * 100:.0f}%"


@st.cache_data(ttl=REFRESH_SECONDS, show_spinner=False)
def fetch_snapshot():
    try:
        app = Celery("autoingest-dashboard", broker=CELERY_BROKER_URL)
        inspect = app.control.inspect(timeout=CELERY_INSPECT_TIMEOUT)
        ping = inspect.ping() or {}
        snapshot = {
            "ping": ping,
            "active": {},
            "reserved": {},
            "stats": {},
            "active_queues": {},
            "error": None,
            "checked_at": pd.Timestamp.now().strftime("%H:%M:%S"),
        }
        if not ping:
            return snapshot

        inspect.destination = list(ping)
        snapshot["active"] = inspect.active() or {}
        snapshot["reserved"] = inspect.reserved() or {}
        snapshot["stats"] = inspect.stats() or {}
        snapshot["active_queues"] = inspect.active_queues() or {}
        return snapshot
    except Exception as exc:  # noqa: BLE001
        return {
            "ping": {},
            "active": {},
            "reserved": {},
            "stats": {},
            "active_queues": {},
            "error": _safe_error(exc),
            "checked_at": pd.Timestamp.now().strftime("%H:%M:%S"),
        }


def _build_rows(snapshot: dict) -> list[dict]:
    ping = snapshot.get("ping") or {}
    active = snapshot.get("active") or {}
    reserved = snapshot.get("reserved") or {}
    stats = snapshot.get("stats") or {}
    active_queues = snapshot.get("active_queues") or {}

    live_names = (
        set(ping) | set(active) | set(reserved) | set(stats) | set(active_queues)
    )
    matched = set()
    rows = []

    for expected in EXPECTED_CELERY_WORKERS:
        expected_key = _worker_key(expected["name"])
        live_name = None
        for candidate in live_names:
            if candidate in matched:
                continue
            if _worker_key(candidate) == expected_key:
                live_name = candidate
                matched.add(candidate)
                break

        worker_stats = stats.get(live_name, {}) if live_name else {}
        pool = worker_stats.get("pool") or {}
        concurrency = pool.get("max-concurrency") or expected.get("concurrency")
        active_count = len(active.get(live_name, [])) if live_name else 0
        reserved_count = len(reserved.get(live_name, [])) if live_name else 0

        queues = [
            queue.get("name")
            for queue in active_queues.get(live_name, [])
            if isinstance(queue, dict) and queue.get("name")
        ]
        if not queues:
            queues = expected["queues"]

        rows.append(
            {
                "worker": expected["name"],
                "role": expected["role"],
                "queues": ", ".join(queues),
                "online": live_name in ping if live_name else False,
                "status": "Online" if live_name in ping else "Offline",
                "active": active_count,
                "reserved": reserved_count,
                "concurrency": concurrency,
                "uptime_sec": worker_stats.get("uptime"),
                "total_tasks": _total_tasks(worker_stats),
            }
        )

    for live_name in sorted(live_names - matched):
        worker_stats = stats.get(live_name, {})
        pool = worker_stats.get("pool") or {}
        queues = [
            queue.get("name")
            for queue in active_queues.get(live_name, [])
            if isinstance(queue, dict) and queue.get("name")
        ]
        rows.append(
            {
                "worker": live_name,
                "role": "Unrecognised",
                "queues": ", ".join(queues) if queues else "—",
                "online": True,
                "status": "Online",
                "active": len(active.get(live_name, [])),
                "reserved": len(reserved.get(live_name, [])),
                "concurrency": pool.get("max-concurrency"),
                "uptime_sec": worker_stats.get("uptime"),
                "total_tasks": _total_tasks(worker_stats),
            }
        )

    return rows


def render():
    snapshot = fetch_snapshot()
    rows = _build_rows(snapshot)

    st.caption(
        f"Live Celery worker status. Last checked: {snapshot.get('checked_at', '—')}."
    )

    if snapshot.get("error"):
        st.error(f"Unable to query the Celery broker: {snapshot['error']}")
    elif not snapshot.get("ping"):
        st.warning("No Celery workers responded to ping.")

    online_rows = [row for row in rows if row["online"]]
    online_expected = sum(1 for row in online_rows if row["role"] != "Unrecognised")
    total_active = sum(row["active"] for row in rows)
    total_reserved = sum(row["reserved"] for row in rows)
    online_capacity = sum(
        row["concurrency"] for row in online_rows if row["concurrency"] is not None
    )
    total_tasks = sum(
        row["total_tasks"] for row in online_rows if row["total_tasks"] is not None
    )
    utilisation = (
        f"{total_active / online_capacity * 100:.0f}%" if online_capacity else "—"
    )

    c1, c2, c3, c4, c5, c6 = st.columns(6)
    c1.metric(
        "Workers online",
        f"{online_expected}/{len(EXPECTED_CELERY_WORKERS)}",
    )
    c2.metric("Active tasks", total_active)
    c3.metric("Reserved", total_reserved)
    c4.metric("Online capacity", online_capacity if online_capacity else "—")
    c5.metric("Utilisation", utilisation)
    c6.metric("Tasks since start", f"{total_tasks:,}")

    if online_rows:
        st.plotly_chart(worker_utilisation_bar(rows), width="stretch")

    table = pd.DataFrame(
        [
            {
                "Worker": row["worker"],
                "Role": row["role"],
                "Queues": row["queues"],
                "Status": row["status"],
                "Active": row["active"],
                "Reserved": row["reserved"],
                "Concurrency": (
                    row["concurrency"] if row["concurrency"] is not None else "—"
                ),
                "Utilisation": _utilisation(row["active"], row["concurrency"]),
                "Uptime": _format_uptime(row["uptime_sec"]),
                "Tasks since start": (
                    f"{row['total_tasks']:,}" if row["total_tasks"] is not None else "—"
                ),
            }
            for row in rows
        ]
    )

    st.subheader("Worker Status")
    st.dataframe(table, width="stretch", hide_index=True)
    st.caption(
        "'Tasks since start' is the Celery worker counter since that worker "
        "process started; it is not a calendar-day total."
    )

    if st.button("Force refresh", key="refresh_workers"):
        fetch_snapshot.clear()
        st.rerun()
