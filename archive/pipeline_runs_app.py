"""Streamlit runner and live viewer for pipeline stage runs."""

from __future__ import annotations

import os
import queue
import subprocess
import sys
import threading
import time
from pathlib import Path

import duckdb
import pandas as pd
import streamlit as st
import yaml


PROJECT_DIR = Path(__file__).resolve().parent
SETTINGS_PATH = PROJECT_DIR / "config" / "settings.yaml"
RUNNER_PATH = PROJECT_DIR / "run_pipeline_test.py"
RETAILERS = ("Othaim", "Tamimi", "Panda", "Lulu")
MONTHS = (
    "January", "February", "March", "April", "May", "June",
    "July", "August", "September", "October", "November", "December",
)
_DUCKDB_ACCESS_LOCK = threading.Lock()
_PIPELINE_STATE_LOCK = threading.Lock()
_ACTIVE_PIPELINE_PROCESS: subprocess.Popen | None = None


def pipeline_is_running() -> bool:
    """Return whether a dashboard-launched pipeline process is still active."""
    global _ACTIVE_PIPELINE_PROCESS
    with _PIPELINE_STATE_LOCK:
        if _ACTIVE_PIPELINE_PROCESS is None:
            return False
        if _ACTIVE_PIPELINE_PROCESS.poll() is None:
            return True
        _ACTIVE_PIPELINE_PROCESS = None
        return False


def get_database_path() -> Path:
    with SETTINGS_PATH.open(encoding="utf-8") as settings_file:
        settings = yaml.safe_load(settings_file)

    configured_path = Path(settings["duckdb"]["path"]).expanduser()
    if not configured_path.is_absolute():
        configured_path = PROJECT_DIR / configured_path
    return configured_path


def load_pipeline_runs(database_path: Path) -> pd.DataFrame:
    if not database_path.is_file():
        return pd.DataFrame()

    with duckdb.connect(str(database_path), read_only=True) as connection:
        table_exists = connection.execute(
            """
            SELECT COUNT(*)
            FROM information_schema.tables
            WHERE table_name = 'pipeline_runs'
            """
        ).fetchone()[0]
        if not table_exists:
            return pd.DataFrame()

        return connection.execute(
            """
            SELECT
                run_id,
                p_id,
                retailer,
                year,
                month,
                stage,
                status,
                dbt_model_name,
                dbt_invocation_id,
                started_at,
                completed_at,
                CASE
                    WHEN status = 'running'
                    THEN date_diff('microsecond', started_at, CURRENT_TIMESTAMP) / 1000000.0
                    ELSE duration_seconds
                END AS duration_seconds,
                source_file_name,
                error_message
            FROM pipeline_runs
            WHERE status <> 'skipped'
            ORDER BY started_at DESC, run_id DESC
            LIMIT 500
            """
        ).df()


def pipeline_status_signature(runs: pd.DataFrame) -> tuple:
    """Ignore changing duration values; detect stage and status changes only."""
    columns = [
        "run_id", "p_id", "retailer", "year", "month", "stage", "status",
        "completed_at", "error_message",
    ]
    if runs.empty:
        return ()
    return tuple(
        tuple("" if pd.isna(value) else str(value) for value in row)
        for row in runs[columns].itertuples(index=False, name=None)
    )


def forward_runner_output_to_server(
    process: subprocess.Popen,
    output_queue: queue.Queue,
) -> None:
    """Forward child output to the server terminal and the live UI queue."""
    assert process.stdout is not None
    for line in process.stdout:
        print(line, end="", flush=True)
        output_queue.put(line.rstrip())
    process.wait()


def start_pipeline(retailer: str, year: int, month: str) -> None:
    global _ACTIVE_PIPELINE_PROCESS
    output_queue: queue.Queue = queue.Queue()
    environment = os.environ.copy()
    environment["PYTHONIOENCODING"] = "utf-8"
    environment["PYTHONUNBUFFERED"] = "1"
    command = [
        sys.executable,
        "-u",
        str(RUNNER_PATH),
        "--retailer", retailer,
        "--year", str(year),
        "--month", month,
    ]
    # Do not start the writer while this dashboard is opening a history read.
    with _DUCKDB_ACCESS_LOCK:
        if pipeline_is_running():
            raise RuntimeError("A pipeline run is already active in this dashboard.")
        process = subprocess.Popen(
            command,
            cwd=PROJECT_DIR,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
            bufsize=1,
            env=environment,
        )
        with _PIPELINE_STATE_LOCK:
            _ACTIVE_PIPELINE_PROCESS = process

    st.session_state.pipeline_process = process
    st.session_state.pipeline_output_queue = output_queue
    st.session_state.pipeline_output_lines = []
    st.session_state.pipeline_runner_status = "running"
    st.session_state.pipeline_runner_return_code = None
    threading.Thread(
        target=forward_runner_output_to_server,
        args=(process, output_queue),
        daemon=True,
    ).start()


st.set_page_config(page_title="Pipeline Runs", layout="wide")
st.title("Halwani Pipeline")

with st.form("pipeline_run_form"):
    controls = st.columns(3)
    selected_retailer = controls[0].selectbox("Retailer", RETAILERS)
    selected_year = controls[1].number_input(
        "Year", min_value=2000, max_value=2100, value=2026, step=1
    )
    selected_month = controls[2].selectbox("Month", MONTHS)
    start_clicked = st.form_submit_button("Run pipeline")

if start_clicked:
    current_process = st.session_state.get("pipeline_process")
    if current_process is not None and current_process.poll() is None:
        st.warning("A pipeline run is already in progress in this session.")
    else:
        try:
            start_pipeline(selected_retailer, int(selected_year), selected_month)
            st.success(
                f"Started {selected_retailer} {selected_year} - {selected_month}."
            )
        except Exception as exc:
            st.error(f"Could not start the pipeline: {type(exc).__name__}: {exc}")


@st.fragment(run_every=1)
def show_pipeline_runner_status() -> None:
    output_queue = st.session_state.get("pipeline_output_queue")
    if output_queue is not None:
        while True:
            try:
                line = output_queue.get_nowait()
            except queue.Empty:
                break
            st.session_state.pipeline_output_lines.append(line)

    status = st.session_state.get("pipeline_runner_status")
    process = st.session_state.get("pipeline_process")
    if status == "running" and process is not None:
        return_code = process.poll()
        if return_code is not None:
            st.session_state.pipeline_runner_return_code = return_code
            status = "success" if return_code == 0 else "failed"
            st.session_state.pipeline_runner_status = status

    if status == "running":
        st.info(
            "Pipeline is running. Saved stage statuses appear in the run history "
            "when DuckDB is available."
        )
    elif status == "success":
        st.success("Pipeline completed successfully.")
    elif status == "failed":
        st.error(
            "Pipeline failed. Check the run history for the failed stage and error message."
        )
    else:
        st.caption("Start a run to see its status here.")

    output_lines = st.session_state.get("pipeline_output_lines", [])
    if output_lines:
        st.code("\n".join(output_lines[-200:]), language="text")


@st.fragment(run_every=0.1)
def show_pipeline_runs() -> None:
    db_path = get_database_path()
    st.caption(f"Recent saved stage statuses · Database: `{db_path}` ·")

    if st.button("Refresh history"):
        st.session_state.pipeline_history_last_poll = 0.0

    now = time.monotonic()
    last_poll = st.session_state.get("pipeline_history_last_poll", 0.0)
    if now - last_poll >= 1:
        st.session_state.pipeline_history_last_poll = now
        with _DUCKDB_ACCESS_LOCK:
            if pipeline_is_running():
                st.session_state.pipeline_history_error = (
                    "History refresh paused while the pipeline is using DuckDB; "
                    "the last successful results remain visible."
                )
            else:
                try:
                    fresh_runs = load_pipeline_runs(db_path)
                    fresh_signature = pipeline_status_signature(fresh_runs)
                    old_signature = st.session_state.get("pipeline_history_signature")
                    if old_signature != fresh_signature:
                        st.session_state.pipeline_history_runs = fresh_runs
                        st.session_state.pipeline_history_signature = fresh_signature
                    st.session_state.pipeline_history_error = None
                except Exception as exc:
                    error_text = str(exc).casefold()
                    is_locked = any(
                        marker in error_text
                        for marker in (
                            "used by another process", "lock", "cannot open file", "being used"
                        )
                    )
                    st.session_state.pipeline_history_error = (
                        "Database busy; showing the last successful results and retrying."
                        if is_locked
                        else f"Could not refresh run history: {type(exc).__name__}: {exc}"
                    )

    error_message = st.session_state.get("pipeline_history_error")
    if error_message:
        st.caption(error_message)

    runs = st.session_state.get("pipeline_history_runs", pd.DataFrame())
    if runs.empty:
        st.info("No pipeline run records are available yet.")
        return

    st.dataframe(runs, use_container_width=True, hide_index=True)


show_pipeline_runner_status()
show_pipeline_runs()
