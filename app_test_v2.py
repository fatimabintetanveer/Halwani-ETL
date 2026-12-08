"""Separate Halwani pipeline dashboard using committed DuckDB log-row events."""

from __future__ import annotations

import json
import io
import html
import os
import queue
import shutil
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
DBT_DIR = PROJECT_DIR / "dbt"
DBT_PROFILE_DIR = DBT_DIR / ".dbt"
DBT_TARGET = "dev"
GAP_MODELS = ("mdm_unmapped", "mdm_unmapped_stores")
EVENT_PREFIX = "__PIPELINE_EVENT__"
RETAILERS = ("Othaim", "Tamimi", "Panda", "Lulu")
MONTHS = (
    "January", "February", "March", "April", "May", "June",
    "July", "August", "September", "October", "November", "December",
)
DISPLAY_COLUMNS = (
    "run_id", "p_id", "retailer", "year", "month", "stage", "status",
    "dbt_model_name", "started_at", "completed_at", "duration_seconds",
    "source_file_name", "error_message",
)
STAGE_FLOW = (
    ("File discovery", "discover_file", ("discover_file",)),
    ("Source read", "source_read", ("source_read",)),
    ("Silver transform", "silver_transform", ("silver_transform",)),
    ("Load mappings", "load_mapping", ("master_sku_mapping", "master_store_mapping")),
    ("Mapping gaps", "mapping_gaps", ("mdm_unmapped", "mdm_unmapped_stores")),
    ("MDM mapping", "dbt_mapping", ("mdm_all",)),
    ("Dimensions", "dimension_modeling", ("dim_product", "dim_store")),
    ("Fact table", "fact_modeling", ("fct_sales",)),
)
MAPPING_GAP_COLUMNS = (
    "gap_type", "retailer", "month", "key", "description", "store_type",
    "city", "region", "row_count", "unmapped_sales",
)
MAPPING_GAPS_EXIT_CODE = 2


def get_database_path() -> Path:
    with SETTINGS_PATH.open(encoding="utf-8") as settings_file:
        settings = yaml.safe_load(settings_file)
    path = Path(settings["duckdb"]["path"]).expanduser()
    return path if path.is_absolute() else (PROJECT_DIR / path).resolve()


def load_pipeline_runs(database_path: Path) -> pd.DataFrame:
    if not database_path.is_file():
        return pd.DataFrame(columns=DISPLAY_COLUMNS)
    with duckdb.connect(str(database_path), read_only=True) as connection:
        table_exists = connection.execute(
            """
            SELECT COUNT(*)
            FROM information_schema.tables
            WHERE table_name = 'pipeline_runs'
            """
        ).fetchone()[0]
        if not table_exists:
            return pd.DataFrame(columns=DISPLAY_COLUMNS)
        return connection.execute(
            """
            SELECT
                run_id, p_id, retailer, year, month, stage, status,
                dbt_model_name, started_at, completed_at, duration_seconds,
                source_file_name, error_message
            FROM pipeline_runs
            WHERE status <> 'skipped'
            ORDER BY started_at DESC, run_id DESC
            LIMIT 500
            """
        ).df()


def load_mapping_gap_report(
    database_path: Path,
    retailer: str,
    year: int,
    month: str,
) -> pd.DataFrame:
    """Load the scoped gap tables after the runner has released DuckDB."""
    period = f"{month}-{str(year)[-2:]}"
    report_rows: list[dict] = []
    with duckdb.connect(str(database_path), read_only=True) as connection:
        sku_rows = connection.execute(
            """
            SELECT "Key", SKU, Retailer, Month, row_count, unmapped_sales
            FROM main.mdm_unmapped
            WHERE Retailer = ? AND Month = ?
            ORDER BY unmapped_sales DESC
            """,
            [retailer, period],
        ).fetchall()
        for key, sku, row_retailer, row_month, count, sales in sku_rows:
            report_rows.append({
                "gap_type": "Unmapped SKU",
                "retailer": row_retailer,
                "month": row_month,
                "key": key,
                "description": sku,
                "store_type": None,
                "city": None,
                "region": None,
                "row_count": count,
                "unmapped_sales": sales,
            })

        if retailer == "Panda":
            store_rows = connection.execute(
                """
                SELECT store_num, store_name, Month, store_type, City, Region, row_count
                FROM main.mdm_unmapped_stores
                WHERE Month = ?
                ORDER BY row_count DESC
                """,
                [period],
            ).fetchall()
            for store_num, store_name, row_month, store_type, city, region, count in store_rows:
                report_rows.append({
                    "gap_type": "Unmapped store",
                    "retailer": "Panda",
                    "month": row_month,
                    "key": store_num,
                    "description": store_name,
                    "store_type": store_type,
                    "city": city,
                    "region": region,
                    "row_count": count,
                    "unmapped_sales": None,
                })

    return pd.DataFrame(report_rows, columns=MAPPING_GAP_COLUMNS)


def run_all_mapping_gap_models() -> tuple[bool, str]:
    """Refresh all-period diagnostics without month/retailer vars."""
    dbt_executable = shutil.which("dbt")
    if dbt_executable is None:
        fallback = PROJECT_DIR / "venv" / "Scripts" / "dbt.exe"
        dbt_executable = str(fallback) if fallback.is_file() else "dbt"
    command = [
        dbt_executable,
        "run",
        "--project-dir", str(DBT_DIR),
        "--profiles-dir", str(DBT_PROFILE_DIR),
        "--target", DBT_TARGET,
        "--select", *GAP_MODELS,
    ]
    environment = os.environ.copy()
    environment["PYTHONIOENCODING"] = "utf-8"
    environment["PYTHONUNBUFFERED"] = "1"
    try:
        result = subprocess.run(
            command,
            cwd=DBT_DIR,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            env=environment,
            timeout=900,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return False, f"Could not refresh the mapping-gap reports: {type(exc).__name__}: {exc}"

    if result.returncode == 0:
        return True, "All-retailer mapping-gap reports refreshed successfully."

    output_lines = (result.stdout + "\n" + result.stderr).splitlines()
    error_lines = [
        line.strip() for line in output_lines
        if "error" in line.casefold() or "failed" in line.casefold()
    ]
    details = " | ".join(error_lines[-4:]) or "dbt returned a non-zero exit code"
    return False, f"Mapping-gap refresh failed: {details}"


def load_all_mapping_gap_report(database_path: Path) -> pd.DataFrame:
    """Read the all-retailer/all-month diagnostic tables after dbt exits."""
    report_rows: list[dict] = []
    with duckdb.connect(str(database_path), read_only=True) as connection:
        sku_rows = connection.execute(
            """
            SELECT "Key", SKU, Retailer, Month, row_count, unmapped_sales
            FROM main.mdm_unmapped
            ORDER BY Retailer, Month, unmapped_sales DESC
            """
        ).fetchall()
        for key, sku, retailer, month, count, sales in sku_rows:
            report_rows.append({
                "gap_type": "Unmapped SKU",
                "retailer": retailer,
                "month": month,
                "key": key,
                "description": sku,
                "store_type": None,
                "city": None,
                "region": None,
                "row_count": count,
                "unmapped_sales": sales,
            })

        store_rows = connection.execute(
            """
            SELECT store_num, store_name, Month, store_type, City, Region, row_count
            FROM main.mdm_unmapped_stores
            ORDER BY Month, row_count DESC
            """
        ).fetchall()
        for store_num, store_name, month, store_type, city, region, count in store_rows:
            report_rows.append({
                "gap_type": "Unmapped store",
                "retailer": "Panda",
                "month": month,
                "key": store_num,
                "description": store_name,
                "store_type": store_type,
                "city": city,
                "region": region,
                "row_count": count,
                "unmapped_sales": None,
            })

    return pd.DataFrame(report_rows, columns=MAPPING_GAP_COLUMNS)


def mapping_gap_workbook(sku_report: pd.DataFrame, store_report: pd.DataFrame) -> bytes:
    """Build one Excel workbook with separate SKU and store gap sheets."""
    output = io.BytesIO()
    with pd.ExcelWriter(output, engine="openpyxl") as writer:
        sku_report.to_excel(writer, sheet_name="Unmapped SKUs", index=False)
        store_report.to_excel(writer, sheet_name="Unmapped Stores", index=False)
    return output.getvalue()


def dark_dataframe(frame: pd.DataFrame):
    """Apply dark foregrounds and surfaces to Streamlit's rendered table cells."""
    return (
        frame.style
        .set_properties(**{
            "background-color": "#101827",
            "color": "#edf2fb",
            "border-color": "#263247",
        })
        .set_table_styles([
            {
                "selector": "th",
                "props": [
                    ("background-color", "#182438"),
                    ("color", "#aebbd0"),
                    ("border-color", "#263247"),
                ],
            },
            {
                "selector": "td",
                "props": [
                    ("background-color", "#101827"),
                    ("color", "#edf2fb"),
                    ("border-color", "#263247"),
                ],
            },
        ])
    )


def read_runner_output(process: subprocess.Popen, events: queue.Queue) -> None:
    """Send only structured log-row events to the UI; keep other output on server."""
    assert process.stdout is not None
    for line in process.stdout:
        line = line.rstrip()
        if line.startswith(EVENT_PREFIX):
            try:
                events.put(json.loads(line[len(EVENT_PREFIX):]))
            except json.JSONDecodeError:
                print(f"Could not parse pipeline event: {line}", flush=True)
        else:
            print(line, flush=True)
    process.wait()
    events.put({"event": "output_closed"})


def start_pipeline(
    retailer: str | None = None,
    year: int | None = None,
    month: str | None = None,
    *,
    resume_p_id: str | None = None,
) -> None:
    db_path = get_database_path()
    # Read history before starting the writer, then do not query DuckDB until it exits.
    st.session_state.pipeline_event_history = load_pipeline_runs(db_path)
    st.session_state.pipeline_event_rows = {}
    st.session_state.pipeline_event_active_p_id = resume_p_id
    st.session_state.pipeline_gap_report = None
    st.session_state.pipeline_gap_report_p_id = None
    event_queue: queue.Queue = queue.Queue()

    environment = os.environ.copy()
    environment["PYTHONIOENCODING"] = "utf-8"
    environment["PYTHONUNBUFFERED"] = "1"
    environment["PIPELINE_EVENT_STREAM"] = "1"
    command = [sys.executable, "-u", str(RUNNER_PATH)]
    if resume_p_id is not None:
        command.extend(["--resume-p-id", str(resume_p_id)])
    else:
        if retailer is None or year is None or month is None:
            raise ValueError("Retailer, year, and month are required for a new pipeline run")
        command.extend([
            "--retailer", retailer,
            "--year", str(year),
            "--month", month,
        ])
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
    st.session_state.pipeline_event_process = process
    st.session_state.pipeline_event_queue = event_queue
    st.session_state.pipeline_event_status = "running"
    st.session_state.pipeline_event_return_code = None
    st.session_state.pipeline_event_output_closed = False
    st.session_state.pipeline_event_last_refresh = time.monotonic()
    threading.Thread(
        target=read_runner_output,
        args=(process, event_queue),
        daemon=True,
    ).start()


def get_current_run_rows(live_rows: pd.DataFrame) -> pd.DataFrame:
    if live_rows.empty:
        return live_rows

    active_p_id = st.session_state.get("pipeline_event_active_p_id")
    if active_p_id is None:
        active_p_id = live_rows.iloc[0].get("p_id")
    if active_p_id is None or pd.isna(active_p_id):
        return live_rows.iloc[0:0]
    return live_rows[live_rows["p_id"].astype(str) == str(active_p_id)]


def render_stage_progress(run_rows: pd.DataFrame, pipeline_active: bool) -> None:
    stage_states: list[tuple[str, str, str]] = []
    completed_steps = 0
    current_step_index = None

    for index, (label, stage_name, expected_models) in enumerate(STAGE_FLOW):
        stage_rows = run_rows[run_rows["stage"] == stage_name] if not run_rows.empty else run_rows
        statuses = stage_rows["status"].astype(str).str.lower().tolist() if not stage_rows.empty else []
        model_names = stage_rows["dbt_model_name"].fillna("").astype(str).tolist() if not stage_rows.empty else []
        if stage_name == "mapping_gaps" and "mapping_gap_check" in model_names:
            retailer = str(stage_rows.iloc[0]["retailer"])
            model_names = ["mdm_unmapped"]
            if retailer == "Panda":
                model_names.append("mdm_unmapped_stores")

        if "failed" in statuses:
            state = "failed"
        elif "needs_mapping" in statuses:
            state = "needs_mapping"
        elif stage_name == "mapping_gaps" and not stage_rows.empty:
            required_models = ("mdm_unmapped", "mdm_unmapped_stores") if (
                stage_rows.iloc[0]["retailer"] == "Panda"
            ) else ("mdm_unmapped",)
            if statuses and all(status == "success" for status in statuses) and all(
                model in model_names for model in required_models
            ):
                state = "success"
                completed_steps += 1
            elif "running" in statuses or pipeline_active:
                state = "running"
            else:
                state = "pending"
        elif statuses and all(status == "success" for status in statuses) and (
            stage_name not in {"load_mapping", "dimension_modeling"}
            or all(model in model_names for model in expected_models)
        ):
            state = "success"
            completed_steps += 1
        elif "running" in statuses or (statuses and pipeline_active):
            state = "running"
        elif pipeline_active and current_step_index is None and completed_steps == index:
            state = "running"
            current_step_index = index
        else:
            state = "pending"

        if state == "failed":
            current_step_index = index
        elif state == "running" and current_step_index is None:
            current_step_index = index
        recorded_models = [name for name in model_names if name]
        if recorded_models:
            detail = ", ".join(recorded_models)
        elif not stage_rows.empty:
            detail = f"{len(stage_rows)} log row(s)"
        else:
            detail = "Waiting"
        stage_states.append((label, state, detail))

    progress = int(completed_steps / len(STAGE_FLOW) * 100)
    if pipeline_active and current_step_index is not None:
        progress = max(progress, int((completed_steps + 0.35) / len(STAGE_FLOW) * 100))

    items = "".join(
        f'<div class="stage-item {state}"><span class="stage-dot"></span>'
        f'<span>{label}</span></div>'
        for label, state, _detail in stage_states
    )
    st.markdown(
        f"""
        <div class="progress-header"><span>Pipeline progress</span><span>{progress}%</span></div>
        <div class="progress-track"><div class="progress-fill" style="width:{progress}%"></div></div>
        <div class="stage-grid">{items}</div>
        """,
        unsafe_allow_html=True,
    )


st.set_page_config(page_title="Halwani Pipeline", layout="wide")
st.markdown(
    """
    <style>
    :root {
        --primary-color: #3cc9ae;
        --background-color: #080d16;
        --secondary-background-color: #111d2e;
        --text-color: #e8eef8;
        color-scheme: dark;
    }
    [data-testid="stAppViewContainer"] {
        background: radial-gradient(ellipse at 15% 0%, #182b45 0, #0b1220 43%, #080d16 100%);
        color: #e8eef8;
    }
    [data-testid="stMain"],
    [data-testid="stMainBlockContainer"],
    [data-testid="stHeader"],
    [data-testid="stToolbar"],
    [data-testid="stBottom"] {
        background-color: transparent !important;
        color: #e8eef8 !important;
    }
    [data-testid="stHeader"] { background: rgba(8, 13, 22, 0.65); }
    .block-container { max-width: 1500px; padding-top: 1.6rem; padding-bottom: 3rem; }
    h1, h2, h3, p, label { color: #e8eef8 !important; }
    .hero {
        padding: 1.45rem 1.7rem; margin: 0 0 1.15rem 0; border-radius: 20px;
        border: 1px solid rgba(125, 160, 205, .20);
        background: linear-gradient(115deg, rgba(22, 39, 62, .96), rgba(13, 24, 39, .86));
        box-shadow: 0 18px 50px rgba(0, 0, 0, .22);
    }
    .hero-kicker { color: #72d7c4; font-size: .74rem; letter-spacing: .18em; font-weight: 700; }
    .hero-title { color: #f4f7fb; font-size: 2rem; line-height: 1.15; font-weight: 750; margin-top: .3rem; }
    .hero-copy { color: #a9bbd0; margin-top: .45rem; font-size: .95rem; }
    .hero-pill { float: right; color: #8be4d2; border: 1px solid rgba(139, 228, 210, .35);
        background: rgba(46, 160, 140, .12); padding: .45rem .7rem; border-radius: 99px;
        font-size: .75rem; letter-spacing: .06em; }
    [data-testid="stForm"] {
        background: rgba(15, 26, 42, .88); border: 1px solid rgba(125, 160, 205, .20);
        border-radius: 18px; padding: 1rem 1.1rem .4rem 1.1rem;
    }
    [data-baseweb="select"] > div, [data-testid="stNumberInput"] input,
    [data-testid="stTextInput"] input {
        background: #111d2e !important; color: #e8eef8 !important;
        border-color: #2b3b52 !important; border-radius: 10px !important;
    }
    [data-testid="stSelectbox"] [data-baseweb="select"] > div,
    [data-testid="stSelectbox"] [data-baseweb="select"] input,
    [data-testid="stNumberInput"] > div,
    [data-testid="stNumberInput"] [data-baseweb="input"] > div,
    [data-testid="stNumberInput"] input,
    [data-testid="stTextInput"] [data-baseweb="input"] > div,
    [data-testid="stTextInput"] input {
        background-color: #111d2e !important;
        color: #edf2fb !important;
        border-color: #33445e !important;
    }
    [data-testid="stNumberInput"] button {
        background-color: #172438 !important;
        color: #edf2fb !important;
        border-color: #33445e !important;
    }
    [data-baseweb="popover"] > div,
    [data-baseweb="popover"] [role="listbox"],
    [data-baseweb="popover"] [role="option"] {
        background-color: #111d2e !important;
        color: #edf2fb !important;
    }
    [data-baseweb="popover"] [role="option"]:hover,
    [data-baseweb="popover"] [aria-selected="true"] {
        background-color: #203149 !important;
        color: #ffffff !important;
    }
    [data-testid="stFormSubmitButton"] button {
        background: linear-gradient(90deg, #20a98f, #3cc9ae); color: #071711;
        border: 0; border-radius: 10px; font-weight: 750; padding: .55rem 1.3rem;
    }
    [data-testid="stMetric"] {
        background: rgba(15, 26, 42, .9); border: 1px solid rgba(125, 160, 205, .17);
        border-radius: 16px; padding: .85rem 1rem;
    }
    [data-testid="stMetricLabel"] { color: #90a6bf !important; }
    [data-testid="stMetricValue"] { color: #f1f6fc !important; }
    .section-title { color: #edf4fc; font-size: 1.18rem; font-weight: 700; margin: 1.2rem 0 .7rem 0; }
    .progress-header { display: flex; justify-content: space-between; color: #c3d2e3; font-weight: 650; margin: .7rem 0 .45rem; }
    .progress-track { background: #18263a; height: 9px; border-radius: 20px; overflow: hidden; margin-bottom: 1rem; }
    .progress-fill { height: 100%; border-radius: 20px; background: linear-gradient(90deg, #20a98f, #65dfc0); transition: width .35s ease; }
    .hero { padding: .2rem 0 1rem; margin: 0 0 .8rem; border: 0; border-radius: 0;
        background: transparent; box-shadow: none; }
    .hero-title { font-size: 1.45rem; margin: 0; letter-spacing: -.02em; }
    .hero-kicker, .hero-copy, .hero-pill { display: none; }
    .stage-grid { display: flex; align-items: center; gap: 0; overflow-x: auto;
        padding: .65rem .1rem .35rem; }
    .stage-item { flex: 1 0 auto; display: flex; align-items: center; gap: .42rem;
        color: #8291a7; font-size: .68rem; white-space: nowrap; }
    .stage-item:not(:last-child)::after { content: ""; display: block; height: 1px;
        width: clamp(12px, 2.3vw, 32px); background: #344157; margin: 0 .45rem; }
    .stage-dot { width: 7px; height: 7px; border-radius: 50%; flex: 0 0 auto; background: #536177; }
    .stage-item.success { color: #b8c6d8; }
    .stage-item.success .stage-dot { background: #42d2a3; }
    .stage-item.running { color: #efbd68; font-weight: 650; }
    .stage-item.running .stage-dot, .stage-item.needs_mapping .stage-dot { background: #efbd68; }
    .stage-item.failed { color: #ff727e; }
    .stage-item.failed .stage-dot { background: #ff727e; }
    .section-title { font-size: 1rem; margin: 1rem 0 .55rem; }
    .current-run { display: flex; align-items: center; justify-content: space-between; gap: 1rem;
        padding: .8rem 1rem; margin: 0 0 .35rem; background: rgba(15, 26, 42, .9);
        border: 1px solid rgba(125, 160, 205, .2); border-radius: 12px; }
    .current-run strong { display: block; font-size: .84rem; color: #eef4fb; }
    .run-context { display: block; margin-top: .18rem; color: #93a2b8; font-size: .74rem; }
    .run-status { white-space: nowrap; padding: .28rem .58rem; border: 1px solid #315441;
        border-radius: 99px; color: #73dfb9; font-size: .7rem; }
    .run-status.running, .run-status.needs_mapping { color: #efbd68; border-color: #70572c; }
    .run-status.failed { color: #ff8790; border-color: #713a46; }
    .run-status.success { color: #73dfb9; border-color: #315441; }
    .gap-note { color: #93a2b8; font-size: .76rem; }
    [data-testid="stForm"] { padding: .65rem .85rem .35rem; border-radius: 12px; }
    [data-testid="stFormSubmitButton"] button { min-height: 2.65rem; }
    [data-testid="stTabs"] [data-baseweb="tab-list"] { gap: 1rem; }
    @media (max-width: 650px) {
        .current-run { align-items: flex-start; }
        .stage-grid { justify-content: flex-start; }
    }
    [data-testid="stDataFrame"] { border: 1px solid #263247; border-radius: 9px; overflow: hidden; }
    [data-testid="stTabs"] button[role="tab"] { color: #93a2b8; }
    [data-testid="stTabs"] button[role="tab"][aria-selected="true"] { color: #42d3aa; }
    @media (max-width: 600px) { .hero-pill { display: none; } }
    </style>
    <div class="hero"><div class="hero-title">Halwani Pipeline</div></div>
    """,
    unsafe_allow_html=True,
)

monthly_refresh_tab, all_gaps_tab = st.tabs(["Monthly refresh", "Mapping gaps"])

with monthly_refresh_tab:
    with st.form("event_pipeline_run_form"):
        controls = st.columns([1.2, 1, 1, .8], vertical_alignment="bottom")
        retailer = controls[0].selectbox("Retailer", RETAILERS)
        year = controls[1].number_input(
            "Year", min_value=2000, max_value=2100, value=2026, step=1
        )
        month = controls[2].selectbox("Month", MONTHS)
        submitted = controls[3].form_submit_button(
            "Run pipeline", type="primary", use_container_width=True
        )

    if submitted:
        current_process = st.session_state.get("pipeline_event_process")
        if current_process is not None and current_process.poll() is None:
            st.warning("A pipeline run is already active in this session.")
        else:
            try:
                start_pipeline(retailer, int(year), month)
            except Exception as exc:
                st.error(f"Could not start pipeline: {type(exc).__name__}: {exc}")


@st.fragment(run_every=1)
def show_live_status() -> None:
    process = st.session_state.get("pipeline_event_process")
    event_queue = st.session_state.get("pipeline_event_queue")
    events_changed = False

    if event_queue is not None:
        while True:
            try:
                event = event_queue.get_nowait()
            except queue.Empty:
                break
            if event.get("event") == "output_closed":
                st.session_state.pipeline_event_output_closed = True
                continue
            row = event.get("row", {})
            if row.get("run_id") is not None:
                st.session_state.pipeline_event_rows[str(row["run_id"])] = row
                if st.session_state.get("pipeline_event_active_p_id") is None:
                    st.session_state.pipeline_event_active_p_id = row.get("p_id")
                events_changed = True

    if process is not None and process.poll() is not None:
        return_code = process.returncode
        st.session_state.pipeline_event_return_code = return_code
        if return_code == MAPPING_GAPS_EXIT_CODE:
            st.session_state.pipeline_event_status = "needs_mapping"
        else:
            st.session_state.pipeline_event_status = "success" if return_code == 0 else "failed"

    status = st.session_state.get("pipeline_event_status")
    history = st.session_state.get("pipeline_event_history", pd.DataFrame())
    rows_by_id = {
        str(row["run_id"]): row
        for row in history.to_dict("records")
        if row.get("run_id") is not None
    }
    rows_by_id.update(st.session_state.get("pipeline_event_rows", {}))
    live_rows = pd.DataFrame(list(rows_by_id.values()))
    if not live_rows.empty:
        for column in DISPLAY_COLUMNS:
            if column not in live_rows.columns:
                live_rows[column] = None
        live_rows = live_rows[list(DISPLAY_COLUMNS)]
        live_rows["_started_at_sort"] = pd.to_datetime(
            live_rows["started_at"], errors="coerce"
        )
        live_rows["_run_id_sort"] = pd.to_numeric(live_rows["run_id"], errors="coerce")
        live_rows = live_rows.sort_values(
            ["_started_at_sort", "_run_id_sort"],
            ascending=[False, False],
            na_position="last",
        ).drop(columns=["_started_at_sort", "_run_id_sort"])
    else:
        live_rows = pd.DataFrame(columns=DISPLAY_COLUMNS)

    current_rows = get_current_run_rows(live_rows)
    latest_current_rows = current_rows.copy()
    if not latest_current_rows.empty:
        latest_current_rows["_run_id_sort"] = pd.to_numeric(
            latest_current_rows["run_id"], errors="coerce"
        )
        latest_current_rows = (
            latest_current_rows.sort_values("_run_id_sort")
            .drop_duplicates(["stage", "dbt_model_name"], keep="last")
            .drop(columns="_run_id_sort")
        )
    st.markdown('<div class="section-title">Run progress</div>', unsafe_allow_html=True)
    if not latest_current_rows.empty:
        context_row = latest_current_rows.iloc[0]
        retailer_label = html.escape(str(context_row.get("retailer", "")))
        month_label = html.escape(str(context_row.get("month", "")))
        year_label = html.escape(str(context_row.get("year", "")))
        active_p_id = html.escape(str(st.session_state.get("pipeline_event_active_p_id", "")))
        status_label = {
            "running": "Running",
            "needs_mapping": "Needs mapping",
            "success": "Succeeded",
            "failed": "Failed",
        }.get(status, "Ready")
        state_class = "needs_mapping" if status == "needs_mapping" else status
        st.markdown(
            f'<div class="current-run"><div><strong>Current run</strong>'
            f'<span class="run-context">{retailer_label} · {month_label} {year_label} · Run {active_p_id}</span>'
            f'</div><span class="run-status {state_class}">{status_label}</span></div>',
            unsafe_allow_html=True,
        )
    elif status == "running":
        st.info("Pipeline is running. Stage updates arrive as each log row is written.")
    elif status == "success":
        st.success("Pipeline completed successfully.")
    elif status == "failed":
        st.error("Pipeline failed. See the failed stage in history.")
    elif status == "needs_mapping":
        st.warning("Pipeline paused because mapping gaps were found.")
    else:
        st.caption("Start a run to see its live progress here.")
    render_stage_progress(latest_current_rows, status == "running")

    if process is not None and process.poll() is not None:
        p_id = st.session_state.get("pipeline_event_active_p_id")
        latest_gap_row = latest_current_rows[
            latest_current_rows["stage"] == "mapping_gaps"
        ] if not latest_current_rows.empty else latest_current_rows
        has_mapping_gaps = (
            not latest_gap_row.empty
            and latest_gap_row["status"].astype(str).str.lower().eq("needs_mapping").any()
        )

        if p_id is not None and has_mapping_gaps:
            try:
                if st.session_state.get("pipeline_gap_report_p_id") != str(p_id):
                    context_row = latest_current_rows.iloc[0]
                    report = load_mapping_gap_report(
                        get_database_path(),
                        str(context_row["retailer"]),
                        int(context_row["year"]),
                        str(context_row["month"]),
                    )
                    st.session_state.pipeline_gap_report = report
                    st.session_state.pipeline_gap_report_p_id = str(p_id)
            except Exception as exc:
                st.warning(f"Could not load the mapping-gap report yet: {type(exc).__name__}: {exc}")

            st.markdown('<div class="section-title">Mapping gaps</div>', unsafe_allow_html=True)
            report = st.session_state.get("pipeline_gap_report")
            if isinstance(report, pd.DataFrame):
                context_row = latest_current_rows.iloc[0]
                st.caption(f"{len(report)} unmapped item(s) for this retailer and month.")
                sku_report = report.loc[report["gap_type"] == "Unmapped SKU"].drop(
                    columns=["gap_type"]
                )
                store_report = report.loc[report["gap_type"] == "Unmapped store"].drop(
                    columns=["gap_type"]
                )

                sku_tab, store_tab = st.tabs([
                    f"Unmapped SKUs ({len(sku_report)})",
                    f"Unmapped stores ({len(store_report)})",
                ])
                with sku_tab:
                    if sku_report.empty:
                        st.info("No unmapped SKU keys for this retailer and month.")
                    else:
                        st.dataframe(dark_dataframe(sku_report), use_container_width=True, hide_index=True)
                with store_tab:
                    if context_row["retailer"] != "Panda":
                        st.info("Store mapping-gap checks apply only to Panda.")
                    elif store_report.empty:
                        st.info("No unmapped stores for this retailer and month.")
                    else:
                        st.dataframe(dark_dataframe(store_report), use_container_width=True, hide_index=True)

                filename = (
                    f"mapping_gaps_{context_row['retailer']}_"
                    f"{context_row['month']}_{context_row['year']}_p{p_id}.xlsx"
                )
                download_col, resume_col = st.columns([1, 1.25])
                download_col.download_button(
                    "Download gap workbook",
                    data=mapping_gap_workbook(sku_report, store_report),
                    file_name=filename,
                    mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    key=f"download_mapping_gaps_{p_id}",
                    use_container_width=True,
                )

                if status == "needs_mapping" and resume_col.button(
                    "Reload mappings & continue",
                    type="primary",
                    key=f"resume_pipeline_{p_id}",
                    help="After updating the mapping workbook, reload mappings and rerun the gap checks for this pipeline run.",
                    use_container_width=True,
                ):
                    try:
                        start_pipeline(resume_p_id=str(p_id))
                        st.rerun()
                    except Exception as exc:
                        st.error(f"Could not resume pipeline: {type(exc).__name__}: {exc}")

    st.markdown('<div class="section-title">Stage history</div>', unsafe_allow_html=True)
    search_col, retailer_col, status_col = st.columns([3, 1, 1])
    search_text = search_col.text_input(
        "Search stage history",
        placeholder="Search stage, model or error",
        label_visibility="collapsed",
    ).casefold()
    retailer_options = ["All"] + sorted(
        display_value for display_value in live_rows["retailer"].dropna().astype(str).unique()
    ) if not live_rows.empty else ["All"]
    status_options = ["All"] + sorted(
        display_value.title() for display_value in live_rows["status"].dropna().astype(str).unique()
    ) if not live_rows.empty else ["All"]
    retailer_filter = retailer_col.selectbox("Retailer", retailer_options, key="history_retailer_filter")
    status_filter = status_col.selectbox("Status", status_options, key="history_status_filter")

    display_rows = live_rows.copy()
    if search_text:
        mask = display_rows.astype(str).apply(
            lambda row: row.str.casefold().str.contains(search_text, regex=False).any(),
            axis=1,
        )
        display_rows = display_rows[mask]
    if retailer_filter != "All":
        display_rows = display_rows[display_rows["retailer"].astype(str) == retailer_filter]
    if status_filter != "All":
        display_rows = display_rows[
            display_rows["status"].astype(str).str.casefold() == status_filter.casefold()
        ]

    st.caption(f"{len(display_rows)} stage row(s) · up to 500 recent entries")
    if display_rows.empty:
        st.info("No stage rows match these filters.")
    else:
        st.dataframe(
            dark_dataframe(
                display_rows.drop(
                    columns=["run_id", "p_id", "source_file_name"], errors="ignore"
                )
            ),
            use_container_width=True,
            hide_index=True,
            column_config={
                "run_id": st.column_config.NumberColumn("Run", format="%d"),
                "p_id": st.column_config.TextColumn("Pipeline run"),
                "stage": st.column_config.TextColumn("Stage"),
                "status": st.column_config.TextColumn("Status"),
                "duration_seconds": st.column_config.NumberColumn("Duration (s)", format="%.1f"),
                "error_message": st.column_config.TextColumn("Error", width="large"),
            },
        )

    # Once the writer exits, reload the persisted table. Retry on transient locks.
    if status != "running" and st.session_state.get("pipeline_event_output_closed", True):
        last_refresh = st.session_state.get("pipeline_event_last_refresh", 0.0)
        if events_changed or time.monotonic() - last_refresh >= 5:
            st.session_state.pipeline_event_last_refresh = time.monotonic()
            try:
                st.session_state.pipeline_event_history = load_pipeline_runs(get_database_path())
                st.session_state.pipeline_event_rows = {}
            except Exception as exc:
                st.caption(f"History refresh pending: {type(exc).__name__}")


with monthly_refresh_tab:
    show_live_status()

with all_gaps_tab:
    st.markdown('<div class="section-title">All-retailer mapping gaps</div>', unsafe_allow_html=True)
    st.caption(
        "Refresh rebuilds the SKU report for all retailers and months, and the store report for Panda across all months."
    )
    active_process = st.session_state.get("pipeline_event_process")
    pipeline_is_active = active_process is not None and active_process.poll() is None
    if st.button(
        "Refresh all mapping gaps",
        type="primary",
        disabled=pipeline_is_active,
        key="refresh_all_mapping_gaps",
    ):
        try:
            with st.spinner("Refreshing all-period mapping-gap reports with dbt…"):
                refresh_ok, refresh_message = run_all_mapping_gap_models()
                if refresh_ok:
                    st.session_state.all_mapping_gap_report = load_all_mapping_gap_report(
                        get_database_path()
                    )
                    st.session_state.all_mapping_gap_refreshed_at = time.strftime(
                        "%Y-%m-%d %H:%M:%S"
                    )
                    st.success(refresh_message)
                else:
                    st.error(refresh_message)
        except Exception as exc:
            st.error(f"Could not load the refreshed reports: {type(exc).__name__}: {exc}")

    if pipeline_is_active:
        st.info("Wait for the monthly pipeline to finish before refreshing the all-retailer report.")

    report = st.session_state.get("all_mapping_gap_report")
    if isinstance(report, pd.DataFrame):
        refreshed_at = st.session_state.get("all_mapping_gap_refreshed_at")
        if refreshed_at:
            st.caption(f"Last refreshed: {refreshed_at}")

        retailer_values = sorted(report["retailer"].dropna().astype(str).unique())
        month_values = sorted(report["month"].dropna().astype(str).unique())
        filter_col, period_col = st.columns(2)
        retailer_filter = filter_col.selectbox(
            "Retailer", ["All retailers", *retailer_values], key="all_gaps_retailer"
        )
        period_filter = period_col.selectbox(
            "Month", ["All months", *month_values], key="all_gaps_month"
        )

        filtered_report = report
        if retailer_filter != "All retailers":
            filtered_report = filtered_report[filtered_report["retailer"] == retailer_filter]
        if period_filter != "All months":
            filtered_report = filtered_report[filtered_report["month"] == period_filter]

        sku_report = filtered_report.loc[
            filtered_report["gap_type"] == "Unmapped SKU"
        ].drop(columns=["gap_type"])
        store_report = filtered_report.loc[
            filtered_report["gap_type"] == "Unmapped store"
        ].drop(columns=["gap_type"])

        sku_tab, store_tab = st.tabs([
            f"Unmapped SKUs ({len(sku_report)})",
            f"Unmapped stores ({len(store_report)})",
        ])
        with sku_tab:
            if sku_report.empty:
                st.info("No unmapped SKU keys match these filters.")
            else:
                st.dataframe(
                    dark_dataframe(sku_report),
                    use_container_width=True,
                    hide_index=True,
                )
        with store_tab:
            if retailer_filter not in ("All retailers", "Panda"):
                st.info("Store mapping-gap checks apply only to Panda.")
            elif store_report.empty:
                st.info("No unmapped Panda stores match these filters.")
            else:
                st.dataframe(
                    dark_dataframe(store_report),
                    use_container_width=True,
                    hide_index=True,
                )

        st.download_button(
            "Download filtered gap workbook",
            data=mapping_gap_workbook(sku_report, store_report),
            file_name="mapping_gaps_all_retailers.xlsx",
            mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            key="download_all_mapping_gaps",
        )
    else:
        st.info("Select Refresh all mapping gaps to build and load the report.")
