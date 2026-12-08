"""Test runner for one month: process Silver, mapping, dimensions, and facts."""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

import duckdb
import yaml


PROJECT_DIR = Path(__file__).resolve().parent
DBT_DIR = PROJECT_DIR / "dbt"
DBT_PROFILE_DIR = DBT_DIR / ".dbt"
DBT_PROFILE_NAME = "halwani_mdm"
DBT_TARGET = "dev"
DBT_MAPPING_MODEL = "mdm_all"
DBT_MAPPING_STAGE = "dbt_mapping"
DBT_LOAD_MAPPING_MODELS = ("master_sku_mapping", "master_store_mapping")
DBT_LOAD_MAPPING_STAGE = "load_mapping"
DBT_MAPPING_GAP_MODELS = ("mdm_unmapped", "mdm_unmapped_stores")
DBT_MAPPING_GAP_STAGE = "mapping_gaps"
DBT_DIMENSION_MODELS = ("dim_product", "dim_store")
DBT_DIMENSION_STAGE = "dimension_modeling"
DBT_FACT_MODELS = ("fct_sales",)
DBT_FACT_STAGE = "fact_modeling"

# Add the project root to Python's import path so the retailer processors load.
sys.path.insert(0, str(PROJECT_DIR))

from silver.othaim_process import process as othaim_process
from silver.tamimi_process import process as tamimi_process
from silver.panda_process import process as panda_process
from silver.lulu_process import process as lulu_process
from utils.io import (
    log_pipeline_run,
    next_pipeline_id,
    normalize_month_label,
    update_pipeline_run,
)
from utils.views import refresh_silver_views, build_unified_silver


ADAPTERS = {
    "Othaim": othaim_process,
    "Tamimi": tamimi_process,
    "Panda": panda_process,
    "Lulu": lulu_process,
}


def silver_transform_succeeded(
    db_path: Path,
    p_id: str,
    retailer: str,
    year: int,
    month: str,
) -> tuple[bool, str | None]:
    if not db_path.is_file():
        return False, None

    with duckdb.connect(str(db_path), read_only=True) as connection:
        rows = connection.execute(
            """
            SELECT stage, status, source_file_name
            FROM pipeline_runs
            WHERE p_id = ?
              AND retailer = ?
              AND year = ?
              AND month = ?
              AND stage IN ('discover_file', 'silver_transform')
            ORDER BY run_id DESC
            """,
            [p_id, retailer, year, month],
        ).fetchall()

    transform_row = next((row for row in rows if row[0] == "silver_transform"), None)
    source_file_name = next((row[2] for row in rows if row[2]), None)
    transform_succeeded = transform_row is not None and transform_row[1] == "success"
    return transform_succeeded, source_file_name


def get_mapping_resume_context(
    db_path: Path,
    p_id: str,
) -> tuple[str, int, str, str | None] | None:
    """Return the run context only when its latest mapping-gap check needs action."""
    if not db_path.is_file():
        return None

    with duckdb.connect(str(db_path), read_only=True) as connection:
        run_row = connection.execute(
            """
            SELECT retailer, year, month, source_file_name
            FROM pipeline_runs
            WHERE p_id = ?
            ORDER BY run_id DESC
            LIMIT 1
            """,
            [p_id],
        ).fetchone()
        latest_gap_statuses = connection.execute(
            """
            WITH latest_gap_rows AS (
                SELECT status, ROW_NUMBER() OVER (
                    PARTITION BY dbt_model_name ORDER BY run_id DESC
                ) AS row_number
                FROM pipeline_runs
                WHERE p_id = ? AND stage = 'mapping_gaps'
            )
            SELECT status
            FROM latest_gap_rows
            WHERE row_number = 1
            """,
            [p_id],
        ).fetchall()

    statuses = {row[0] for row in latest_gap_statuses}
    if run_row is None or "needs_mapping" not in statuses or "failed" in statuses:
        return None
    return run_row[0], int(run_row[1]), run_row[2], run_row[3]


def get_dbt_target_database(target: str) -> Path:
    profile_path = DBT_PROFILE_DIR / "profiles.yml"
    if not profile_path.is_file():
        raise FileNotFoundError(f"dbt profile not found: {profile_path}")

    with profile_path.open(encoding="utf-8") as profile_file:
        profile = yaml.safe_load(profile_file)

    try:
        database_path = profile[DBT_PROFILE_NAME]["outputs"][target]["path"]
    except (KeyError, TypeError) as exc:
        raise ValueError(
            f"dbt target {target!r} is not configured in {profile_path}"
        ) from exc

    path = Path(database_path).expanduser()
    return path.resolve() if path.is_absolute() else (DBT_DIR / path).resolve()


def collect_dbt_output(command: list[str]) -> tuple[int, list[str]]:
    """Run dbt, printing its output as it arrives and retaining it for errors."""
    lines: list[str] = []
    with subprocess.Popen(
        command,
        cwd=DBT_DIR,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
        bufsize=1,
    ) as process:
        assert process.stdout is not None
        for line in process.stdout:
            print(line, end="", flush=True)
            lines.append(line.rstrip())
        return_code = process.wait()
    return return_code, lines


def read_stored_test_failures(
    database_path: Path,
    relation_name: str | None,
    limit: int = 10,
) -> list[dict[str, object]]:
    """Read dbt's persisted failing rows for a test relation."""
    if not relation_name:
        return []

    identifier = r'(?:"(?:[^"]|"")*"|[A-Za-z_][A-Za-z0-9_$]*)'
    if not re.fullmatch(rf"{identifier}(?:\.{identifier}){{1,2}}", relation_name.strip()):
        return []

    with duckdb.connect(str(database_path), read_only=True) as connection:
        result = connection.execute(
            f"SELECT * FROM {relation_name} LIMIT {int(limit)}"
        )
        column_names = [column[0] for column in result.description]
        return [dict(zip(column_names, row)) for row in result.fetchall()]


def format_dbt_failure_messages(
    failures: list[dict],
    database_path: Path,
) -> list[str]:
    """Format dbt failures and include sample rows when dbt stored them."""
    messages: list[str] = []
    for failure in failures:
        unique_id = str(failure.get("unique_id", ""))
        test_name = unique_id.rsplit(".", 1)[-1] or "dbt test"
        status = str(failure.get("status", "failed")).lower()
        failure_count = failure.get("failures")
        try:
            failure_count = int(failure_count) if failure_count is not None else None
        except (TypeError, ValueError):
            failure_count = None

        try:
            stored_rows = read_stored_test_failures(
                database_path,
                failure.get("relation_name"),
            )
        except Exception:
            # Keep the original dbt failure visible even if the audit relation
            # cannot be queried (for example, if store_failures is disabled).
            stored_rows = []

        message = f"Validation failed: {test_name.replace('_', ' ')} ({status})"
        if failure_count is not None:
            message += f" — {failure_count} failing row(s)"

        if stored_rows:
            examples = []
            for row in stored_rows:
                null_columns = [column for column, value in row.items() if value is None]
                if null_columns:
                    identifiers = [
                        f"{column}={row[column]}"
                        for column in row
                        if row[column] is not None
                        and any(token in column.casefold() for token in ("key", "id", "num"))
                    ][:2]
                    detail = f"{', '.join(null_columns)} is NULL"
                    if identifiers:
                        detail += f" ({', '.join(identifiers)})"
                    examples.append(detail)
                else:
                    # Generic fallback for uniqueness and singular SQL tests:
                    # show a few result columns instead of dumping the full row.
                    sample_values = list(row.items())[:3]
                    examples.append(", ".join(
                        f"{column}={value}" for column, value in sample_values
                    ))
            message += f". Examples: {'; '.join(examples)}"
            if failure_count is not None and failure_count > len(stored_rows):
                message += f" (+{failure_count - len(stored_rows)} more)"
        elif failure.get("message"):
            message += f": {failure['message']}"

        messages.append(message)

    return messages


def run_dbt_model_stage(
    *,
    log_db_path: Path,
    retailer: str,
    year: int,
    month: str,
    model_name: str,
    stage_name: str,
    p_id: str,
    source_file_name: str | None = None,
    dbt_vars: dict | None = None,
    exclude: tuple[str, ...] = (),
) -> bool:
    run_id = log_pipeline_run(
        str(log_db_path),
        retailer,
        year,
        month,
        stage=stage_name,
        status="running",
        p_id=p_id,
        dbt_model_name=model_name,
        source_file_name=source_file_name,
    )
    started = time.perf_counter()
    invocation_id: str | None = None

    try:
        dbt_database = get_dbt_target_database(DBT_TARGET)
        if dbt_database != log_db_path:
            raise FileNotFoundError(
                "Python and dbt must use the same database for this runner. "
                f"Python uses {log_db_path}; dbt target '{DBT_TARGET}' uses {dbt_database}."
            )

        dbt_executable = shutil.which("dbt")
        if dbt_executable is None:
            fallback = PROJECT_DIR / "venv" / "Scripts" / "dbt.exe"
            dbt_executable = str(fallback) if fallback.is_file() else "dbt"

        command = [
            dbt_executable,
            "run",
            "--profiles-dir", str(DBT_PROFILE_DIR),
            "--target", DBT_TARGET,
            "--select", model_name,
        ]
        if exclude:
            command.extend(["--exclude", *exclude])
        if dbt_vars is not None:
            command.extend(["--vars", json.dumps(dbt_vars)])

        results_path = DBT_DIR / "target" / "run_results.json"
        previous_artifact_mtime = (
            results_path.stat().st_mtime_ns if results_path.exists() else None
        )

        return_code, output_lines = collect_dbt_output(command)
        duration = time.perf_counter() - started

        artifact: dict = {}
        if results_path.exists():
            current_mtime = results_path.stat().st_mtime_ns
            if previous_artifact_mtime is None or current_mtime > previous_artifact_mtime:
                artifact = json.loads(results_path.read_text(encoding="utf-8"))

        metadata = artifact.get("metadata", {})
        invocation_id = metadata.get("invocation_id")
        results = artifact.get("results", [])
        model_result = next(
            (
                item for item in results
                if item.get("unique_id", "").endswith(f".{model_name}")
            ),
            None,
        )
        failures = [
            item for item in results
            if str(item.get("status", "")).lower() in {"error", "fail"}
        ]

        if return_code == 0 and model_result and model_result.get("status") == "success" and not failures:
            update_pipeline_run(
                str(log_db_path),
                run_id,
                status="success",
                dbt_invocation_id=invocation_id,
                dbt_model_name=model_name,
                duration_seconds=duration,
            )
            print(f"[DBT DONE] {model_name} succeeded in {duration:.2f}s")
            return True

        failure_messages = format_dbt_failure_messages(failures, log_db_path)
        if not failure_messages and model_result:
            failure_messages.append(
                f"{model_name} status: {model_result.get('status', 'unknown')}"
            )
        if not failure_messages:
            failure_messages = output_lines[-30:]
        error_message = " | ".join(failure_messages)[-4000:]
        if not error_message:
            error_message = f"dbt build failed with exit code {return_code}"

        update_pipeline_run(
            str(log_db_path),
            run_id,
            status="failed",
            error_msg=error_message,
            dbt_invocation_id=invocation_id,
            dbt_model_name=model_name,
            duration_seconds=duration,
        )
        print(f"[DBT FAIL] {error_message}")
        return False

    except Exception as exc:
        duration = time.perf_counter() - started
        update_pipeline_run(
            str(log_db_path),
            run_id,
            status="failed",
            error_msg=f"{type(exc).__name__}: {exc}",
            dbt_invocation_id=invocation_id,
            dbt_model_name=model_name,
            duration_seconds=duration,
        )
        print(f"[DBT FAIL] {type(exc).__name__}: {exc}")
        return False


def run_mapping_gap_stage(
    *,
    log_db_path: Path,
    retailer: str,
    year: int,
    month: str,
    p_id: str,
    source_file_name: str | None = None,
) -> str:
    """Build scoped gap reports and return success, needs_mapping, or failed."""
    model_names = [
        name for name in DBT_MAPPING_GAP_MODELS
        if name != "mdm_unmapped_stores" or retailer == "Panda"
    ]
    run_ids = {
        name: log_pipeline_run(
            str(log_db_path),
            retailer,
            year,
            month,
            stage=DBT_MAPPING_GAP_STAGE,
            status="running",
            p_id=p_id,
            source_file_name=source_file_name,
            dbt_model_name=name,
        )
        for name in model_names
    }
    started = time.perf_counter()
    invocation_id: str | None = None

    try:
        dbt_database = get_dbt_target_database(DBT_TARGET)
        if dbt_database != log_db_path:
            raise FileNotFoundError(
                "Python and dbt must use the same database for this runner. "
                f"Python uses {log_db_path}; dbt target '{DBT_TARGET}' uses {dbt_database}."
            )

        dbt_executable = shutil.which("dbt")
        if dbt_executable is None:
            fallback = PROJECT_DIR / "venv" / "Scripts" / "dbt.exe"
            dbt_executable = str(fallback) if fallback.is_file() else "dbt"

        command = [
            dbt_executable,
            "run",
            "--profiles-dir", str(DBT_PROFILE_DIR),
            "--target", DBT_TARGET,
            "--select", *model_names,
            "--vars", json.dumps({
                "month": month,
                "year": year,
                "retailer": retailer,
            }),
        ]

        results_path = DBT_DIR / "target" / "run_results.json"
        previous_artifact_mtime = (
            results_path.stat().st_mtime_ns if results_path.exists() else None
        )
        return_code, output_lines = collect_dbt_output(command)
        duration = time.perf_counter() - started

        artifact: dict = {}
        if results_path.exists():
            current_mtime = results_path.stat().st_mtime_ns
            if previous_artifact_mtime is None or current_mtime > previous_artifact_mtime:
                artifact = json.loads(results_path.read_text(encoding="utf-8"))

        metadata = artifact.get("metadata", {})
        invocation_id = metadata.get("invocation_id")
        model_results = {
            item.get("unique_id", "").rsplit(".", 1)[-1]: item
            for item in artifact.get("results", [])
        }
        # Query reports only after dbt exits and closes its DuckDB connection.
        gap_counts: dict[str, int] = {}
        with duckdb.connect(str(log_db_path), read_only=True) as connection:
            period = f"{month}-{str(year)[-2:]}"
            for model_name in model_names:
                result = model_results.get(model_name)
                if result is None or result.get("status") != "success":
                    continue

                if model_name == "mdm_unmapped":
                    gap_counts[model_name] = connection.execute(
                        """
                        SELECT COUNT(*)
                        FROM main.mdm_unmapped
                        WHERE Retailer = ? AND Month = ?
                        """,
                        [retailer, period],
                    ).fetchone()[0]
                else:
                    gap_counts[model_name] = connection.execute(
                        """
                        SELECT COUNT(*)
                        FROM main.mdm_unmapped_stores
                        WHERE Month = ?
                        """,
                        [period],
                    ).fetchone()[0]

        failed_models: list[str] = []
        models_with_gaps: list[str] = []
        command_failed_without_model_error = return_code != 0 and not any(
            item.get("status") in {"error", "fail"}
            for item in model_results.values()
        )

        for model_name in model_names:
            result = model_results.get(model_name)
            model_failed = (
                result is None
                or result.get("status") != "success"
                or command_failed_without_model_error
            )
            if model_failed:
                failed_models.append(model_name)
                details = (result or {}).get("message") or (
                    f"dbt did not complete {model_name} successfully "
                    f"(exit code {return_code})"
                )
                update_pipeline_run(
                    str(log_db_path),
                    run_ids[model_name],
                    status="failed",
                    error_msg=str(details)[-4000:],
                    dbt_invocation_id=invocation_id,
                    duration_seconds=duration,
                )
                continue

            gap_count = gap_counts[model_name]
            if gap_count:
                models_with_gaps.append(model_name)
                message = (
                    f"{gap_count} unmapped SKU key(s) found"
                    if model_name == "mdm_unmapped"
                    else f"{gap_count} unmapped Panda store(s) found"
                )
                row_status = "needs_mapping"
            else:
                message = None
                row_status = "success"

            update_pipeline_run(
                str(log_db_path),
                run_ids[model_name],
                status=row_status,
                error_msg=message,
                dbt_invocation_id=invocation_id,
                duration_seconds=duration,
            )

        if failed_models:
            print(f"[MAPPING GAPS FAIL] Check failed for: {', '.join(failed_models)}")
            return "failed"
        if models_with_gaps:
            print(f"[MAPPING GAPS] Gaps found by: {', '.join(models_with_gaps)}")
            return "needs_mapping"

        print(f"[MAPPING GAPS] No gaps found for {retailer} {month}-{year}")
        return "success"

    except Exception as exc:
        duration = time.perf_counter() - started
        error_message = f"{type(exc).__name__}: {exc}"
        for run_id in run_ids.values():
            update_pipeline_run(
                str(log_db_path),
                run_id,
                status="failed",
                error_msg=error_message,
                dbt_invocation_id=invocation_id,
                duration_seconds=duration,
            )
        print(f"[MAPPING GAPS FAIL] {error_message}")
        return "failed"


def main() -> int:
    os.chdir(PROJECT_DIR)
    parser = argparse.ArgumentParser(description="Test pipeline with one dbt month run")
    parser.add_argument("--retailer", choices=list(ADAPTERS.keys()))
    parser.add_argument("--year", type=int)
    parser.add_argument("--month", type=str)
    parser.add_argument("--resume-p-id", type=str)
    parser.add_argument("--config", default="config/schemas")
    parser.add_argument("--settings", default="config/settings.yaml")
    args = parser.parse_args()

    if args.resume_p_id is None:
        if not args.retailer or args.year is None or not args.month:
            parser.error("--retailer, --year, and --month are required for a new run")
        try:
            args.month = normalize_month_label(args.month)
        except ValueError as exc:
            parser.error(str(exc))
    elif any(value is not None for value in (args.retailer, args.year, args.month)):
        parser.error("When using --resume-p-id, omit --retailer, --year, and --month")

    settings_path = Path(args.settings).expanduser().resolve()
    config_path = Path(args.config).expanduser().resolve()
    with settings_path.open(encoding="utf-8") as settings_file:
        settings = yaml.safe_load(settings_file)

    db_path = Path(settings["duckdb"]["path"]).expanduser().resolve()
    silver_dir = Path(settings["output"]["silver"]).expanduser().resolve()

    if args.resume_p_id is not None:
        resume_context = get_mapping_resume_context(db_path, args.resume_p_id)
        if resume_context is None:
            print(
                f"Cannot resume pipeline {args.resume_p_id}: it has no latest "
                "mapping-gap stage waiting for mapping updates."
            )
            return 1
        args.retailer, args.year, args.month, source_file_name = resume_context
        p_id = args.resume_p_id
        print(
            f"Resuming pipeline {p_id}: {args.retailer} "
            f"{args.month} {args.year} from mapping load"
        )
    else:
        process_fn = ADAPTERS[args.retailer]
        print(f"Processing {args.retailer} {args.year} - {args.month}")
        p_id = next_pipeline_id(str(db_path))
        print(f"Pipeline run ID: {p_id}")
        process_fn(args.year, args.month, str(config_path), str(settings_path), p_id=p_id)

        # Refresh every retailer view before rebuilding the unified Silver view.
        refresh_silver_views(str(db_path), str(silver_dir))
        build_unified_silver(str(db_path))

        transform_succeeded, source_file_name = silver_transform_succeeded(
            db_path, p_id, args.retailer, args.year, args.month
        )
        if not transform_succeeded:
            return 1

    for model_name in DBT_LOAD_MAPPING_MODELS:
        load_ok = run_dbt_model_stage(
            log_db_path=db_path,
            retailer=args.retailer,
            year=args.year,
            month=args.month,
            model_name=model_name,
            stage_name=DBT_LOAD_MAPPING_STAGE,
            p_id=p_id,
            source_file_name=source_file_name,
            exclude=("sku_join_reconciliation",),
        )
        if not load_ok:
            return 1

    gap_check = run_mapping_gap_stage(
        log_db_path=db_path,
        retailer=args.retailer,
        year=args.year,
        month=args.month,
        p_id=p_id,
        source_file_name=source_file_name,
    )
    if gap_check == "needs_mapping":
        return 2
    if gap_check != "success":
        return 1

    mapping_ok = run_dbt_model_stage(
        log_db_path=db_path,
        retailer=args.retailer,
        year=args.year,
        month=args.month,
        model_name=DBT_MAPPING_MODEL,
        stage_name=DBT_MAPPING_STAGE,
        p_id=p_id,
        source_file_name=source_file_name,
        dbt_vars={
            "month": args.month,
            "year": args.year,
            "retailer": args.retailer,
        },
    )
    if not mapping_ok:
        return 1

    for model_name in DBT_DIMENSION_MODELS:
        dimension_ok = run_dbt_model_stage(
            log_db_path=db_path,
            retailer=args.retailer,
            year=args.year,
            month=args.month,
            model_name=model_name,
            stage_name=DBT_DIMENSION_STAGE,
            p_id=p_id,
            source_file_name=source_file_name,
        )
        if not dimension_ok:
            return 1

    for model_name in DBT_FACT_MODELS:
        fact_ok = run_dbt_model_stage(
            log_db_path=db_path,
            retailer=args.retailer,
            year=args.year,
            month=args.month,
            model_name=model_name,
            stage_name=DBT_FACT_STAGE,
            p_id=p_id,
            source_file_name=source_file_name,
        )
        if not fact_ok:
            return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
