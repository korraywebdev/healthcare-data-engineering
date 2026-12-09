
import base64
import json
import subprocess
from datetime import timedelta
from pathlib import Path

import pendulum

from airflow.sdk import DAG
from airflow.exceptions import AirflowException
from airflow.providers.standard.operators.python import PythonOperator


PROJECT_ID = "gcp-project-2-511512"

PROJECT_PATH = Path(
    "/mnt/c/Users/Dell/healthcare-data-engineering"
)

WINDOWS_PROJECT_PATH = (
    r"C:\Users\Dell\healthcare-data-engineering"
)

SQL_FILE = (
    PROJECT_PATH
    / "sql"
    / "healthcare_nrt_monitoring.sql"
)

WINDOWS_SQL_FILE = (
    WINDOWS_PROJECT_PATH
    + r"\sql\healthcare_nrt_monitoring.sql"
)

EXPECTED_PIPELINES = {
    "nrt_patient_registration_pipeline",
    "nrt_lab_results_pipeline",
    "nrt_patient_vitals_pipeline",
}

FRESHNESS_THRESHOLD_MINUTES = 60

LATENCY_THRESHOLD_MS = 60000


def collect_nrt_metrics():

    if not SQL_FILE.exists():
        raise FileNotFoundError(
            f"NRT monitoring SQL file not found: {SQL_FILE}"
        )

    powershell_script = f"""
$ErrorActionPreference = "Stop"

$sql = Get-Content -Raw '{WINDOWS_SQL_FILE}'

$result = $sql | bq query --project_id={PROJECT_ID} --use_legacy_sql=false --format=json

if ($LASTEXITCODE -ne 0) {{
    exit $LASTEXITCODE
}}

$result
"""

    encoded_script = base64.b64encode(
        powershell_script.encode("utf-16le")
    ).decode("ascii")

    command = [
        "powershell.exe",
        "-NoProfile",
        "-NonInteractive",
        "-ExecutionPolicy",
        "Bypass",
        "-EncodedCommand",
        encoded_script,
    ]

    result = subprocess.run(
        command,
        capture_output=True,
        text=True,
        timeout=120,
    )

    if result.returncode != 0:
        raise AirflowException(
            f"BigQuery monitoring query failed: {result.stderr}"
        )

    try:
        metrics = json.loads(result.stdout)
    except json.JSONDecodeError as exc:
        raise AirflowException(
            f"Unable to parse BigQuery JSON output: {result.stdout}"
        ) from exc

    if not metrics:
        raise AirflowException(
            "No NRT monitoring records found."
        )

    print(f"Retrieved {len(metrics)} NRT pipeline records.")

    return metrics


def evaluate_pipeline_health(**context):

    ti = context["ti"]

    metrics = ti.xcom_pull(
        task_ids="collect_nrt_metrics"
    )

    if not metrics:
        raise AirflowException(
            "No monitoring metrics received."
        )

    actual_pipelines = {
        row["pipeline_name"]
        for row in metrics
    }

    missing_pipelines = (
        EXPECTED_PIPELINES - actual_pipelines
    )

    if missing_pipelines:
        raise AirflowException(
            f"Missing NRT pipelines: {missing_pipelines}"
        )

    warnings = []
    total_success = 0
    total_rejected = 0
    total_failed = 0

    print("\n========== NRT HEALTH REPORT ==========\n")

    for row in metrics:

        pipeline = row["pipeline_name"]

        success = int(row["successful_events"])
        rejected = int(row["rejected_events"])
        failed = int(row["failed_events"])

        avg_latency = float(
            row["avg_latency_ms"] or 0
        )

        max_latency = int(
            row["max_latency_ms"] or 0
        )

        minutes_stale = int(
            row["minutes_since_last_processing"]
        )

        total_success += success
        total_rejected += rejected
        total_failed += failed

        print(f"Pipeline: {pipeline}")
        print(f"Successful events: {success}")
        print(f"Rejected events: {rejected}")
        print(f"Failed events: {failed}")
        print(f"Average latency: {avg_latency:.2f} ms")
        print(f"Maximum latency: {max_latency} ms")
        print(f"Minutes since last processing: {minutes_stale}")

        if minutes_stale > FRESHNESS_THRESHOLD_MINUTES:

            warnings.append(
                f"{pipeline}: Data is stale "
                f"({minutes_stale} minutes)."
            )

        if avg_latency > LATENCY_THRESHOLD_MS:

            warnings.append(
                f"{pipeline}: High average processing latency "
                f"({avg_latency:.2f} ms)."
            )

        if failed > 0:

            warnings.append(
                f"{pipeline}: {failed} genuine failed events."
            )

        print("---------------------------------------")

    print("\n========== OVERALL SUMMARY ==========")
    print(f"Total successful events: {total_success}")
    print(f"Total rejected events: {total_rejected}")
    print(f"Total failed events: {total_failed}")

    if warnings:

        print("\nMONITORING WARNINGS:")

        for warning in warnings:
            print(f"WARNING: {warning}")

    else:
        print("\nAll monitoring checks passed.")

    if total_failed > 0:
        raise AirflowException(
            f"NRT monitoring detected {total_failed} failed events."
        )

    print(
        "\nNRT monitoring completed successfully. "
        "Warnings are informational."
    )


with DAG(
    dag_id="dag_healthcare_nrt_monitoring",
    description="Healthcare near-real-time pipeline health monitoring",
    start_date=pendulum.datetime(
        2026, 12, 8, tz="Asia/Kolkata"
    ),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "healthcare-data-engineering",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=[
        "healthcare",
        "NRT",
        "monitoring",
        "bigquery",
    ],
) as dag:

    collect_metrics = PythonOperator(
        task_id="collect_nrt_metrics",
        python_callable=collect_nrt_metrics,
    )

    evaluate_health = PythonOperator(
        task_id="evaluate_pipeline_health",
        python_callable=evaluate_pipeline_health,
    )

    collect_metrics >> evaluate_health
