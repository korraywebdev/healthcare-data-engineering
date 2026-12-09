import base64
from datetime import timedelta
from pathlib import Path

import pendulum

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.bash import BashOperator


PROJECT_ID = "gcp-project-2-511512"

PROJECT_PATH = Path(
    "/mnt/c/Users/Dell/healthcare-data-engineering"
)

SOURCE_FILE = (
    PROJECT_PATH
    / "data/source/laboratory/lab_results_messy.csv"
)

PATIENT_MASTER_FILE = (
    PROJECT_PATH
    / "data/processed/patient_master.csv"
)

ENCOUNTER_FILE = (
    PROJECT_PATH
    / "data/processed/patient_encounters.csv"
)

OUTPUT_FILE = (
    PROJECT_PATH
    / "data/processed/lab_results.csv"
)

WINDOWS_PROJECT = (
    r"C:\Users\Dell\healthcare-data-engineering"
)

PYTHON_EXE = (
    WINDOWS_PROJECT
    + r"\.venv\Scripts\python.exe"
)

PIPELINE_SCRIPT = (
    WINDOWS_PROJECT
    + r"\pipelines\batch\lab_results_pipeline.py"
)

WINDOWS_OUTPUT = (
    WINDOWS_PROJECT
    + r"\data\processed\lab_results.csv"
)


def check_source_files():

    required_files = [
        SOURCE_FILE,
        PATIENT_MASTER_FILE,
        ENCOUNTER_FILE,
    ]

    for file_path in required_files:

        if not file_path.exists():
            raise FileNotFoundError(
                f"Required file not found: {file_path}"
            )

        if file_path.stat().st_size == 0:
            raise ValueError(
                f"Required file is empty: {file_path}"
            )

        print(f"File verified: {file_path}")


with DAG(
    dag_id="dag_lab_results_processing",

    description=(
        "Process laboratory results using PySpark "
        "and load validated records into BigQuery Silver"
    ),

    start_date=pendulum.datetime(
        2026, 12, 7, tz="Asia/Kolkata"
    ),

    schedule=None,
    catchup=False,
    max_active_runs=1,

    default_args={
        "owner": "healthcare-data-engineering",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
    },

    tags=[
        "healthcare",
        "laboratory",
        "pyspark",
        "bigquery",
        "silver",
    ],

) as dag:

    check_source = PythonOperator(
        task_id="check_lab_source_files",
        python_callable=check_source_files,
    )

    execute_pipeline = BashOperator(
        task_id="execute_lab_results_pipeline",

        bash_command=(
            "powershell.exe -NoProfile -NonInteractive "
            "-ExecutionPolicy Bypass -Command "
            "\"& { "
            f"& '{PYTHON_EXE}' '{PIPELINE_SCRIPT}'; "
            "if ($LASTEXITCODE -ne 0) "
            "{ exit $LASTEXITCODE }; "
            "exit 0 "
            "}\""
        ),

        execution_timeout=timedelta(minutes=45),
    )

    load_bigquery = BashOperator(
        task_id="load_lab_results_to_bigquery",

        bash_command=(
            "powershell.exe -NoProfile -NonInteractive "
            "-ExecutionPolicy Bypass -Command "
            "\"& { "
            "bq load "
            f"--project_id={PROJECT_ID} "
            "--replace "
            "--source_format=CSV "
            "--skip_leading_rows=1 "
            "--autodetect "
            f"{PROJECT_ID}:silver.lab_results "
            f"'{WINDOWS_OUTPUT}'; "
            "if ($LASTEXITCODE -ne 0) "
            "{ exit $LASTEXITCODE }; "
            "exit 0 "
            "}\""
        ),

        execution_timeout=timedelta(minutes=20),
    )

    verification_script = f"""
$tick = [char]96
$sql = "SELECT COUNT(*) AS total_records FROM ${{tick}}{PROJECT_ID}.silver.lab_results${{tick}}"

$result = bq query --project_id={PROJECT_ID} --use_legacy_sql=false --format=csv $sql

if ($LASTEXITCODE -ne 0) {{
    exit $LASTEXITCODE
}}

$countLine = $result[-1].Trim()

if ($countLine -notmatch '^[1-9][0-9]*$') {{
    Write-Error "BigQuery verification failed. Record count: $countLine"
    exit 1
}}

Write-Output "BigQuery verification successful. Records found: $countLine"
"""

    encoded_script = base64.b64encode(
        verification_script.encode("utf-16le")
    ).decode("ascii")

    verify_bigquery = BashOperator(
        task_id="verify_silver_lab_results",

        bash_command=(
            "powershell.exe -NoProfile -NonInteractive "
            "-ExecutionPolicy Bypass "
            f"-EncodedCommand {encoded_script}"
        ),

        execution_timeout=timedelta(minutes=10),
    )

    (
        check_source
        >> execute_pipeline
        >> load_bigquery
        >> verify_bigquery
    )
