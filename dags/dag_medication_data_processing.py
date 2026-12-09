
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

WINDOWS_PROJECT_PATH = (
    r"C:\Users\Dell\healthcare-data-engineering"
)

PYTHON_EXE = (
    r"C:\Users\Dell\healthcare-data-engineering"
    r"\.venv\Scripts\python.exe"
)

SOURCE_FILE = PROJECT_PATH / "data/source/medications/medication_orders_messy.csv"
PATIENT_FILE = PROJECT_PATH / "data/processed/patient_master.csv"
OUTPUT_FILE = PROJECT_PATH / "data/processed/medication_orders.csv"
PIPELINE_FILE = PROJECT_PATH / "pipelines/batch/medication_orders_pipeline.py"


with DAG(
    dag_id="dag_medication_data_processing",
    description="Healthcare medication orders batch processing and BigQuery loading",
    start_date=pendulum.datetime(2026, 12, 7, tz="Asia/Kolkata"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "healthcare-data-engineering",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["healthcare", "medication", "pyspark", "bigquery"],
) as dag:

    def check_medication_source_files():

        required_files = [
            SOURCE_FILE,
            PATIENT_FILE,
            PIPELINE_FILE,
        ]

        missing_files = [
            str(file)
            for file in required_files
            if not file.exists()
        ]

        if missing_files:
            raise FileNotFoundError(
                f"Required files are missing: {missing_files}"
            )

        print("All medication source and pipeline files are available.")

    check_sources = PythonOperator(
        task_id="check_medication_source_files",
        python_callable=check_medication_source_files,
    )

    pipeline_script = f"""
& '{PYTHON_EXE}' '{WINDOWS_PROJECT_PATH}\\pipelines\\batch\\medication_orders_pipeline.py'

if ($LASTEXITCODE -ne 0) {{
    exit $LASTEXITCODE
}}

Write-Output "Medication pipeline executed successfully."
"""

    encoded_pipeline_script = base64.b64encode(
        pipeline_script.encode("utf-16le")
    ).decode("ascii")

    execute_pipeline = BashOperator(
        task_id="execute_medication_data_pipeline",
        bash_command=(
            "powershell.exe -NoProfile -NonInteractive "
            "-ExecutionPolicy Bypass "
            f"-EncodedCommand {encoded_pipeline_script}"
        ),
        execution_timeout=timedelta(minutes=30),
    )

    load_script = f"""
& bq load --project_id={PROJECT_ID} --replace --source_format=CSV --skip_leading_rows=1 --autodetect {PROJECT_ID}:silver.medication_orders '{WINDOWS_PROJECT_PATH}\\data\\processed\\medication_orders.csv'

if ($LASTEXITCODE -ne 0) {{
    exit $LASTEXITCODE
}}

Write-Output "Medication orders loaded to BigQuery successfully."
"""

    encoded_load_script = base64.b64encode(
        load_script.encode("utf-16le")
    ).decode("ascii")

    load_to_bigquery = BashOperator(
        task_id="load_medication_orders_to_bigquery",
        bash_command=(
            "powershell.exe -NoProfile -NonInteractive "
            "-ExecutionPolicy Bypass "
            f"-EncodedCommand {encoded_load_script}"
        ),
        execution_timeout=timedelta(minutes=15),
    )

    verification_script = f"""
$ErrorActionPreference = "Stop"

$tick = [char]96
$sql = "SELECT COUNT(*) AS total_records FROM ${{tick}}{PROJECT_ID}.silver.medication_orders${{tick}}"

$result = bq query --project_id={PROJECT_ID} --use_legacy_sql=false --format=csv "$sql"

if ($LASTEXITCODE -ne 0) {{
    throw "BigQuery verification query failed"
}}

$rows = $result | ConvertFrom-Csv
$count = [int]$rows[0].total_records

Write-Output "Medication orders records in BigQuery: $count"

if ($count -le 0) {{
    throw "Medication orders table is empty"
}}

Write-Output "Medication orders BigQuery verification successful"
"""

    encoded_script = base64.b64encode(
        verification_script.encode("utf-16le")
    ).decode("ascii")

    verify_table = BashOperator(
        task_id="verify_silver_medication_orders",
        bash_command=(
            "powershell.exe -NoProfile -NonInteractive "
            "-ExecutionPolicy Bypass "
            f"-EncodedCommand {encoded_script}"
        ),
        execution_timeout=timedelta(minutes=10),
    )

    (
        check_sources
        >> execute_pipeline
        >> load_to_bigquery
        >> verify_table
    )
