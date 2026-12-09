from datetime import timedelta
from pathlib import Path

import pendulum

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.bash import BashOperator


# ==========================================
# PROJECT CONFIGURATION
# ==========================================

PROJECT_PATH = Path(
    "/mnt/c/Users/Dell/healthcare-data-engineering"
)

SOURCE_FILE = (
    PROJECT_PATH
    / "data/source/patients/patient_registration_messy.csv"
)

OUTPUT_FILE = (
    PROJECT_PATH
    / "data/processed/patient_master.csv"
)

AIRFLOW_HOME = Path.home() / "airflow-healthcare" / "airflow_home"


# ==========================================
# TASK 1: CHECK SOURCE FILES
# ==========================================

def check_source_files():

    print("Checking healthcare source files...")

    if not SOURCE_FILE.exists():
        raise FileNotFoundError(
            f"Source file not found: {SOURCE_FILE}"
        )

    if SOURCE_FILE.stat().st_size == 0:
        raise ValueError("Source file is empty.")

    print(f"Source file found: {SOURCE_FILE}")
    print(f"File size: {SOURCE_FILE.stat().st_size} bytes")

    print("Source file validation successful!")


# ==========================================
# TASK 2: EXECUTE PATIENT MASTER PIPELINE
# ==========================================

execute_patient_master_command = r"""
powershell.exe -NoProfile -NonInteractive -ExecutionPolicy Bypass -Command "& 'C:\Users\Dell\healthcare-data-engineering\.venv\Scripts\python.exe' 'C:\Users\Dell\healthcare-data-engineering\pipelines\batch\patient_master_pipeline.py'"
"""


# ==========================================
# TASK 3: VERIFY OUTPUT
# ==========================================

def verify_output_file():

    print("Verifying Patient Master output...")

    if not OUTPUT_FILE.exists():
        raise FileNotFoundError(
            f"Output file not found: {OUTPUT_FILE}"
        )

    if OUTPUT_FILE.stat().st_size == 0:
        raise ValueError("Patient Master output is empty.")

    print(f"Output file: {OUTPUT_FILE}")
    print(f"Output size: {OUTPUT_FILE.stat().st_size} bytes")

    print("Patient Master output verification successful!")


# ==========================================
# DAG DEFINITION
# ==========================================

default_args = {
    "owner": "healthcare-data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}


with DAG(
    dag_id="dag_patient_data_ingestion",

    description=(
        "Healthcare Patient Master data ingestion "
        "and validation workflow"
    ),

    default_args=default_args,

    start_date=pendulum.datetime(
        2026, 12, 6, tz="Asia/Kolkata"
    ),

    schedule=None,

    catchup=False,

    max_active_runs=1,

    tags=[
        "healthcare",
        "patient",
        "batch",
        "bigquery",
        "pyspark"
    ],

) as dag:

    check_source = PythonOperator(
        task_id="check_source_files",
        python_callable=check_source_files,
    )

    execute_pipeline = BashOperator(
        task_id="execute_patient_master",
        bash_command=execute_patient_master_command,
        execution_timeout=timedelta(minutes=45),
    )

    verify_output = PythonOperator(
        task_id="verify_output_file",
        python_callable=verify_output_file,
    )

    pipeline_completed = BashOperator(
        task_id="pipeline_completed",
        bash_command='echo "Healthcare Patient Master pipeline completed successfully!"',
    )

    check_source >> execute_pipeline
    execute_pipeline >> verify_output
    verify_output >> pipeline_completed
