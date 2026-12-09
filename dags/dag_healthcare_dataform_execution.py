import base64
import json
import subprocess
from pathlib import Path
from textwrap import dedent
from datetime import timedelta

import pendulum

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator


# --------------------------------------------------
# PROJECT CONFIGURATION
# --------------------------------------------------

PROJECT_ID = "gcp-project-2-511512"

PROJECT_PATH = Path(
    "/mnt/c/Users/Dell/healthcare-data-engineering"
)

DATAFORM_PATH = (
    PROJECT_PATH / "dataform" / "healthcare_dataform"
)

DATAFORM_PATH_WINDOWS = (
    r"C:\Users\Dell\healthcare-data-engineering"
    r"\dataform\healthcare_dataform"
)

DATAFORM_MODEL = (
    DATAFORM_PATH / "definitions" / "patient_clinical_summary.sqlx"
)

CREDENTIALS_FILE = DATAFORM_PATH / ".df-credentials.json"

TARGET_TABLE = (
    "gcp-project-2-511512."
    "healthcare_dataform.patient_clinical_summary"
)

EXPECTED_PATIENT_COUNT = 992


# --------------------------------------------------
# POWERSHELL EXECUTION HELPER
# --------------------------------------------------

def run_powershell(script):

    script = dedent(script)

    encoded_script = base64.b64encode(
        script.encode("utf-16le")
    ).decode("ascii")

    result = subprocess.run(
        [
            "powershell.exe",
            "-NoProfile",
            "-NonInteractive",
            "-ExecutionPolicy",
            "Bypass",
            "-EncodedCommand",
            encoded_script
        ],
        capture_output=True,
        text=True,
        timeout=900,
        cwd="/mnt/c"
    )

    if result.stdout:
        print(result.stdout)

    if result.stderr:
        print(result.stderr)

    if result.returncode != 0:
        raise RuntimeError(
            f"PowerShell execution failed: {result.returncode}"
        )

    return result.stdout.strip()


# --------------------------------------------------
# TASK 1: CHECK DATAFORM PROJECT
# --------------------------------------------------

def check_dataform_project():

    print("Checking Dataform project files...")

    required_files = [
        DATAFORM_PATH / "workflow_settings.yaml",
        DATAFORM_MODEL,
        CREDENTIALS_FILE,
        DATAFORM_PATH / "definitions" / "sources.sqlx",
        DATAFORM_PATH / "definitions" / "encounters_source.sqlx",
        DATAFORM_PATH / "definitions" / "labs_source.sqlx",
        DATAFORM_PATH / "definitions" / "medications_source.sqlx",
        DATAFORM_PATH / "definitions" / "appointments_source.sqlx",
    ]

    for file_path in required_files:

        if not file_path.exists():
            raise FileNotFoundError(
                f"Required file missing: {file_path}"
            )

        print(f"FOUND: {file_path.name}")

    print("\nDataform project validation successful.")


# --------------------------------------------------
# TASK 2: COMPILE DATAFORM
# --------------------------------------------------

def compile_dataform():

    print("Starting Dataform compilation...")

    script = f"""
    $ErrorActionPreference = 'Stop'

    dataform compile '{DATAFORM_PATH_WINDOWS}'

    if ($LASTEXITCODE -ne 0) {{
        exit $LASTEXITCODE
    }}
    """

    run_powershell(script)

    print("Dataform compilation successful.")


# --------------------------------------------------
# TASK 3: EXECUTE DATAFORM
# --------------------------------------------------

def execute_dataform():

    print("Executing Dataform models...")

    script = f"""
    $ErrorActionPreference = 'Stop'

    dataform run '{DATAFORM_PATH_WINDOWS}'

    if ($LASTEXITCODE -ne 0) {{
        exit $LASTEXITCODE
    }}
    """

    run_powershell(script)

    print("Dataform execution completed successfully.")


# --------------------------------------------------
# TASK 4: VERIFY BIGQUERY TABLE
# --------------------------------------------------

def verify_dataform_table():

    print("Verifying Dataform output in BigQuery...")

    script = f"""
    $ErrorActionPreference = 'Stop'

    $sql = 'SELECT COUNT(*) AS total_patients, COUNT(DISTINCT     patient_id) AS unique_patients FROM `{TARGET_TABLE}`'

    $result = & bq query --use_legacy_sql=false --format=prettyjson     $sql
    $bqExitCode = $LASTEXITCODE

    if ($bqExitCode -ne 0) {{
        Write-Output "BigQuery query failed with exit code:     $bqExitCode"
        exit $bqExitCode
    }}

    $result
    """

    output = run_powershell(script)

    metrics = json.loads(output)

    if not metrics:
        raise ValueError("BigQuery returned no verification results.")

    total_patients = int(metrics[0]["total_patients"])
    unique_patients = int(metrics[0]["unique_patients"])

    print(f"Total patients: {total_patients}")
    print(f"Unique patients: {unique_patients}")

    if total_patients == 0:
        raise ValueError("Dataform output table is empty.")

    if total_patients != unique_patients:
        raise ValueError("Duplicate patient records detected.")

    if total_patients != EXPECTED_PATIENT_COUNT:
        raise ValueError(
            f"Expected {EXPECTED_PATIENT_COUNT} patients, "
            f"but found {total_patients}."
        )

    return {
        "total_patients": total_patients,
        "unique_patients": unique_patients,
        "duplicate_patients": total_patients - unique_patients,
        "expected_patients": EXPECTED_PATIENT_COUNT,
        "validation_status": "SUCCESS"
    }

# --------------------------------------------------
# TASK 5: GENERATE DATAFORM REPORT
# --------------------------------------------------

def generate_dataform_report(**context):

    ti = context["ti"]

    metrics = ti.xcom_pull(
        task_ids="verify_dataform_table"
    )

    if not metrics:
        raise ValueError("Verification metrics not available.")

    print("\n========== DATAFORM EXECUTION REPORT ==========")

    print(f"Project ID: {PROJECT_ID}")

    print(f"Target Table: {TARGET_TABLE}")

    print(f"Expected Patients: {metrics['expected_patients']}")

    print(f"Total Patients: {metrics['total_patients']}")

    print(f"Unique Patients: {metrics['unique_patients']}")

    print(f"Duplicate Patients: {metrics['duplicate_patients']}")

    print(f"Validation Status: {metrics['validation_status']}")

    print("================================================")

    print("Healthcare Dataform workflow completed successfully.")


# --------------------------------------------------
# AIRFLOW DAG DEFINITION
# --------------------------------------------------

default_args = {
    "owner": "healthcare-data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=2)
}


with DAG(

    dag_id="dag_healthcare_dataform_execution",

    description="Compile, execute and verify healthcare Dataform models",

    default_args=default_args,

    start_date=pendulum.datetime(
        2026, 12, 9, tz="Asia/Kolkata"
    ),

    schedule=None,

    catchup=False,

    max_active_runs=1,

    tags=[
        "healthcare",
        "dataform",
        "bigquery",
        "data-engineering"
    ]

) as dag:

    check_dataform_project_task = PythonOperator(
        task_id="check_dataform_project",
        python_callable=check_dataform_project
    )

    compile_dataform_task = PythonOperator(
        task_id="compile_dataform",
        python_callable=compile_dataform
    )

    execute_dataform_task = PythonOperator(
        task_id="execute_dataform",
        python_callable=execute_dataform
    )

    verify_dataform_table_task = PythonOperator(
        task_id="verify_dataform_table",
        python_callable=verify_dataform_table
    )

    generate_dataform_report_task = PythonOperator(
        task_id="generate_dataform_report",
        python_callable=generate_dataform_report
    )

    (
        check_dataform_project_task
        >> compile_dataform_task
        >> execute_dataform_task
        >> verify_dataform_table_task
        >> generate_dataform_report_task
    )