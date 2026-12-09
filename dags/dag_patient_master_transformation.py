from datetime import timedelta

import pendulum

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


PROJECT_ID = "gcp-project-2-511512"

SQL_FILE = (
    r"C:\Users\Dell\healthcare-data-engineering"
    r"\sql\gold_patient_summary.sql"
)


with DAG(
    dag_id="dag_patient_master_transformation",
    description="Transform Silver patient data into Gold patient summary",
    start_date=pendulum.datetime(2026, 12, 6, tz="Asia/Kolkata"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "healthcare-data-engineering",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["healthcare", "patient", "gold", "bigquery", "transformation"],
) as dag:

    execute_gold_transformation = BashOperator(
        task_id="execute_gold_patient_summary",
        bash_command=(
            "powershell.exe -NoProfile -NonInteractive "
            "-ExecutionPolicy Bypass -Command "
            "'& { "
            '$sql = Get-Content -Raw "{{ params.sql_file }}"; '
            "$sql | bq query "
            "--project_id={{ params.project_id }} "
            "--use_legacy_sql=false; "
            "if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE } "
            "}'"
        ),
        params={
            "sql_file": SQL_FILE,
            "project_id": PROJECT_ID,
        },
        execution_timeout=timedelta(minutes=30),
    )

    verify_gold_table = BashOperator(
        task_id="verify_gold_patient_summary",
        bash_command=(
            "powershell.exe -NoProfile -NonInteractive "
            "-ExecutionPolicy Bypass -Command "
            "'& { "
            'bq query --project_id={{ params.project_id }} '
            '--use_legacy_sql=false '
            '"SELECT COUNT(*) AS total_records '
            'FROM `{{ params.project_id }}.gold.patient_summary` '
            'HAVING COUNT(*) > 0"; '
            "if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE } "
            "}'"
        ),
        params={
            "project_id": PROJECT_ID,
        },
        execution_timeout=timedelta(minutes=10),
    )

    execute_gold_transformation >> verify_gold_table
