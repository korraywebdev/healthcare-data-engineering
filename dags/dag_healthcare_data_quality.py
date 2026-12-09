import base64
import subprocess
from datetime import timedelta
from textwrap import dedent

import pendulum

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator


PROJECT_ID = "gcp-project-2-511512"

SQL_FILE = (
    r"C:\Users\Dell\healthcare-data-engineering"
    r"\sql\healthcare_data_quality_checks.sql"
)


def run_powershell(script):

    script = dedent(script)

    encoded_script = base64.b64encode(
        script.encode("utf-16le")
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
        timeout=300,
    )

    if result.returncode != 0:
        raise RuntimeError(
            f"PowerShell execution failed:\n{result.stderr}\n{result.stdout}"
        )

    print(result.stdout)

    return result.stdout


def check_silver_tables():

    script = f"""
    Set-Location C:\\

    $sql = @'
    ASSERT (
      SELECT COUNT(*)
      FROM `{PROJECT_ID}.region-us.INFORMATION_SCHEMA.TABLES`
      WHERE table_schema = 'silver'
        AND table_name IN (
          'patient_master',
          'patient_encounters',
          'lab_results',
          'medication_orders',
          'appointments'
        )
    ) = 5 AS 'All five Silver tables must exist';

    SELECT 'All five Silver tables are available' AS validation_result;
    '@

    $sql | bq query --project_id={PROJECT_ID} --use_legacy_sql=false --format=prettyjson

    if ($LASTEXITCODE -ne 0) {{
        exit $LASTEXITCODE
    }}
    """

    run_powershell(script)


def execute_data_quality_checks():

    script = f"""
    Set-Location C:\\

    Get-Content -Raw '{SQL_FILE}' |
        bq query --project_id={PROJECT_ID} --use_legacy_sql=false --format=prettyjson

    if ($LASTEXITCODE -ne 0) {{
        exit $LASTEXITCODE
    }}
    """

    run_powershell(script)


def verify_data_quality_results():

    script = f"""
    Set-Location C:\\

    $sql = @'
    DECLARE latest_execution_id STRING DEFAULT (
      SELECT execution_id
      FROM `{PROJECT_ID}.healthcare_audit.data_quality_audit`
      WHERE pipeline_name = 'healthcare_data_quality_pipeline'
      ORDER BY execution_time DESC
      LIMIT 1
    );

    ASSERT (
      SELECT COUNT(*)
      FROM `{PROJECT_ID}.healthcare_audit.data_quality_audit`
      WHERE execution_id = latest_execution_id
    ) = 22 AS 'Expected 22 quality audit records';

    ASSERT (
      SELECT COUNTIF(audit_status = 'FAIL')
      FROM `{PROJECT_ID}.healthcare_audit.data_quality_audit`
      WHERE execution_id = latest_execution_id
    ) = 0 AS 'Data quality failures detected';

    SELECT
      latest_execution_id AS execution_id,
      COUNT(*) AS total_rules,
      COUNTIF(audit_status = 'PASS') AS passed_rules,
      COUNTIF(audit_status = 'FAIL') AS failed_rules
    FROM `{PROJECT_ID}.healthcare_audit.data_quality_audit`
    WHERE execution_id = latest_execution_id;
    '@

    $sql | bq query --project_id={PROJECT_ID} --use_legacy_sql=false --format=prettyjson

    if ($LASTEXITCODE -ne 0) {{
        exit $LASTEXITCODE
    }}
    """

    run_powershell(script)


def generate_quality_report():

    script = f"""
    Set-Location C:\\

    $sql = @'
    WITH latest_execution AS (
      SELECT execution_id
      FROM `{PROJECT_ID}.healthcare_audit.data_quality_audit`
      WHERE pipeline_name = 'healthcare_data_quality_pipeline'
      ORDER BY execution_time DESC
      LIMIT 1
    )

    SELECT
      target_table,
      COUNT(*) AS total_rules,
      COUNTIF(audit_status = 'PASS') AS passed_rules,
      COUNTIF(audit_status = 'FAIL') AS failed_rules,
      SUM(records_checked) AS records_checked,
      SUM(records_failed) AS records_failed,
      ROUND(AVG(failure_rate), 2) AS average_failure_rate
    FROM `{PROJECT_ID}.healthcare_audit.data_quality_audit`
    WHERE execution_id = (SELECT execution_id FROM latest_execution)
    GROUP BY target_table
    ORDER BY target_table;
    '@

    $sql | bq query --project_id={PROJECT_ID} --use_legacy_sql=false --format=prettyjson

    if ($LASTEXITCODE -ne 0) {{
        exit $LASTEXITCODE
    }}
    """

    run_powershell(script)


with DAG(
    dag_id="dag_healthcare_data_quality",
    description="Healthcare Silver Layer Data Quality Framework",
    start_date=pendulum.datetime(
        2026, 12, 8, tz="Asia/Kolkata"
    ),
    schedule=None,
    catchup=False,
    default_args={
        "owner": "healthcare-data-engineering",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    max_active_runs=1,
    tags=["healthcare", "data-quality", "bigquery"],
) as dag:

    check_tables = PythonOperator(
        task_id="check_silver_tables",
        python_callable=check_silver_tables,
    )

    execute_checks = PythonOperator(
        task_id="execute_data_quality_checks",
        python_callable=execute_data_quality_checks,
    )

    verify_results = PythonOperator(
        task_id="verify_data_quality_results",
        python_callable=verify_data_quality_results,
    )

    quality_report = PythonOperator(
        task_id="generate_quality_report",
        python_callable=generate_quality_report,
    )

    check_tables >> execute_checks >> verify_results >> quality_report
