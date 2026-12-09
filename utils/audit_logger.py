import subprocess
import uuid

from datetime import datetime, timezone


# ==================================================
# HEALTHCARE AUDIT LOGGER
# ==================================================

PROJECT_ID = "gcp-project-2-511512"

EXECUTION_TABLE = (
    f"{PROJECT_ID}.healthcare_audit."
    "pipeline_execution_audit"
)

DQ_TABLE = (
    f"{PROJECT_ID}.healthcare_audit."
    "data_quality_audit"
)

ERROR_TABLE = (
    f"{PROJECT_ID}.healthcare_audit."
    "pipeline_error_logs"
)


# ==================================================
# HELPER: SQL VALUE FORMATTING
# ==================================================

def sql_value(value):

    if value is None:
        return "NULL"

    escaped = str(value).replace("'", "''")

    return f"'{escaped}'"


# ==================================================
# HELPER: EXECUTE BIGQUERY SQL
# ==================================================

def run_bigquery(sql):

    result = subprocess.run(
        [
            "cmd.exe",
            "/c",
            "bq query --use_legacy_sql=false --format=none"
        ],
        input=sql,
        text=True,
        capture_output=True,
        check=True
    )

    return result


# ==================================================
# AUDIT LOGGER CLASS
# ==================================================

class AuditLogger:

    def __init__(
        self,
        pipeline_name,
        pipeline_type,
        source_name,
        target_table
    ):

        self.pipeline_name = pipeline_name
        self.pipeline_type = pipeline_type
        self.source_name = source_name
        self.target_table = target_table

        self.execution_id = str(uuid.uuid4())

        self.start_time = datetime.now(timezone.utc)

        self.records_read = 0
        self.records_written = 0
        self.records_rejected = 0
        self.duplicates_removed = 0

        self.started = False

        print("\n========== AUDIT LOGGER ==========")

        print("Pipeline:", self.pipeline_name)
        print("Execution ID:", self.execution_id)

    # ==================================================
    # 1. START EXECUTION
    # ==================================================

    def start(self):

        sql = f"""
        INSERT INTO `{EXECUTION_TABLE}`
        (
            execution_id,
            pipeline_name,
            pipeline_type,
            source_name,
            target_table,
            execution_status,
            start_time,
            records_read,
            records_written,
            records_rejected,
            duplicates_removed,
            run_date,
            created_at
        )
        VALUES
        (
            {sql_value(self.execution_id)},
            {sql_value(self.pipeline_name)},
            {sql_value(self.pipeline_type)},
            {sql_value(self.source_name)},
            {sql_value(self.target_table)},
            'STARTED',
            TIMESTAMP('{self.start_time.isoformat()}'),
            0,
            0,
            0,
            0,
            DATE('{self.start_time.date()}'),
            CURRENT_TIMESTAMP()
        )
        """

        run_bigquery(sql)

        self.started = True

        print("Audit status: STARTED")

    # ==================================================
    # 2. UPDATE PIPELINE METRICS
    # ==================================================

    def set_metrics(
        self,
        records_read=0,
        records_written=0,
        records_rejected=0,
        duplicates_removed=0
    ):

        self.records_read = records_read
        self.records_written = records_written
        self.records_rejected = records_rejected
        self.duplicates_removed = duplicates_removed

    # ==================================================
    # 3. COMPLETE EXECUTION
    # ==================================================

    def complete(self):

        if not self.started:
            raise RuntimeError(
                "Cannot complete audit before starting it."
            )

        end_time = datetime.now(timezone.utc)

        duration = (
            end_time - self.start_time
        ).total_seconds()

        sql = f"""
        UPDATE `{EXECUTION_TABLE}`
        SET
            execution_status = 'SUCCESS',
            end_time = TIMESTAMP('{end_time.isoformat()}'),
            duration_seconds = {duration},
            records_read = {self.records_read},
            records_written = {self.records_written},
            records_rejected = {self.records_rejected},
            duplicates_removed = {self.duplicates_removed},
            error_message = NULL
        WHERE execution_id = {sql_value(self.execution_id)}
        """

        run_bigquery(sql)

        print("Audit status: SUCCESS")
        print("Duration:", round(duration, 2), "seconds")

    # ==================================================
    # 4. DATA QUALITY AUDIT
    # ==================================================

    def log_data_quality(
        self,
        rule_name,
        rule_description,
        records_checked,
        records_passed,
        records_failed
    ):

        audit_id = str(uuid.uuid4())

        execution_time = datetime.now(timezone.utc)

        failure_rate = (
            records_failed / records_checked * 100
            if records_checked > 0
            else 0
        )

        audit_status = (
            "PASSED"
            if records_failed == 0
            else "COMPLETED"
        )

        sql = f"""
        INSERT INTO `{DQ_TABLE}`
        (
            audit_id,
            pipeline_name,
            source_table,
            target_table,
            rule_name,
            rule_description,
            records_checked,
            records_passed,
            records_failed,
            failure_rate,
            audit_status,
            execution_time,
            execution_id
        )
        VALUES
        (
            {sql_value(audit_id)},
            {sql_value(self.pipeline_name)},
            {sql_value(self.source_name)},
            {sql_value(self.target_table)},
            {sql_value(rule_name)},
            {sql_value(rule_description)},
            {records_checked},
            {records_passed},
            {records_failed},
            {failure_rate},
            {sql_value(audit_status)},
            TIMESTAMP('{execution_time.isoformat()}'),
            {sql_value(self.execution_id)}
        )
        """

        run_bigquery(sql)

        print("Data quality audit inserted.")
        print("Failure rate:", round(failure_rate, 2), "%")

    # ==================================================
    # 5. PIPELINE ERROR LOGGING
    # ==================================================

    def log_error(
        self,
        error_message,
        error_stage="PIPELINE_PROCESSING",
        error_type="PIPELINE_EXECUTION_ERROR",
        source_file=None,
        retry_count=0
    ):

        error_id = str(uuid.uuid4())

        error_time = datetime.now(timezone.utc)

        sql = f"""
        INSERT INTO `{ERROR_TABLE}`
        (
            error_id,
            execution_id,
            pipeline_name,
            error_stage,
            error_type,
            error_message,
            error_timestamp,
            source_file,
            target_table,
            retry_count
        )
        VALUES
        (
            {sql_value(error_id)},
            {sql_value(self.execution_id)},
            {sql_value(self.pipeline_name)},
            {sql_value(error_stage)},
            {sql_value(error_type)},
            {sql_value(str(error_message)[:5000])},
            TIMESTAMP('{error_time.isoformat()}'),
            {sql_value(source_file or self.source_name)},
            {sql_value(self.target_table)},
            {retry_count}
        )
        """

        run_bigquery(sql)

        print("Pipeline error logged.")

    # ==================================================
    # 6. MARK EXECUTION AS FAILED
    # ==================================================

    def fail(self, error_message):

        if not self.started:
            print(
                "Execution audit was not started. "
                "Cannot update execution status."
            )
            return

        end_time = datetime.now(timezone.utc)

        duration = (
            end_time - self.start_time
        ).total_seconds()

        sql = f"""
        UPDATE `{EXECUTION_TABLE}`
        SET
            execution_status = 'FAILED',
            end_time = TIMESTAMP('{end_time.isoformat()}'),
            duration_seconds = {duration},
            records_read = {self.records_read},
            records_written = {self.records_written},
            records_rejected = {self.records_rejected},
            duplicates_removed = {self.duplicates_removed},
            error_message = {sql_value(str(error_message)[:5000])}
        WHERE execution_id = {sql_value(self.execution_id)}
        """

        run_bigquery(sql)

        print("Audit status: FAILED")