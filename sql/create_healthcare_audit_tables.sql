-- 1. Pipeline Execution Audit
CREATE TABLE IF NOT EXISTS
`gcp-project-2-511512.healthcare_audit.pipeline_execution_audit`
(
    execution_id STRING,
    pipeline_name STRING,
    pipeline_type STRING,
    source_name STRING,
    target_table STRING,
    execution_status STRING,
    start_time TIMESTAMP,
    end_time TIMESTAMP,
    duration_seconds FLOAT64,
    records_read INT64,
    records_written INT64,
    records_rejected INT64,
    duplicates_removed INT64,
    error_message STRING,
    run_date DATE,
    created_at TIMESTAMP
)
PARTITION BY run_date
CLUSTER BY pipeline_name, execution_status;


-- 2. Data Quality Audit
CREATE TABLE IF NOT EXISTS
`gcp-project-2-511512.healthcare_audit.data_quality_audit`
(
    audit_id STRING,
    pipeline_name STRING,
    source_table STRING,
    target_table STRING,
    rule_name STRING,
    rule_description STRING,
    records_checked INT64,
    records_passed INT64,
    records_failed INT64,
    failure_rate FLOAT64,
    audit_status STRING,
    execution_time TIMESTAMP,
    execution_id STRING
)
PARTITION BY DATE(execution_time)
CLUSTER BY pipeline_name, audit_status;


-- 3. Pipeline Error Logs
CREATE TABLE IF NOT EXISTS
`gcp-project-2-511512.healthcare_audit.pipeline_error_logs`
(
    error_id STRING,
    execution_id STRING,
    pipeline_name STRING,
    error_stage STRING,
    error_type STRING,
    error_message STRING,
    error_timestamp TIMESTAMP,
    source_file STRING,
    target_table STRING,
    retry_count INT64
)
PARTITION BY DATE(error_timestamp)
CLUSTER BY pipeline_name, error_type;


-- 4. Near Real-Time Event Audit
CREATE TABLE IF NOT EXISTS
`gcp-project-2-511512.healthcare_audit.nrt_event_audit`
(
    event_id STRING,
    pipeline_name STRING,
    source_topic STRING,
    target_table STRING,
    event_timestamp TIMESTAMP,
    processing_timestamp TIMESTAMP,
    processing_status STRING,
    error_message STRING,
    processing_latency_ms INT64,
    event_date DATE
)
PARTITION BY event_date
CLUSTER BY pipeline_name, processing_status;