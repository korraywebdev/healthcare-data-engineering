SELECT
    execution_id,
    pipeline_name,
    execution_status,
    records_read,
    records_written,
    records_rejected,
    duplicates_removed,
    duration_seconds
FROM `gcp-project-2-511512.healthcare_audit.pipeline_execution_audit`
WHERE execution_id = 'e89f260b-ca08-41fe-a376-0958405ff635';