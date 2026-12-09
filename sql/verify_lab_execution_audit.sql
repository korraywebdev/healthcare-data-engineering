SELECT
    execution_id,
    pipeline_name,
    pipeline_type,
    execution_status,
    records_read,
    records_written,
    records_rejected,
    duplicates_removed,
    duration_seconds,
    start_time,
    end_time
FROM
    `gcp-project-2-511512.healthcare_audit.pipeline_execution_audit`
WHERE
    execution_id = 'f4814384-3f7d-42b2-bc7f-521bbc64ccd9';