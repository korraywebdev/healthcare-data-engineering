SELECT
    audit_id,
    pipeline_name,
    rule_name,
    records_checked,
    records_passed,
    records_failed,
    failure_rate,
    audit_status,
    execution_id
FROM
    `gcp-project-2-511512.healthcare_audit.data_quality_audit`
WHERE
    execution_id = 'f4814384-3f7d-42b2-bc7f-521bbc64ccd9';