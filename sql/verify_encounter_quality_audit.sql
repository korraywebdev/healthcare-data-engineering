SELECT
    pipeline_name,
    rule_name,
    records_checked,
    records_passed,
    records_failed,
    failure_rate,
    audit_status
FROM `gcp-project-2-511512.healthcare_audit.data_quality_audit`
WHERE execution_id = 'e89f260b-ca08-41fe-a376-0958405ff635';