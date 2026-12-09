SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT medication_order_id) AS unique_medication_ids,
    COUNTIF(
        patient_id IS NULL OR patient_id = ''
    ) AS missing_patient_ids
FROM `gcp-project-2-511512.silver.medication_orders`;