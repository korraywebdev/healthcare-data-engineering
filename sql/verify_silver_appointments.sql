SELECT
    COUNT(*) AS total_appointments,
    COUNT(DISTINCT appointment_id) AS unique_appointments,
    COUNTIF(appointment_id IS NULL) AS missing_appointment_ids,
    COUNTIF(patient_id IS NULL) AS missing_patient_ids,
    COUNTIF(appointment_date IS NULL) AS missing_appointment_dates
FROM `gcp-project-2-511512.silver.appointments`;


SELECT
    appointment_status,
    COUNT(*) AS total_appointments
FROM `gcp-project-2-511512.silver.appointments`
GROUP BY appointment_status
ORDER BY appointment_status;


SELECT
    COUNT(*) AS invalid_patient_references
FROM `gcp-project-2-511512.silver.appointments` a
LEFT JOIN `gcp-project-2-511512.silver.patient_master` p
    ON a.patient_id = p.patient_id
WHERE p.patient_id IS NULL;