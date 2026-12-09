CREATE TABLE `gcp-project-2-511512.gold.hospital_daily_metrics` AS

SELECT
    hospital_id,
    admission_date,

    COUNT(*) AS total_encounters,

    COUNTIF(encounter_status = 'Completed')
        AS completed_encounters,

    COUNTIF(encounter_status = 'Cancelled')
        AS cancelled_encounters,

    COUNTIF(encounter_status = 'In Progress')
        AS in_progress_encounters,

    COUNTIF(encounter_type = 'Inpatient')
        AS inpatient_encounters,

    COUNTIF(encounter_type = 'Outpatient')
        AS outpatient_encounters,

    COUNTIF(encounter_type = 'Emergency')
        AS emergency_encounters,

    COUNT(DISTINCT patient_id)
        AS unique_patients

FROM `gcp-project-2-511512.silver.patient_encounters`

GROUP BY
    hospital_id,
    admission_date;