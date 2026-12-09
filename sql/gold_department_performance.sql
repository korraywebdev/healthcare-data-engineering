CREATE TABLE `gcp-project-2-511512.gold.department_performance` AS

SELECT
    hospital_id,
    department,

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
        AS unique_patients,

    ROUND(
        AVG(
            CASE
                WHEN encounter_type = 'Inpatient'
                     AND encounter_status = 'Completed'
                     AND discharge_date >= admission_date
                THEN DATE_DIFF(discharge_date, admission_date, DAY)
            END
        ),
        2
    ) AS avg_length_of_stay

FROM `gcp-project-2-511512.silver.patient_encounters`

GROUP BY
    hospital_id,
    department;