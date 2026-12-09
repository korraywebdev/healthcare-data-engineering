CREATE OR REPLACE TABLE `gcp-project-2-511512.gold.patient_summary` AS

WITH encounter_aggregation AS (
    SELECT
        patient_id,
        COUNT(*) AS total_encounters,
        COUNTIF(encounter_status = 'Completed') AS completed_encounters,
        COUNTIF(encounter_type = 'Inpatient') AS inpatient_encounters,
        COUNTIF(encounter_type = 'Outpatient') AS outpatient_encounters,
        COUNTIF(encounter_type = 'Emergency') AS emergency_encounters,
        MIN(admission_date) AS first_encounter_date,
        MAX(admission_date) AS last_encounter_date
    FROM `gcp-project-2-511512.silver.patient_encounters`
    GROUP BY patient_id
),

laboratory_aggregation AS (
    SELECT
        patient_id,
        COUNT(*) AS total_lab_tests,
        COUNTIF(result_status = 'Abnormal') AS abnormal_lab_results
    FROM `gcp-project-2-511512.silver.lab_results`
    GROUP BY patient_id
)

SELECT
    p.patient_id,
    p.first_name,
    p.last_name,
    p.gender,

    CASE
        WHEN p.date_of_birth IS NULL THEN NULL
        ELSE
            EXTRACT(YEAR FROM CURRENT_DATE())
            - EXTRACT(YEAR FROM p.date_of_birth)
            - IF(
                FORMAT_DATE('%m%d', CURRENT_DATE())
                < FORMAT_DATE('%m%d', p.date_of_birth),
                1,
                0
            )
    END AS age_years,

    p.city,
    p.registration_date,
    p.hospital_id,

    COALESCE(e.total_encounters, 0) AS total_encounters,
    COALESCE(e.completed_encounters, 0) AS completed_encounters,
    COALESCE(e.inpatient_encounters, 0) AS inpatient_encounters,
    COALESCE(e.outpatient_encounters, 0) AS outpatient_encounters,
    COALESCE(e.emergency_encounters, 0) AS emergency_encounters,

    COALESCE(l.total_lab_tests, 0) AS total_lab_tests,
    COALESCE(l.abnormal_lab_results, 0) AS abnormal_lab_results,

    e.first_encounter_date,
    e.last_encounter_date

FROM `gcp-project-2-511512.silver.patient_master` p

LEFT JOIN encounter_aggregation e
    ON p.patient_id = e.patient_id

LEFT JOIN laboratory_aggregation l
    ON p.patient_id = l.patient_id;