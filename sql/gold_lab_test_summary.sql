CREATE TABLE `gcp-project-2-511512.gold.lab_test_summary` AS

SELECT
    hospital_id,
    test_category,
    test_name,

    COUNT(*) AS total_tests,

    COUNTIF(result_status = 'Normal')
        AS normal_results,

    COUNTIF(result_status = 'Abnormal')
        AS abnormal_results,

    COUNTIF(result_status = 'Critical')
        AS critical_results,

    ROUND(AVG(result_value), 2)
        AS average_result_value,

    MIN(result_value)
        AS minimum_result_value,

    MAX(result_value)
        AS maximum_result_value,

    COUNT(DISTINCT patient_id)
        AS unique_patients

FROM `gcp-project-2-511512.silver.lab_results`

GROUP BY
    hospital_id,
    test_category,
    test_name;
