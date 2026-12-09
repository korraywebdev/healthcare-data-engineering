CREATE TABLE `gcp-project-2-511512.gold.medication_usage_summary`
AS

SELECT
    hospital_id,

    medication_category,

    medication_name,

    COUNT(*) AS total_orders,

    COUNT(DISTINCT patient_id) AS unique_patients,

    COUNTIF(
        order_status = 'Active'
    ) AS active_orders,

    COUNTIF(
        order_status = 'Completed'
    ) AS completed_orders,

    COUNTIF(
        order_status = 'Discontinued'
    ) AS discontinued_orders,

    MIN(prescription_date) AS first_prescription_date,

    MAX(prescription_date) AS last_prescription_date

FROM
    `gcp-project-2-511512.silver.medication_orders`

GROUP BY
    hospital_id,
    medication_category,
    medication_name;