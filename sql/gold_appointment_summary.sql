CREATE TABLE `gcp-project-2-511512.gold.appointment_summary`
AS

WITH appointment_metrics AS
(
    SELECT
        hospital_id,
        department,
        appointment_type,

        COUNT(*) AS total_appointments,

        COUNT(DISTINCT patient_id) AS unique_patients,

        COUNTIF(
            appointment_status = 'Completed'
        ) AS completed_appointments,

        COUNTIF(
            appointment_status = 'Cancelled'
        ) AS cancelled_appointments,

        COUNTIF(
            appointment_status = 'No-Show'
        ) AS no_show_appointments,

        COUNTIF(
            appointment_status = 'Scheduled'
        ) AS scheduled_appointments,

        MIN(appointment_date) AS first_appointment_date,

        MAX(appointment_date) AS last_appointment_date

    FROM `gcp-project-2-511512.silver.appointments`

    GROUP BY
        hospital_id,
        department,
        appointment_type
)

SELECT
    hospital_id,
    department,
    appointment_type,

    total_appointments,
    unique_patients,

    completed_appointments,
    cancelled_appointments,
    no_show_appointments,
    scheduled_appointments,

    SAFE_DIVIDE(
        cancelled_appointments,
        total_appointments
    ) * 100 AS cancellation_rate,

    SAFE_DIVIDE(
        no_show_appointments,
        total_appointments
    ) * 100 AS no_show_rate,

    first_appointment_date,
    last_appointment_date

FROM appointment_metrics;