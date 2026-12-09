-- 1. Overall Gold summary validation

SELECT
    COUNT(*) AS total_groups,
    SUM(total_appointments) AS total_appointments,
    SUM(unique_patients) AS total_patient_group_counts,
    SUM(completed_appointments) AS completed_appointments,
    SUM(cancelled_appointments) AS cancelled_appointments,
    SUM(no_show_appointments) AS no_show_appointments,
    SUM(scheduled_appointments) AS scheduled_appointments
FROM `gcp-project-2-511512.gold.appointment_summary`;


-- 2. Appointment status reconciliation

SELECT
    SUM(total_appointments) AS total_appointments,
    SUM(completed_appointments)
      + SUM(cancelled_appointments)
      + SUM(no_show_appointments)
      + SUM(scheduled_appointments) AS status_reconciliation
FROM `gcp-project-2-511512.gold.appointment_summary`;


-- 3. Cancellation and no-show rates

SELECT
    hospital_id,
    department,
    appointment_type,
    total_appointments,
    completed_appointments,
    cancelled_appointments,
    no_show_appointments,
    ROUND(cancellation_rate, 2) AS cancellation_rate,
    ROUND(no_show_rate, 2) AS no_show_rate
FROM `gcp-project-2-511512.gold.appointment_summary`
ORDER BY total_appointments DESC
LIMIT 15;


-- 4. Check invalid appointment counts

SELECT
    COUNTIF(total_appointments <= 0) AS invalid_groups,
    COUNTIF(cancellation_rate < 0 OR cancellation_rate > 100)
        AS invalid_cancellation_rates,
    COUNTIF(no_show_rate < 0 OR no_show_rate > 100)
        AS invalid_no_show_rates
FROM `gcp-project-2-511512.gold.appointment_summary`;