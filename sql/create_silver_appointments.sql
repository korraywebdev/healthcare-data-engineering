CREATE TABLE `gcp-project-2-511512.silver.appointments`
(
    appointment_id STRING NOT NULL,
    patient_id STRING NOT NULL,
    hospital_id STRING,
    department STRING,
    doctor_id STRING,
    appointment_type STRING,
    appointment_date DATE,
    appointment_time STRING,
    appointment_status STRING,
    booking_date DATE,
    cancellation_reason STRING
);