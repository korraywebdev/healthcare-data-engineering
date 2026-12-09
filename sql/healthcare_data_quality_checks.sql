-- ============================================================
-- HEALTHCARE DATA QUALITY FRAMEWORK
-- Project: gcp-project-2-511512
-- Purpose: Validate five Silver tables and store audit results
-- ============================================================

DECLARE run_id STRING DEFAULT GENERATE_UUID();

INSERT INTO
  `gcp-project-2-511512.healthcare_audit.data_quality_audit`
(
  audit_id,
  pipeline_name,
  source_table,
  target_table,
  rule_name,
  rule_description,
  records_checked,
  records_passed,
  records_failed,
  failure_rate,
  audit_status,
  execution_time,
  execution_id
)

WITH checks AS (

  -- ==========================================================
  -- 1. PATIENT MASTER
  -- ==========================================================

  SELECT
    'silver.patient_master' AS target_table,
    'DUPLICATE_PATIENT_ID' AS rule_name,
    'Check duplicate patient identifiers' AS rule_description,
    COUNTIF(patient_id IS NOT NULL) AS records_checked,
    COUNTIF(patient_id IS NOT NULL)
      - COUNT(DISTINCT patient_id) AS records_failed
  FROM `gcp-project-2-511512.silver.patient_master`

  UNION ALL

  SELECT
    'silver.patient_master',
    'PATIENT_MANDATORY_FIELDS',
    'Check mandatory patient fields are not NULL',
    COUNT(*),
    COUNTIF(
      patient_id IS NULL
      OR first_name IS NULL
      OR last_name IS NULL
      OR date_of_birth IS NULL
      OR hospital_id IS NULL
    )
  FROM `gcp-project-2-511512.silver.patient_master`

  UNION ALL

  SELECT
    'silver.patient_master',
    'PATIENT_DATE_VALIDITY',
    'Date of birth must not be after registration date',
    COUNT(*),
    COUNTIF(
      date_of_birth > registration_date
      OR date_of_birth > CURRENT_DATE()
    )
  FROM `gcp-project-2-511512.silver.patient_master`

  -- ==========================================================
  -- 2. PATIENT ENCOUNTERS
  -- ==========================================================

  UNION ALL

  SELECT
    'silver.patient_encounters',
    'DUPLICATE_ENCOUNTER_ID',
    'Check duplicate encounter identifiers',
    COUNTIF(encounter_id IS NOT NULL),
    COUNTIF(encounter_id IS NOT NULL)
      - COUNT(DISTINCT encounter_id)
  FROM `gcp-project-2-511512.silver.patient_encounters`

  UNION ALL

  SELECT
    'silver.patient_encounters',
    'ENCOUNTER_MANDATORY_FIELDS',
    'Check mandatory encounter fields',
    COUNT(*),
    COUNTIF(
      encounter_id IS NULL
      OR patient_id IS NULL
      OR hospital_id IS NULL
      OR admission_date IS NULL
    )
  FROM `gcp-project-2-511512.silver.patient_encounters`

  UNION ALL

  SELECT
    'silver.patient_encounters',
    'ENCOUNTER_PATIENT_REFERENCE',
    'Check encounter patient references exist in patient master',
    COUNTIF(e.patient_id IS NOT NULL),
    COUNTIF(
      e.patient_id IS NOT NULL
      AND pm.patient_id IS NULL
    )
  FROM `gcp-project-2-511512.silver.patient_encounters` e
  LEFT JOIN `gcp-project-2-511512.silver.patient_master` pm
    ON e.patient_id = pm.patient_id

  UNION ALL

  SELECT
    'silver.patient_encounters',
    'ENCOUNTER_DATE_VALIDITY',
    'Discharge date must not be before admission date',
    COUNT(*),
    COUNTIF(
      discharge_date IS NOT NULL
      AND discharge_date < admission_date
    )
  FROM `gcp-project-2-511512.silver.patient_encounters`

  -- ==========================================================
  -- 3. LAB RESULTS
  -- ==========================================================

  UNION ALL

  SELECT
    'silver.lab_results',
    'DUPLICATE_LAB_RESULT_ID',
    'Check duplicate laboratory result identifiers',
    COUNTIF(lab_result_id IS NOT NULL),
    COUNTIF(lab_result_id IS NOT NULL)
      - COUNT(DISTINCT lab_result_id)
  FROM `gcp-project-2-511512.silver.lab_results`

  UNION ALL

  SELECT
    'silver.lab_results',
    'LAB_MANDATORY_FIELDS',
    'Check mandatory laboratory result fields',
    COUNT(*),
    COUNTIF(
      lab_result_id IS NULL
      OR patient_id IS NULL
      OR encounter_id IS NULL
      OR test_name IS NULL
      OR result_value IS NULL
    )
  FROM `gcp-project-2-511512.silver.lab_results`

  UNION ALL

  SELECT
    'silver.lab_results',
    'LAB_PATIENT_REFERENCE',
    'Check laboratory patient references exist',
    COUNTIF(l.patient_id IS NOT NULL),
    COUNTIF(
      l.patient_id IS NOT NULL
      AND pm.patient_id IS NULL
    )
  FROM `gcp-project-2-511512.silver.lab_results` l
  LEFT JOIN `gcp-project-2-511512.silver.patient_master` pm
    ON l.patient_id = pm.patient_id

  UNION ALL

  SELECT
    'silver.lab_results',
    'LAB_ENCOUNTER_REFERENCE',
    'Check laboratory encounter references and patient match',
    COUNTIF(l.encounter_id IS NOT NULL),
    COUNTIF(
      l.encounter_id IS NOT NULL
      AND (
        e.encounter_id IS NULL
        OR e.patient_id != l.patient_id
      )
    )
  FROM `gcp-project-2-511512.silver.lab_results` l
  LEFT JOIN `gcp-project-2-511512.silver.patient_encounters` e
    ON l.encounter_id = e.encounter_id

  UNION ALL

  SELECT
    'silver.lab_results',
    'LAB_REFERENCE_RANGE_VALIDITY',
    'Reference minimum must not exceed reference maximum',
    COUNTIF(reference_min IS NOT NULL AND reference_max IS NOT NULL),
    COUNTIF(
      reference_min IS NOT NULL
      AND reference_max IS NOT NULL
      AND reference_min > reference_max
    )
  FROM `gcp-project-2-511512.silver.lab_results`

  UNION ALL

  SELECT
    'silver.lab_results',
    'LAB_DATE_VALIDITY',
    'Collection date must not be after result date',
    COUNT(*),
    COUNTIF(
      collection_date IS NOT NULL
      AND result_date IS NOT NULL
      AND collection_date > result_date
    )
  FROM `gcp-project-2-511512.silver.lab_results`

  -- ==========================================================
  -- 4. MEDICATION ORDERS
  -- ==========================================================

  UNION ALL

  SELECT
    'silver.medication_orders',
    'DUPLICATE_MEDICATION_ORDER_ID',
    'Check duplicate medication order identifiers',
    COUNTIF(medication_order_id IS NOT NULL),
    COUNTIF(medication_order_id IS NOT NULL)
      - COUNT(DISTINCT medication_order_id)
  FROM `gcp-project-2-511512.silver.medication_orders`

  UNION ALL

  SELECT
    'silver.medication_orders',
    'MEDICATION_MANDATORY_FIELDS',
    'Check mandatory medication order fields',
    COUNT(*),
    COUNTIF(
      medication_order_id IS NULL
      OR patient_id IS NULL
      OR encounter_id IS NULL
      OR medication_name IS NULL
      OR prescription_date IS NULL
    )
  FROM `gcp-project-2-511512.silver.medication_orders`

  UNION ALL

  SELECT
    'silver.medication_orders',
    'MEDICATION_PATIENT_REFERENCE',
    'Check medication patient references exist',
    COUNTIF(m.patient_id IS NOT NULL),
    COUNTIF(
      m.patient_id IS NOT NULL
      AND pm.patient_id IS NULL
    )
  FROM `gcp-project-2-511512.silver.medication_orders` m
  LEFT JOIN `gcp-project-2-511512.silver.patient_master` pm
    ON m.patient_id = pm.patient_id

  UNION ALL

  SELECT
    'silver.medication_orders',
    'MEDICATION_ENCOUNTER_REFERENCE',
    'Check medication encounter references and patient match',
    COUNTIF(m.encounter_id IS NOT NULL),
    COUNTIF(
      m.encounter_id IS NOT NULL
      AND (
        e.encounter_id IS NULL
        OR e.patient_id != m.patient_id
      )
    )
  FROM `gcp-project-2-511512.silver.medication_orders` m
  LEFT JOIN `gcp-project-2-511512.silver.patient_encounters` e
    ON m.encounter_id = e.encounter_id

  UNION ALL

  SELECT
    'silver.medication_orders',
    'MEDICATION_DATE_VALIDITY',
    'Prescription, start and end dates must follow chronology',
    COUNT(*),
    COUNTIF(
      (start_date IS NOT NULL AND prescription_date IS NOT NULL
        AND start_date < prescription_date)
      OR
      (end_date IS NOT NULL AND start_date IS NOT NULL
        AND end_date < start_date)
    )
  FROM `gcp-project-2-511512.silver.medication_orders`

  -- ==========================================================
  -- 5. APPOINTMENTS
  -- ==========================================================

  UNION ALL

  SELECT
    'silver.appointments',
    'DUPLICATE_APPOINTMENT_ID',
    'Check duplicate appointment identifiers',
    COUNTIF(appointment_id IS NOT NULL),
    COUNTIF(appointment_id IS NOT NULL)
      - COUNT(DISTINCT appointment_id)
  FROM `gcp-project-2-511512.silver.appointments`

  UNION ALL

  SELECT
    'silver.appointments',
    'APPOINTMENT_MANDATORY_FIELDS',
    'Check mandatory appointment fields',
    COUNT(*),
    COUNTIF(
      appointment_id IS NULL
      OR patient_id IS NULL
      OR hospital_id IS NULL
      OR appointment_date IS NULL
    )
  FROM `gcp-project-2-511512.silver.appointments`

  UNION ALL

  SELECT
    'silver.appointments',
    'APPOINTMENT_PATIENT_REFERENCE',
    'Check appointment patient references exist',
    COUNTIF(a.patient_id IS NOT NULL),
    COUNTIF(
      a.patient_id IS NOT NULL
      AND pm.patient_id IS NULL
    )
  FROM `gcp-project-2-511512.silver.appointments` a
  LEFT JOIN `gcp-project-2-511512.silver.patient_master` pm
    ON a.patient_id = pm.patient_id

  UNION ALL

  SELECT
    'silver.appointments',
    'APPOINTMENT_DATE_VALIDITY',
    'Booking date must not be after appointment date',
    COUNT(*),
    COUNTIF(
      booking_date IS NOT NULL
      AND appointment_date IS NOT NULL
      AND booking_date > appointment_date
    )
  FROM `gcp-project-2-511512.silver.appointments`
)

SELECT
  GENERATE_UUID() AS audit_id,
  'healthcare_data_quality_pipeline' AS pipeline_name,
  'BigQuery Silver' AS source_table,
  target_table,
  rule_name,
  rule_description,
  records_checked,
  records_checked - records_failed AS records_passed,
  records_failed,
  SAFE_DIVIDE(records_failed, records_checked) * 100 AS failure_rate,
  IF(records_failed = 0, 'PASS', 'FAIL') AS audit_status,
  CURRENT_TIMESTAMP() AS execution_time,
  run_id AS execution_id
FROM checks;

-- Return audit results for this execution
SELECT
  execution_id,
  target_table,
  rule_name,
  records_checked,
  records_passed,
  records_failed,
  ROUND(failure_rate, 2) AS failure_rate_percent,
  audit_status,
  execution_time
FROM `gcp-project-2-511512.healthcare_audit.data_quality_audit`
WHERE execution_id = run_id
ORDER BY target_table, rule_name;