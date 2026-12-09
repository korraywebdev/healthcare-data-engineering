# Healthcare Data Engineering – Pipeline Documentation

## 1. Overview

This document describes the five batch pipelines and three near-real-time pipelines implemented as part of the Healthcare Data Engineering Platform.

The pipelines process synthetic healthcare data using PySpark, Apache Beam, Google Cloud Dataflow, Google Cloud Pub/Sub, and BigQuery.

The implementation includes data ingestion, cleansing, deduplication, validation, rejected-record handling, BigQuery loading, and audit logging.

---

# 2. Batch Data Pipelines

Five batch pipelines were developed using Python and PySpark.

## 2.1 Patient Master Pipeline

**Pipeline file:** `pipelines/batch/patient_master_pipeline.py`

**Source:** `data/source/patients/patient_registration_messy.csv`

**Processed output:** `data/processed/patient_master.csv`

**Rejected output:** `data/rejected/patient_master_rejected.csv`

**BigQuery target:** `silver.patient_master`

### Processing Steps

1. Read patient registration records.
2. Validate patient identifiers.
3. Validate mandatory demographic fields.
4. Check date formats and values.
5. Identify duplicate patient records.
6. Separate invalid records.
7. Generate clean patient master output.
8. Load validated records into BigQuery.
9. Record execution metrics in the audit table.

### Execution Results

| Metric | Records |
|---|---:|
| Input Records | 1,002 |
| Duplicates Removed | 2 |
| Valid Records | 992 |
| Rejected Records | 8 |

Final BigQuery table contains 992 patient records.

## 2.2 Patient Encounter Pipeline

**Pipeline file:** `pipelines/batch/patient_encounter_pipeline.py`

**Source:** `data/source/encounters/`

**Processed output:** `data/processed/patient_encounters.csv`

**BigQuery target:** `silver.patient_encounters`

### Processing Steps

1. Read patient encounter records.
2. Validate encounter identifiers.
3. Validate patient references.
4. Validate admission and discharge dates.
5. Remove duplicate encounters.
6. Separate invalid records.
7. Generate processed encounter data.
8. Load validated records into BigQuery.
9. Record execution metrics.

### Execution Results

| Metric | Records |
|---|---:|
| Input Records | 3,005 |
| Duplicates Removed | 5 |
| Valid Records | 2,992 |
| Rejected Records | 8 |

The final table contains 2,992 encounter records.

## 2.3 Laboratory Results Pipeline

**Pipeline file:** `pipelines/batch/lab_results_pipeline.py`

**Source:** `data/source/laboratory/lab_results_messy.csv`

**Processed output:** `data/processed/lab_results.csv`

**Rejected output:** `data/rejected/lab_results_rejected.csv`

**BigQuery target:** `silver.lab_results`

### Processing Steps

1. Read laboratory result records.
2. Validate laboratory result identifiers.
3. Validate patient references.
4. Validate encounter references.
5. Check patient and encounter relationships.
6. Validate laboratory dates.
7. Remove duplicate records.
8. Separate invalid records.
9. Load valid records into BigQuery.
10. Record audit metrics.

### Execution Results

| Metric | Records |
|---|---:|
| Input Records | 5,013 |
| Duplicates Removed | 13 |
| Valid Records | 4,992 |
| Rejected Records | 8 |

The final table contains 4,992 laboratory records.

## 2.4 Medication Orders Pipeline

**Pipeline file:** `pipelines/batch/medication_orders_pipeline.py`

**Source:** `data/source/medications/medication_orders_messy.csv`

**Processed output:** `data/processed/medication_orders.csv`

**Rejected output:** `data/rejected/medication_orders_rejected.csv`

**BigQuery target:** `silver.medication_orders`

### Processing Steps

1. Read medication order records.
2. Validate medication order identifiers.
3. Validate patient and encounter references.
4. Check medication-related mandatory fields.
5. Validate order dates.
6. Remove duplicate medication orders.
7. Separate invalid records.
8. Generate clean output.
9. Load validated records into BigQuery.
10. Record execution metrics.

### Execution Results

| Metric | Records |
|---|---:|
| Input Records | 5,020 |
| Duplicates Removed | 10 |
| Valid Records | 5,000 |
| Rejected Records | 10 |

The final table contains 5,000 medication order records.

## 2.5 Appointment Pipeline

**Pipeline file:** `pipelines/batch/appointment_pipeline.py`

**Source:** `data/source/appointments/`

**Processed output:** `data/processed/appointments.csv`

**BigQuery target:** `silver.appointments`

### Processing Steps

1. Read appointment records.
2. Validate appointment identifiers.
3. Validate patient references.
4. Check mandatory appointment fields.
5. Validate booking and appointment dates.
6. Remove duplicate appointments.
7. Separate invalid records.
8. Generate clean appointment output.
9. Load validated records into BigQuery.
10. Record audit metrics.

### Execution Results

| Metric | Records |
|---|---:|
| Input Records | 5,020 |
| Duplicates Removed | 10 |
| Valid Records | 5,000 |
| Rejected Records | 10 |

The final table contains 5,000 appointment records.

---

# 3. Batch Pipeline Summary

| Pipeline | Input | Valid | Rejected | Duplicates |
|---|---:|---:|---:|---:|
| Patient Master | 1,002 | 992 | 8 | 2 |
| Patient Encounters | 3,005 | 2,992 | 8 | 5 |
| Lab Results | 5,013 | 4,992 | 8 | 13 |
| Medication Orders | 5,020 | 5,000 | 10 | 10 |
| Appointments | 5,020 | 5,000 | 10 | 10 |
| **Total** | **19,060** | **18,976** | **44** | **40** |

The five pipelines successfully processed the synthetic datasets and generated validated BigQuery Silver tables.

---

# 4. Near-Real-Time Data Pipelines

Three event-driven pipelines were developed using Apache Beam and Google Cloud Dataflow.

Google Cloud Pub/Sub acts as the messaging layer.

## 4.1 Patient Registration Events

**Pub/Sub Topic:** `healthcare-patient-registration-events`

**Dataflow Job:** `healthcare-patient-registration-nrt`

**BigQuery Target:** `silver.patient_registration_events`

### Processing Flow

1. Receive patient registration events from Pub/Sub.
2. Read incoming messages using Apache Beam.
3. Validate required event fields.
4. Apply patient registration validation rules.
5. Separate valid and rejected events.
6. Write valid events to BigQuery.
7. Write rejected events to the rejection table.
8. Record processing outcomes in the NRT audit table.

### Test Results

| Metric | Events |
|---|---:|
| Total Events | 10 |
| Successful Events | 8 |
| Rejected Events | 2 |

## 4.2 Laboratory Results Events

**Pub/Sub Topic:** `healthcare-lab-results-events`

**Dataflow Job:** `healthcare-lab-results-nrt`

**BigQuery Target:** `silver.lab_results_events`

### Processing Flow

1. Receive laboratory result events.
2. Read messages through Apache Beam.
3. Validate event structure and mandatory fields.
4. Validate patient and encounter references.
5. Separate valid and invalid events.
6. Write valid records into BigQuery.
7. Route invalid records to rejected-event storage.
8. Record event processing metrics.

### Test Results

| Metric | Events |
|---|---:|
| Total Events | 10 |
| Successful Events | 8 |
| Rejected Events | 2 |

## 4.3 Patient Vitals Events

**Pub/Sub Topic:** `healthcare-patient-vitals-events`

**Dataflow Job:** `healthcare-patient-vitals-nrt`

**BigQuery Target:** `silver.patient_vitals_events`

### Processing Flow

1. Receive patient vital events from Pub/Sub.
2. Read incoming messages using Apache Beam.
3. Validate mandatory fields.
4. Apply vital measurement validation rules.
5. Separate valid and rejected events.
6. Write valid events into BigQuery.
7. Store rejected events separately.
8. Record processing status and latency.

### Test Results

| Metric | Events |
|---|---:|
| Total Events | 10 |
| Successful Events | 8 |
| Rejected Events | 2 |

One tested rejection involved a vital value outside the configured acceptable range.

---

# 5. Near-Real-Time Pipeline Summary

| Pipeline | Total Events | Successful | Rejected |
|---|---:|---:|---:|
| Patient Registration | 10 | 8 | 2 |
| Laboratory Results | 10 | 8 | 2 |
| Patient Vitals | 10 | 8 | 2 |
| **Total** | **30** | **24** | **6** |

All three streaming pipelines were tested successfully with sample events.

Dataflow jobs were intentionally cancelled after testing to prevent unnecessary ongoing cloud charges.

---

# 6. Data Quality and Validation

The pipelines implement multiple validation techniques.

### Structural Validation
- Required field validation.
- Data type and format validation.
- Identifier validation.

### Business Validation
- Date chronology.
- Mandatory healthcare attributes.
- Valid patient references.
- Valid encounter references.
- Patient-encounter relationship consistency.
- Vital measurement range validation.

### Duplicate Management

Duplicate records are identified using business identifiers and removed before loading the clean datasets.

### Rejected Records

Invalid records are separated from valid records.

This allows the platform to preserve visibility into data quality issues without allowing invalid records into the clean Silver datasets.

---

# 7. BigQuery Integration

Validated batch and streaming records are stored in BigQuery.

### Silver Tables

| Domain | BigQuery Table |
|---|---|
| Patient Master | silver.patient_master |
| Encounters | silver.patient_encounters |
| Laboratory | silver.lab_results |
| Medication | silver.medication_orders |
| Appointments | silver.appointments |
| Registration Events | silver.patient_registration_events |
| Laboratory Events | silver.lab_results_events |
| Vitals Events | silver.patient_vitals_events |

The platform uses BigQuery for structured storage, SQL transformations, validation, and analytical reporting.

---

# 8. Audit Logging

The reusable audit utility is:

`utils/audit_logger.py`

It records pipeline execution metrics in:

`healthcare_audit.pipeline_execution_audit`

Important metrics include:

- Pipeline name.
- Execution identifier.
- Execution status.
- Records read.
- Records written.
- Rejected records.
- Duplicate records.
- Execution start and end times.
- Execution duration.

Near-real-time event outcomes are captured separately in:

`healthcare_audit.nrt_event_audit`

---

# 9. Pipeline Orchestration

The five batch pipelines and supporting healthcare workflows are orchestrated through Apache Airflow.

The implemented DAGs include:

1. Patient data ingestion.
2. Patient master transformation.
3. Patient encounter processing.
4. Laboratory results processing.
5. Medication data processing.
6. Near-real-time monitoring.
7. Healthcare data quality checks.
8. Dataform execution.

All eight DAG workflows were executed successfully.

---

# 10. Engineering Concepts Demonstrated

The pipeline implementations demonstrate:

- ETL processing.
- Batch and event-driven processing.
- Data cleansing.
- Deduplication.
- Data validation.
- Rejected-record handling.
- Referential integrity.
- BigQuery integration.
- Audit logging.
- Pipeline orchestration.
- Error handling.
- Data quality monitoring.
- Cloud resource optimization.

---

# 11. Important Implementation Notes

- All healthcare records are synthetic.
- The batch pipelines were implemented and tested locally using PySpark.
- BigQuery was used for cloud data storage and analytical transformations.
- Near-real-time pipelines were tested using Pub/Sub and Dataflow.
- Streaming jobs were stopped after validation.
- Apache Airflow was deployed locally in WSL2 Ubuntu.
- Windows PowerShell was used for cross-platform execution of Python, BigQuery, and Dataform commands.
- The documented execution metrics represent the completed test runs.