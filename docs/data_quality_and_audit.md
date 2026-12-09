# Data Quality and Audit Framework

## 1. Overview

The Healthcare Data Engineering project includes a centralized data quality and audit framework to monitor pipeline execution, validate data integrity, track rejected records, and maintain operational visibility.

The framework uses:

- BigQuery for audit storage and validation results.
- SQL for data quality checks.
- Python for batch pipeline audit logging.
- Apache Beam for streaming event processing.
- Apache Airflow for workflow orchestration and monitoring.

The objective is to make data processing traceable, measurable, and reliable.

## 2. Audit Architecture

The audit framework uses a dedicated BigQuery dataset:

`gcp-project-2-511512.healthcare_audit`

It contains four audit tables:

| Audit Table | Purpose |
|---|---|
| `pipeline_execution_audit` | Tracks batch and pipeline execution metrics. |
| `data_quality_audit` | Stores data quality validation results. |
| `pipeline_error_logs` | Provides a centralized structure for pipeline error tracking. |
| `nrt_event_audit` | Tracks near-real-time event processing results. |

### Audit Flow

1. A batch or streaming pipeline processes incoming records.
2. Processing metrics and validation results are collected.
3. Audit information is written to BigQuery.
4. Airflow executes monitoring and validation workflows.
5. Audit tables provide visibility into pipeline execution and data quality.

## 3. Pipeline Execution Audit

The `pipeline_execution_audit` table tracks pipeline-level execution information.

Key metrics include:

- Pipeline name
- Execution status
- Start time
- End time
- Execution duration
- Records read
- Records written
- Records rejected
- Duplicate records removed

### Batch Pipeline Execution Results

| Pipeline | Records Read | Records Written | Rejected | Duplicates |
|---|---:|---:|---:|---:|
| Patient Master | 1,002 | 992 | 8 | 2 |
| Patient Encounters | 3,005 | 2,992 | 8 | 5 |
| Lab Results | 5,013 | 4,992 | 8 | 13 |
| Medication Orders | 5,020 | 5,000 | 10 | 10 |
| Appointments | 5,020 | 5,000 | 10 | 10 |
| **Total** | **19,060** | **18,976** | **44** | **40** |

All five batch pipelines completed successfully.

## 4. Data Quality Validation

The `data_quality_audit` table stores the results of individual data quality rules.

The framework captures:

- Pipeline name
- Source and target tables
- Rule name and description
- Records checked
- Records passed
- Records failed
- Failure rate
- Audit status
- Execution time
- Execution ID

### Data Quality Dimensions

The project validates the following areas.

#### A. Completeness

Checks whether mandatory fields contain valid values.

Examples:
- Patient identifiers should not be null.
- Encounter identifiers should be available.
- Required lab and medication fields should be populated.
- Appointment records should contain required identifiers and dates.

#### B. Uniqueness

Identifies duplicate business identifiers.

Examples:
- Duplicate patient IDs
- Duplicate encounter IDs
- Duplicate lab result IDs
- Duplicate medication order IDs
- Duplicate appointment IDs

Duplicate records are handled during batch processing.

#### C. Validity

Checks whether values follow expected formats and business rules.

Examples:
- Valid date values
- Valid date sequences
- Valid reference ranges
- Required field formats

#### D. Referential Integrity

Checks relationships between healthcare entities.

Examples:
- Encounters must reference valid patients.
- Lab results must reference valid patients and encounters.
- Medication orders must reference valid patients and encounters.
- Appointment records must reference valid patients.

#### E. Consistency

Checks whether related fields agree with each other.

Examples:
- The patient associated with a lab result must match the patient associated with its encounter.
- Related healthcare dates must follow valid chronological sequences.

**Note:** A clinically abnormal lab result is not automatically a data quality failure. Clinical abnormality and structural data validity are different concepts.

## 5. Data Quality Results

The project includes an Airflow data quality workflow:

`dag_healthcare_data_quality`

It executes four tasks:

1. `check_silver_tables`
2. `execute_data_quality_checks`
3. `verify_data_quality_results`
4. `generate_quality_report`

### Validation Summary

| Metric | Result |
|---|---:|
| Total validation rules | 22 |
| Rules passed | 22 |
| Rules failed | 0 |
| Overall validation status | SUCCESS |
| Failure rate | 0% |

All 22 validation rules passed during the completed validation run.

## 6. Rejected Record Handling

Invalid records are separated from valid records during batch processing.

The project maintains rejected-record outputs for the batch pipelines.

Examples of rejection scenarios include:

- Missing mandatory fields
- Invalid identifiers
- Invalid dates
- Invalid business-rule values
- Invalid entity relationships

This approach prevents invalid records from entering the trusted Silver layer without silently losing them.

Rejected records can be reviewed and corrected before reprocessing.

## 7. Near-Real-Time Event Audit

The `nrt_event_audit` table tracks event-level processing outcomes from the three streaming pipelines.

The monitored pipelines are:

1. Patient Registration NRT
2. Lab Results NRT
3. Patient Vitals NRT

### Streaming Event Results

| Pipeline | Total Events | Successful | Rejected |
|---|---:|---:|---:|
| Patient Registration | 10 | 8 | 2 |
| Lab Results | 10 | 8 | 2 |
| Patient Vitals | 10 | 8 | 2 |
| **Total** | **30** | **24** | **6** |

The streaming pipelines successfully processed 24 events and rejected 6 invalid events.

The audit framework captures processing outcomes and relevant event-level information, including status, latency, and error details where applicable.

The test Dataflow jobs were stopped after validation to avoid unnecessary ongoing resource usage.

## 8. Airflow Monitoring

The project uses:

`dag_healthcare_nrt_monitoring`

This DAG contains two tasks:

1. `collect_nrt_metrics`
2. `evaluate_pipeline_health`

The workflow reads NRT audit information and evaluates pipeline health.

The monitoring logic considers:

- Successful event counts
- Rejected event counts
- Failed event counts
- Event processing latency
- Pipeline activity and stale-event conditions

The completed monitoring run identified:

| Metric | Result |
|---|---:|
| Successful events | 24 |
| Rejected events | 6 |
| Failed events | 0 |

Stale-activity warnings were expected because the test streaming jobs had already been stopped.

This is a validation-time monitoring workflow, not a continuously running production alerting service.

## 9. Error Logging

The `pipeline_error_logs` table provides a centralized structure for recording pipeline errors.

It is intended to support:

- Pipeline failure investigation
- Error message tracking
- Execution-level troubleshooting
- Operational reporting
- Root-cause analysis

The table is part of the audit framework; its existence does not imply that pipeline failures occurred during the successful validation runs.

## 10. Benefits of the Framework

The audit and data quality framework provides several engineering benefits:

- Improves data reliability.
- Detects invalid and duplicate records.
- Maintains data lineage through execution metadata.
- Supports referential integrity checks.
- Provides visibility into batch and streaming pipelines.
- Helps troubleshoot pipeline failures.
- Supports repeatable validation.
- Makes pipeline execution measurable and auditable.

## 11. Future Enhancements

Possible production-oriented improvements include:

- Cloud Monitoring dashboards.
- Automated alerting for failed pipelines.
- Configurable data quality thresholds.
- Automated rejected-record reprocessing.
- Data freshness SLAs.
- Historical data quality trend analysis.
- Automated incident notifications.
- Centralized log correlation across services.

## 12. Summary

The Healthcare Data Engineering project implements a centralized audit and data quality framework using BigQuery, Python, SQL, Apache Beam, and Apache Airflow.

The completed validation demonstrated:

- Five successful batch pipelines.
- 40 duplicate records identified and removed.
- 44 invalid batch records rejected.
- 22 successful data quality rules.
- Three NRT pipelines validated.
- 24 successful streaming events.
- 6 rejected streaming events.
- Zero failed streaming events in the validation results.

This framework demonstrates practical data engineering concepts such as data validation, audit logging, referential integrity, error tracking, and pipeline monitoring.