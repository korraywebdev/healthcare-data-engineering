# Healthcare Data Engineering – Apache Airflow DAG Documentation

## 1. Introduction

Apache Airflow is used to orchestrate and manage workflows in the Healthcare Data Engineering Platform.

The project contains eight Airflow DAGs covering batch ingestion, data transformation, data quality, near-real-time monitoring, and Dataform execution.

Airflow was deployed locally using WSL2 Ubuntu, while Windows PowerShell was used to execute the project's Python scripts and authenticated Google Cloud CLI commands.

**Airflow version:** 3.4.0

## 2. Airflow Architecture

```mermaid
flowchart TD
    A[Airflow Scheduler] --> B[DAG Execution]
    B --> C[Source Validation]
    C --> D[Pipeline Execution]
    D --> E[BigQuery Integration]
    E --> F[Data Verification]
    F --> G[Audit and Reporting]

    H[Data Quality DAG] --> I[Quality Validation]
    J[NRT Monitoring DAG] --> K[Pipeline Health Checks]
    L[Dataform DAG] --> M[SQL Model Execution]
```

## 3. DAG Inventory

| No. | DAG ID | Purpose |
|---|---|---|
| 1 | dag_patient_data_ingestion | Patient master ingestion |
| 2 | dag_patient_master_transformation | Gold patient summary transformation |
| 3 | dag_patient_encounter_processing | Patient encounter processing |
| 4 | dag_lab_results_processing | Laboratory data processing |
| 5 | dag_medication_data_processing | Medication data processing |
| 6 | dag_healthcare_nrt_monitoring | Near-real-time pipeline monitoring |
| 7 | dag_healthcare_data_quality | Healthcare data quality validation |
| 8 | dag_healthcare_dataform_execution | Dataform compilation and execution |

---

## 4. DAG 1 – Patient Data Ingestion

**DAG ID:** `dag_patient_data_ingestion`

**Purpose:** Execute the patient master data ingestion pipeline.

### Workflow

1. Validate the patient source file.
2. Execute the PySpark patient master pipeline.
3. Generate processed and rejected records.
4. Verify the processed output.
5. Record pipeline execution metrics in BigQuery.

### Technologies

- PythonOperator
- BashOperator
- PySpark
- BigQuery
- PowerShell

### Execution Result

SUCCESS.

Patient master processing results:

- Input records: 1,002
- Valid records: 992
- Rejected records: 8
- Duplicates removed: 2

---

## 5. DAG 2 – Patient Master Transformation

**DAG ID:** `dag_patient_master_transformation`

**Purpose:** Generate the Gold patient summary table using BigQuery SQL.

### Tasks

1. `execute_gold_patient_summary`
2. `verify_gold_patient_summary`

### Workflow

1. Execute the Gold patient summary SQL transformation.
2. Join patient master, encounter, and laboratory data.
3. Calculate patient-level analytical metrics.
4. Create or replace the Gold patient summary table.
5. Verify the generated table.

### Target Table

`gold.patient_summary`

### Technologies

- PythonOperator
- BashOperator
- BigQuery SQL
- PowerShell

### Execution Result

Both tasks completed successfully.

---

## 6. DAG 3 – Patient Encounter Processing

**DAG ID:** `dag_patient_encounter_processing`

**Purpose:** Process patient encounter data and load validated records into BigQuery.

### Tasks

1. `check_encounter_source_files`
2. `execute_patient_encounter_pipeline`
3. `load_patient_encounters_to_bigquery`
4. `verify_silver_patient_encounters`

### Workflow

1. Verify encounter and patient reference files.
2. Execute the PySpark encounter processing pipeline.
3. Remove duplicates and validate records.
4. Load processed records into BigQuery.
5. Verify the Silver table record count.

### Target Table

`silver.patient_encounters`

### Execution Result

All four tasks completed successfully.

Final record count: 2,992.

---

## 7. DAG 4 – Lab Results Processing

**DAG ID:** `dag_lab_results_processing`

**Purpose:** Process laboratory results and load validated records into BigQuery.

### Tasks

1. `check_lab_source_files`
2. `execute_lab_results_pipeline`
3. `load_lab_results_to_bigquery`
4. `verify_silver_lab_results`

### Workflow

1. Validate laboratory source files.
2. Execute the PySpark laboratory pipeline.
3. Validate patient and encounter relationships.
4. Remove duplicates and separate rejected records.
5. Load clean records into BigQuery.
6. Verify the target table.

### Target Table

`silver.lab_results`

### Execution Result

All four tasks completed successfully.

Final record count: 4,992.

---

## 8. DAG 5 – Medication Data Processing

**DAG ID:** `dag_medication_data_processing`

**Purpose:** Process medication orders and load validated records into BigQuery.

### Tasks

1. `check_medication_source_files`
2. `execute_medication_data_pipeline`
3. `load_medication_orders_to_bigquery`
4. `verify_silver_medication_orders`

### Workflow

1. Check medication source files.
2. Execute the medication processing pipeline.
3. Validate medication orders and references.
4. Remove duplicate records.
5. Separate rejected records.
6. Load valid records into BigQuery.
7. Verify the target table.

### Target Table

`silver.medication_orders`

### Execution Result

All four tasks completed successfully.

Final record count: 5,000.

---

## 9. DAG 6 – Healthcare Near-Real-Time Monitoring

**DAG ID:** `dag_healthcare_nrt_monitoring`

**Purpose:** Monitor event processing results from the three near-real-time healthcare pipelines.

### Tasks

1. `collect_nrt_metrics`
2. `evaluate_pipeline_health`

### Workflow

1. Query the NRT event audit table.
2. Collect successful, rejected, and failed event counts.
3. Calculate average and maximum processing latency.
4. Identify stale pipelines.
5. Evaluate pipeline health.
6. Report monitoring warnings.

### Monitoring Source

`healthcare_audit.nrt_event_audit`

### Monitoring Metrics

- Successful event count.
- Rejected event count.
- Failed event count.
- Average processing latency.
- Maximum processing latency.
- Last processed event time.
- Pipeline staleness.

### Execution Result

Both tasks completed successfully.

Test results included:

- 24 successful events.
- 6 rejected events.
- 0 failed events.

Rejected events represented expected validation outcomes rather than pipeline execution failures.

The Dataflow jobs were stopped after testing to control costs. Therefore, stale-pipeline warnings reflect the stopped test streams.

---

## 10. DAG 7 – Healthcare Data Quality Framework

**DAG ID:** `dag_healthcare_data_quality`

**Purpose:** Execute centralized data quality validations across the five Silver tables.

### Tasks

1. `check_silver_tables`
2. `execute_data_quality_checks`
3. `verify_data_quality_results`
4. `generate_quality_report`

### Workflow

1. Verify required Silver tables.
2. Execute BigQuery data quality SQL.
3. Apply 22 validation rules.
4. Store results in the audit dataset.
5. Verify validation results.
6. Generate a quality report.

### Data Quality Checks

- Duplicate identifier checks.
- Mandatory field validation.
- Date validation.
- Patient reference validation.
- Encounter reference validation.
- Patient-encounter relationship checks.
- Appointment date chronology.
- Medication date chronology.
- Laboratory date consistency.

### Audit Table

`healthcare_audit.data_quality_audit`

### Execution Result

All four tasks completed successfully.

| Metric | Result |
|---|---:|
| Total Rules | 22 |
| Passed | 22 |
| Failed | 0 |
| Failure Rate | 0% |

---

## 11. DAG 8 – Healthcare Dataform Execution

**DAG ID:** `dag_healthcare_dataform_execution`

**Purpose:** Orchestrate Dataform compilation, SQL model execution, and verification.

### Tasks

1. `check_dataform_project`
2. `compile_dataform`
3. `execute_dataform`
4. `verify_dataform_table`
5. `generate_dataform_report`

### Workflow

1. Verify the Dataform project directory.
2. Compile the Dataform project.
3. Execute Dataform SQLX models.
4. Create the patient clinical summary table.
5. Verify total and unique patient counts.
6. Generate an execution report.

### Target Table

`healthcare_dataform.patient_clinical_summary`

### Execution Result

All five tasks completed successfully.

| Metric | Result |
|---|---:|
| Total Patients | 992 |
| Unique Patients | 992 |
| Duplicate Patients | 0 |

---

## 12. Airflow Operators Used

### PythonOperator

Used to execute Python functions for:

- Source file validation.
- Data quality verification.
- Monitoring metric collection.
- Pipeline health evaluation.
- Execution reporting.

### BashOperator

Used to execute shell commands and invoke Windows PowerShell for:

- PySpark pipeline execution.
- BigQuery CLI commands.
- BigQuery SQL execution.
- Dataform CLI operations.

## 13. Error Handling and Reliability

The implementation includes:

- Task-level retry configuration.
- Source file validation before processing.
- Pipeline execution status checks.
- BigQuery load verification.
- SQL execution error propagation.
- Task dependency management.
- Audit logging.
- Data quality verification.

For cross-platform execution, PowerShell exit codes are checked so that failed commands return a non-zero exit status to Airflow.

Medication processing uses a retry configuration of two retries with a two-minute retry delay.

## 14. Cross-Platform Execution Architecture

The local development environment uses:

- Windows for Python, PySpark, Dataflow development, and GCP CLI authentication.
- WSL2 Ubuntu for Apache Airflow.
- Windows PowerShell for invoking authenticated Windows tools.
- BigQuery for cloud storage and SQL execution.

This setup allows Airflow to orchestrate pipelines without maintaining a continuously running Cloud Composer environment.

## 15. Overall Execution Results

| DAG | Description | Result |
|---|---|---|
| DAG 1 | Patient data ingestion | SUCCESS |
| DAG 2 | Patient master transformation | SUCCESS |
| DAG 3 | Patient encounter processing | SUCCESS |
| DAG 4 | Lab results processing | SUCCESS |
| DAG 5 | Medication data processing | SUCCESS |
| DAG 6 | NRT monitoring | SUCCESS |
| DAG 7 | Data quality framework | SUCCESS |
| DAG 8 | Dataform execution | SUCCESS |

All eight implemented DAG workflows were successfully executed.

## 16. Key Airflow Concepts Demonstrated

- DAG design and task dependencies.
- PythonOperator and BashOperator.
- Workflow orchestration.
- Task retries.
- Execution monitoring.
- Error propagation.
- BigQuery integration.
- Cross-platform orchestration.
- Data quality automation.
- Monitoring and reporting.

## 17. Future Improvements

- Move local Airflow orchestration to a managed environment when budget permits.
- Introduce automated CI/CD for DAG deployment.
- Add alert notifications for failed tasks.
- Implement more automated pipeline integration tests.
- Improve centralized logging and observability.
- Add configurable scheduling for production workloads.

---

**Project:** Healthcare Data Engineering Platform
**Orchestration:** Apache Airflow 3.4.0
**Warehouse:** Google BigQuery
**Processing:** PySpark and Apache Beam
**Transformation:** Dataform Core
**Environment:** WSL2 Ubuntu and Windows
