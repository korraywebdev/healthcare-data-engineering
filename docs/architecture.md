# Healthcare Data Engineering Platform – Architecture

## 1. Introduction

This document describes the architecture of the Healthcare Data Engineering Platform built using Google Cloud Platform.

The platform processes synthetic healthcare data using batch and near-real-time pipelines. It provides data validation, transformation, orchestration, monitoring, and analytical reporting.

## 2. High-Level Architecture

```mermaid
flowchart TD
    A[Synthetic Healthcare Sources] --> B[Batch CSV Ingestion]
    C[Healthcare Events] --> D[Google Pub/Sub]

    B --> E[PySpark Batch Processing]
    D --> F[Apache Beam and Dataflow]

    E --> G[BigQuery Silver Layer]
    F --> G

    G --> H[BigQuery SQL Transformations]
    G --> I[Dataform]

    H --> J[BigQuery Gold Layer]
    I --> K[Healthcare Dataform Dataset]

    L[Apache Airflow] --> E
    L --> F
    L --> H
    L --> I

    M[Audit and Data Quality Framework] --> N[Healthcare Audit Dataset]
    E --> M
    F --> M
    H --> M
```

## 3. Data Sources

The platform uses synthetic healthcare datasets representing:

- Patient registrations
- Patient encounters
- Laboratory results
- Medication orders
- Appointments
- Patient registration events
- Laboratory result events
- Patient vital events

Batch source data is stored in CSV files.

Near-real-time events are published through Google Cloud Pub/Sub.

## 4. Batch Processing Architecture

Five PySpark pipelines process healthcare CSV datasets.

### Processing Flow

1. Read source CSV files.
2. Validate schema and mandatory fields.
3. Remove duplicate records.
4. Apply healthcare business validations.
5. Validate patient and encounter relationships.
6. Separate valid and rejected records.
7. Generate processed CSV files.
8. Load validated records into BigQuery Silver tables.
9. Write execution details into the audit framework.

### Batch Pipelines

| Pipeline | Input | Target |
|---|---|---|
| Patient Master | Patient registration CSV | silver.patient_master |
| Patient Encounters | Encounter CSV | silver.patient_encounters |
| Lab Results | Laboratory CSV | silver.lab_results |
| Medication Orders | Medication CSV | silver.medication_orders |
| Appointments | Appointment CSV | silver.appointments |

## 5. Near-Real-Time Processing Architecture

The platform includes three event-driven pipelines.

### Processing Flow

```mermaid
flowchart LR
    A[Event Producers] --> B[Pub/Sub Topics]
    B --> C[Dataflow]
    C --> D[Apache Beam Validation]
    D --> E[Valid Events]
    D --> F[Rejected Events]
    E --> G[BigQuery Silver]
    F --> H[Rejected Tables]
    C --> I[Audit Logging]
```

### Streaming Pipelines

| Pipeline | Pub/Sub Topic | BigQuery Target |
|---|---|---|
| Patient Registration | healthcare-patient-registration-events | silver.patient_registration_events |
| Lab Results | healthcare-lab-results-events | silver.lab_results_events |
| Patient Vitals | healthcare-patient-vitals-events | silver.patient_vitals_events |

Each pipeline validates incoming events and separates valid and invalid records.

The streaming pipelines were tested using sample events. Dataflow jobs were stopped after testing to avoid unnecessary ongoing costs.

## 6. BigQuery Data Architecture

The project uses a layered data architecture.

### Bronze Layer

The Bronze layer represents the raw-data landing concept.

It is part of the broader project architecture; the five completed batch pipelines use local CSV source files as their inputs.

### Silver Layer

The Silver layer stores validated and cleansed healthcare records.

Responsibilities:

- Data cleansing
- Deduplication
- Schema validation
- Referential integrity checks
- Rejected-record separation

### Gold Layer

The Gold layer stores business-ready analytical datasets.

Main tables:

- patient_summary
- hospital_daily_metrics
- department_performance
- lab_test_summary
- medication_usage_summary
- appointment_summary

These tables support patient-level, hospital-level, department-level, laboratory, medication, and appointment analytics.

## 7. Apache Airflow Orchestration

Apache Airflow manages the project workflows.

Eight DAGs were implemented:

| DAG | Responsibility |
|---|---|
| dag_patient_data_ingestion | Patient master ingestion |
| dag_patient_master_transformation | Patient summary transformation |
| dag_patient_encounter_processing | Encounter processing |
| dag_lab_results_processing | Lab results processing |
| dag_medication_data_processing | Medication processing |
| dag_healthcare_nrt_monitoring | Streaming pipeline monitoring |
| dag_healthcare_data_quality | Data quality validation |
| dag_healthcare_dataform_execution | Dataform workflow execution |

### Orchestration Flow

```mermaid
flowchart TD
    A[Airflow Scheduler] --> B[Source Validation]
    B --> C[Pipeline Execution]
    C --> D[BigQuery Loading]
    D --> E[Data Verification]
    E --> F[Audit and Reporting]
```

Airflow was deployed locally in WSL2 Ubuntu. Pipeline execution uses Windows PowerShell to access the project's Windows Python environment and authenticated GCP command-line tools.

## 8. Data Quality and Audit Architecture

The platform implements centralized data quality and audit tracking.

### Audit Tables

Dataset: `healthcare_audit`

| Table | Responsibility |
|---|---|
| pipeline_execution_audit | Pipeline execution metrics |
| data_quality_audit | Validation rule results |
| pipeline_error_logs | Pipeline error information |
| nrt_event_audit | Near-real-time event audit records |

### Data Quality Checks

- Duplicate identifier validation
- Mandatory field validation
- Date validation
- Patient reference validation
- Encounter reference validation
- Patient-encounter relationship validation
- Appointment chronology
- Medication chronology
- Laboratory date consistency

The implemented framework executes 22 validation rules across five Silver tables.

## 9. Dataform Architecture

Dataform Core provides SQL-based transformation management.

### Workflow

1. Declare BigQuery Silver source tables.
2. Define SQLX transformation models.
3. Compile the Dataform project.
4. Execute transformations in BigQuery.
5. Verify generated tables.
6. Orchestrate execution through Airflow.

The implemented model:

`healthcare_dataform.patient_clinical_summary`

The model produces a patient-level clinical summary by combining patient demographics, encounter information, and laboratory metrics.

## 10. End-to-End Data Flow

The overall platform follows this sequence:

1. Healthcare source data is generated.
2. Batch CSV files and Pub/Sub events enter the processing layer.
3. PySpark and Apache Beam perform data validation and cleansing.
4. Valid records are stored in BigQuery Silver tables.
5. Invalid records are separated for investigation.
6. BigQuery SQL generates Gold analytical tables.
7. Dataform creates the clinical summary model.
8. Airflow orchestrates the implemented workflows.
9. Audit tables capture execution and quality metrics.
10. Verified datasets become available for analytics.

## 11. Security and Cost Considerations

- GCP authentication uses configured credentials.
- Credentials and access tokens must never be committed to Git.
- Synthetic data is used instead of real patient information.
- Dataflow workers are limited during testing.
- Streaming jobs are stopped after validation.
- Local Airflow is used instead of continuously running Cloud Composer.
- BigQuery and Cloud Storage resources are monitored to control costs.

## 12. Architecture Summary

The platform demonstrates an end-to-end healthcare data engineering workflow using:

- PySpark batch processing
- Apache Beam event processing
- Google Cloud Pub/Sub
- Google Cloud Dataflow
- BigQuery layered data architecture
- Apache Airflow orchestration
- Dataform SQL transformations
- Centralized audit and data quality monitoring

The architecture demonstrates practical cloud data engineering concepts through a cost-conscious synthetic healthcare portfolio implementation.