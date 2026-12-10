# Healthcare Data Engineering Platform on Google Cloud

An end-to-end healthcare data engineering portfolio project built using Google Cloud Platform, PySpark, Apache Beam, BigQuery, Apache Airflow, and Dataform.

## 1. Project Overview

This project demonstrates the design and implementation of a healthcare data engineering platform that processes synthetic healthcare data through batch and near-real-time pipelines.

The platform handles patient registrations, patient encounters, laboratory results, medication orders, and appointments.

It implements data ingestion, cleansing, deduplication, validation, transformation, orchestration, monitoring, and analytical reporting.

The solution follows a layered data architecture and demonstrates practical data engineering concepts used in modern cloud-based data platforms.

**Note:** This is an independent portfolio project using synthetic healthcare data. It is inspired by real-world healthcare workflows and is not an implementation for an actual hospital or healthcare organization.

## 2. Business Objectives

- Build reliable batch and near-real-time data pipelines.
- Process healthcare data from multiple source systems.
- Remove duplicate and invalid records.
- Maintain data quality and validation rules.
- Implement audit logging and pipeline monitoring.
- Create analytical datasets for reporting.
- Automate pipeline execution using Apache Airflow.
- Use Dataform for SQL-based data transformations.
- Optimize cloud resource usage and control costs.

## 3. End-to-End Architecture

```mermaid
flowchart TD

    subgraph SOURCES["Data Sources"]
        A["Synthetic Healthcare CSV Files"]
        B["Google Cloud Pub/Sub Events"]
    end

    subgraph PROCESSING["Data Processing"]
        C["PySpark Batch Pipelines"]
        D["Apache Beam Streaming Pipelines"]
        E["Google Cloud Dataflow"]
    end

    subgraph STORAGE["Google BigQuery"]
        F["Silver Layer - Validated Data"]
        G["Gold Layer - Analytical Tables"]
        H["Healthcare Audit Dataset"]
        I["Healthcare Dataform Dataset"]
    end

    subgraph ORCHESTRATION["Workflow Orchestration and Quality"]
        J["Apache Airflow - 8 DAGs"]
        K["Data Quality - 22 Rules"]
        L["NRT Monitoring"]
        M["Dataform Core"]
    end

    A --> C
    C --> F

    B --> E
    E --> D
    D --> F

    F --> G
    F --> M
    M --> I

    J -.-> C
    J -.-> G
    J -.-> K
    J -.-> L
    J -.-> M

    C --> H
    D --> H
    K --> H
    L --> H

## 4. Technology Stack

- **Cloud Platform:** Google Cloud Platform
- **Programming:** Python, SQL, PySpark
- **Batch Processing:** PySpark
- **Streaming Processing:** Apache Beam and Google Cloud Dataflow
- **Messaging:** Google Cloud Pub/Sub
- **Data Warehouse:** Google BigQuery
- **Data Lake Storage:** Google Cloud Storage
- **Workflow Orchestration:** Apache Airflow
- **SQL Transformation:** Dataform
- **Operating Environment:** Windows and WSL2 Ubuntu
- **Version Control:** Git

## 5. Batch Data Pipelines

Five batch pipelines were implemented.

| Pipeline | Input Records | Valid Records | Rejected Records | Duplicates |
|---|---:|---:|---:|---:|
| Patient Master | 1,002 | 992 | 8 | 2 |
| Patient Encounters | 3,005 | 2,992 | 8 | 5 |
| Lab Results | 5,013 | 4,992 | 8 | 13 |
| Medication Orders | 5,020 | 5,000 | 10 | 10 |
| Appointments | 5,020 | 5,000 | 10 | 10 |

### Batch Processing Responsibilities

1. Read healthcare source files.
2. Validate mandatory fields.
3. Identify duplicate records.
4. Validate dates and business rules.
5. Check patient and encounter references.
6. Separate valid and rejected records.
7. Generate clean output datasets.
8. Load validated data into BigQuery.
9. Record execution metrics in audit tables.

## 6. Near-Real-Time Data Pipelines

Three event-driven pipelines were implemented using Pub/Sub, Apache Beam, and Dataflow.

| Pipeline | Messaging Topic | Valid Events | Rejected Events |
|---|---|---:|---:|
| Patient Registration | healthcare-patient-registration-events | 8 | 2 |
| Lab Results | healthcare-lab-results-events | 8 | 2 |
| Patient Vitals | healthcare-patient-vitals-events | 8 | 2 |
| **Total** | | **24** | **6** |

### Streaming Architecture

1. Events are published to Google Cloud Pub/Sub.
2. Apache Beam reads incoming messages.
3. Data validation rules are applied.
4. Valid events are written to BigQuery Silver tables.
5. Invalid events are routed to rejected-record tables.
6. Event processing results are captured in audit tables.

The streaming pipelines were tested with sample events. Dataflow jobs were stopped after validation to control cloud costs.

## 7. BigQuery Data Architecture

The project uses a layered data architecture.

### Silver Layer

Stores validated and cleansed healthcare records.

Main tables:

- patient_master
- patient_encounters
- lab_results
- medication_orders
- appointments
- patient_registration_events
- lab_results_events
- patient_vitals_events

### Gold Layer

Contains business-ready analytical tables.

| Table | Purpose |
|---|---|
| patient_summary | Patient-level clinical summary |
| hospital_daily_metrics | Daily hospital performance |
| department_performance | Department-level analytics |
| lab_test_summary | Laboratory test analytics |
| medication_usage_summary | Medication utilization |
| appointment_summary | Appointment analytics |

## 8. Apache Airflow Orchestration

Eight Airflow DAGs were implemented to orchestrate the healthcare data platform.

| No. | DAG Name | Responsibility |
|---|---|---|
| 1 | dag_patient_data_ingestion | Patient master ingestion |
| 2 | dag_patient_master_transformation | Gold patient summary transformation |
| 3 | dag_patient_encounter_processing | Encounter processing and loading |
| 4 | dag_lab_results_processing | Laboratory data processing |
| 5 | dag_medication_data_processing | Medication data processing |
| 6 | dag_healthcare_nrt_monitoring | Near-real-time pipeline monitoring |
| 7 | dag_healthcare_data_quality | Data quality validation |
| 8 | dag_healthcare_dataform_execution | Dataform compilation and execution |

### Airflow Implementation

- PythonOperator and BashOperator.
- Task dependencies and sequential execution.
- Source file validation.
- Pipeline execution and BigQuery loading.
- Data quality verification.
- Monitoring and reporting.
- Task retry configuration.
- Cross-platform orchestration using WSL2 and Windows PowerShell.

**Implementation result:** All eight DAG workflows were executed successfully, with all their tasks reaching SUCCESS.

## 9. Data Quality Framework

A centralized data quality framework was implemented using BigQuery SQL.

The framework validates:

- Duplicate primary identifiers.
- Mandatory fields.
- Invalid dates.
- Patient reference integrity.
- Encounter reference integrity.
- Patient and encounter relationship consistency.
- Appointment booking chronology.
- Medication order chronology.
- Laboratory result date consistency.

### Data Quality Results

The framework executed 22 validation rules across the five Silver tables.

| Metric | Result |
|---|---:|
| Validation Rules | 22 |
| Passed Rules | 22 |
| Failed Rules | 0 |
| Failure Rate | 0% |

Results are stored in:

`healthcare_audit.data_quality_audit`

## 10. Audit and Monitoring Framework

Four centralized audit tables were created.

| Table | Purpose |
|---|---|
| pipeline_execution_audit | Tracks pipeline execution status and metrics |
| data_quality_audit | Stores data quality validation results |
| pipeline_error_logs | Stores pipeline error information |
| nrt_event_audit | Tracks near-real-time event processing |

The audit framework captures execution status, records read, records written, rejected records, duplicate records, execution duration, and event-processing metrics.

## 11. Dataform Implementation

Dataform Core was integrated to manage SQL-based transformations.

### Implementation Details

- Initialized a local Dataform project.
- Configured BigQuery as the warehouse.
- Created source declarations for Silver tables.
- Developed a patient clinical summary model.
- Compiled the Dataform project.
- Executed the model against BigQuery.
- Verified record counts and duplicate identifiers.

### Dataform Model

`healthcare_dataform.patient_clinical_summary`

Verification results:

| Metric | Result |
|---|---:|
| Total Patients | 992 |
| Unique Patients | 992 |
| Duplicate Patients | 0 |

Dataform execution was orchestrated through the eighth Airflow DAG.

## 12. Project Execution Results

The project successfully demonstrates:

- Five completed batch pipelines.
- Three tested near-real-time pipelines.
- Eight successfully executed Airflow DAGs.
- Six Gold analytical tables.
- Four centralized audit tables.
- Twenty-two successful data quality rules.
- One successfully executed Dataform clinical summary model.
- Valid and rejected record separation.
- End-to-end BigQuery integration.

## 13. Cost Optimization

Cost management was considered throughout implementation.

- Used local Apache Airflow instead of a continuously running Cloud Composer environment.
- Used limited Dataflow worker capacity during streaming tests.
- Stopped Dataflow jobs after testing.
- Avoided unnecessary Compute Engine instances.
- Reused existing GCP resources.
- Used small synthetic datasets.
- Monitored BigQuery storage and cloud resources.

## Airflow DAG Execution Evidence

The project includes eight Airflow DAGs for batch processing, data quality,
Dataform execution, and real-time pipeline monitoring.

The screenshot below shows the Airflow DAG overview.

![Airflow DAG Overview](docs/images/airflow-dags-overview.png)

## BigQuery Data Warehouse Evidence

### Silver Layer – Validated Healthcare Data

The Silver layer contains cleaned, deduplicated, and validated healthcare records.

![BigQuery Silver Tables](docs/images/bigquery-silver-tables.png)

### Gold Layer – Analytical Data

The Gold layer contains business-ready analytical tables for healthcare reporting and insights.

![BigQuery Gold Tables](docs/images/bigquery-gold-tables.png)

## 14. Repository Structure

## Project Structure

```text
healthcare-data-engineering/
│
├── data/
│   └── source/
│       ├── appointments/
│       ├── encounters/
│       ├── labs/
│       ├── medications/
│       └── patients/
│
├── dags/
│   ├── dag_patient_data_ingestion.py
│   ├── dag_patient_master_transformation.py
│   ├── dag_patient_encounter_processing.py
│   ├── dag_lab_results_processing.py
│   ├── dag_medication_data_processing.py
│   ├── dag_healthcare_nrt_monitoring.py
│   ├── dag_healthcare_data_quality.py
│   └── dag_healthcare_dataform_execution.py
│
├── dataform/
│   └── healthcare_dataform/
│       ├── definitions/
│       └── workflow_settings.yaml
│
├── docs/
│   ├── architecture.md
│   ├── pipeline_documentation.md
│   ├── airflow_dag_documentation.md
│   ├── data_quality_and_audit.md
│   ├── dataform_documentation.md
│   └── setup_and_execution_guide.md
│
├── pipelines/
│   ├── batch/
│   └── nrt/
│
├── scripts/
│
├── sql/
│
├── utils/
│   └── audit_logger.py
│
├── .gitignore
└── README.md
```

## 15. Key Engineering Concepts Demonstrated

- ETL and ELT architecture.
- Batch and event-driven processing.
- Data cleansing and deduplication.
- Data validation and reconciliation.
- Idempotent pipeline design.
- Incremental processing concepts.
- Referential integrity.
- BigQuery partitioning and clustering concepts.
- Workflow orchestration.
- Centralized audit logging.
- Error handling and rejected-record management.
- SQL transformations and analytical modeling.
- Cloud cost optimization.

## 16. Future Enhancements

- Implement automated CI/CD deployment.
- Add comprehensive automated unit and integration tests.
- Introduce schema evolution handling.
- Add alert notifications for pipeline failures.
- Implement incremental and change data capture processing.
- Add dashboard visualizations for healthcare analytics.
- Expand Dataform assertions and dependency management.

---

**Project:** Healthcare Data Engineering Platform
**Cloud:** Google Cloud Platform
**Primary Warehouse:** BigQuery
**Orchestration:** Apache Airflow
**Processing:** PySpark and Apache Beam
**Transformation:** Dataform
