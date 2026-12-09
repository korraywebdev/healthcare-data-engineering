# Project Setup and Execution Guide

## 1. Overview

This document explains the development environment, configuration, and execution process for the Healthcare Data Engineering project.

The project uses Google Cloud Platform services along with local development tools to implement batch processing, near-real-time streaming, data quality validation, SQL transformations, and workflow orchestration.

The guide is intended for developers who want to understand or reproduce the project.

## 2. Technology Prerequisites

The project was developed and tested using the following environment.

| Technology | Version / Configuration |
|---|---|
| Operating System | Windows 10 with WSL2 Ubuntu |
| Python | 3.14.7 |
| Java | OpenJDK 21 |
| Apache Spark | 4.0.5 |
| Apache Beam | 2.77.0 |
| Apache Airflow | 3.4.0 |
| Node.js | 24.19.0 |
| npm | 11.17.0 |
| Dataform CLI | 3.1.3 |
| Google Cloud SDK | 592.0.0 |
| BigQuery | Google Cloud |
| Development Editor | Visual Studio Code / Notepad |

Versions represent the development environment used for this project. A fresh environment should use compatible dependency versions and be validated before execution.

## 3. Repository Structure

The project follows a modular folder structure.

```text
healthcare-data-engineering/
│
├── config/
│
├── data/
│   ├── source/
│   ├── processed/
│   └── rejected/
│
├── dataform/
│   └── healthcare_dataform/
│       ├── definitions/
│       └── workflow_settings.yaml
│
├── docs/
│
├── logs/
│
├── pipelines/
│   ├── batch/
│   └── streaming/
│
├── scripts/
│
├── sql/
│
├── tests/
│
├── utils/
│
├── .gitignore
└── README.md
```

The source data contains synthetic healthcare records created for development and testing.

## 4. Local Environment Setup

### Step 1: Navigate to the Project

Open Windows PowerShell.

```powershell
cd C:\Users\Dell\healthcare-data-engineering
```

### Step 2: Activate Python Virtual Environment

```powershell
.\.venv\Scripts\Activate.ps1
```

Verify Python:

```powershell
python --version
```

### Step 3: Verify Java

```powershell
java -version
```

Java is used by the local Apache Spark environment.

### Step 4: Verify PySpark

```powershell
python -c "import pyspark; print(pyspark.__version__)"
```

### Step 5: Verify Apache Beam

```powershell
python -c "import apache_beam; print(apache_beam.__version__)"
```

## 5. Google Cloud Configuration

The project uses the following Google Cloud configuration.

| Configuration | Value |
|---|---|
| Project ID | `gcp-project-2-511512` |
| Region | `us-central1` |
| BigQuery Location | `US` |
| Dataflow Bucket | `gs://gcp-project-2-511512-healthcare-dataflow` |

### Step 1: Authenticate with Google Cloud

```powershell
gcloud auth login
```

Configure the active project:

```powershell
gcloud config set project gcp-project-2-511512
```

### Step 2: Configure Application Default Credentials

```powershell
gcloud auth application-default login
```

Set the quota project:

```powershell
gcloud auth application-default set-quota-project gcp-project-2-511512
```

### Step 3: Verify Authentication

```powershell
gcloud auth list
```

```powershell
gcloud config get-value project
```

### Step 4: Verify BigQuery Access

```powershell
bq ls
```

The required BigQuery datasets include:

- `silver`
- `gold`
- `healthcare_audit`
- `healthcare_dataform`

The required datasets and resources must exist before running the corresponding workflows.

## 6. Batch Pipeline Execution

The project includes five PySpark-based batch pipelines.

| Pipeline | Python File |
|---|---|
| Patient Master | `patient_master_pipeline.py` |
| Patient Encounters | `patient_encounter_pipeline.py` |
| Lab Results | `lab_results_pipeline.py` |
| Medication Orders | `medication_orders_pipeline.py` |
| Appointments | `appointment_pipeline.py` |

All batch scripts are maintained under:

`pipelines/batch/`

### Processing Steps

Each batch pipeline follows a common processing pattern:

1. Read source CSV files.
2. Validate mandatory fields.
3. Identify duplicate records.
4. Apply business validation rules.
5. Separate rejected records.
6. Generate cleaned output.
7. Load the valid records into BigQuery Silver tables.
8. Record execution metrics in the audit framework.

The project uses synthetic datasets for testing and validation.

## 7. Near-Real-Time Streaming

The project contains three Apache Beam streaming pipelines.

| Pipeline | Pub/Sub Topic |
|---|---|
| Patient Registration | `healthcare-patient-registration-events` |
| Lab Results | `healthcare-lab-results-events` |
| Patient Vitals | `healthcare-patient-vitals-events` |

### Processing Architecture

```text
Synthetic Event Producer
          |
          v
    Google Pub/Sub
          |
          v
   Apache Beam Pipeline
          |
          v
      Dataflow
          |
          v
   Data Validation
       /     \
      /       \
     v         v
Valid Events  Rejected Events
     |         |
     v         v
 BigQuery    BigQuery
 Silver      Rejected Tables
     |
     v
 Audit Logging
```

### Streaming Processing Steps

1. Publish synthetic events to Pub/Sub.
2. Read events using Apache Beam.
3. Parse and validate event data.
4. Process valid events.
5. Route invalid events to rejected-record tables.
6. Write processing outcomes to BigQuery.
7. Record event-level audit information.

The streaming pipelines were executed for validation and stopped after testing to avoid unnecessary ongoing resource usage.

## 8. Apache Airflow Setup

Airflow runs locally inside WSL2 Ubuntu.

### Step 1: Enter Ubuntu

From Windows PowerShell:

```powershell
wsl -d Ubuntu
```

### Step 2: Navigate to Airflow Project

```bash
cd ~/airflow-healthcare
```

### Step 3: Activate the Virtual Environment

```bash
source airflow-venv/bin/activate
```

### Step 4: Configure Airflow Home

```bash
export AIRFLOW_HOME=~/airflow-healthcare/airflow_home
```

### Step 5: Configure Memory-Friendly Settings

```bash
export AIRFLOW__CORE__PARALLELISM=2
export AIRFLOW__CORE__MAX_ACTIVE_TASKS_PER_DAG=1
export AIRFLOW__CORE__MAX_ACTIVE_RUNS_PER_DAG=1
export AIRFLOW__SCHEDULER__PARSING_PROCESSES=1
```

### Step 6: Start Airflow

```bash
airflow standalone
```

Open the Airflow interface:

`http://localhost:8080`

The DAG files are maintained in the Airflow DAG directory.

### Implemented DAGs

1. `dag_patient_data_ingestion`
2. `dag_patient_master_transformation`
3. `dag_patient_encounter_processing`
4. `dag_lab_results_processing`
5. `dag_medication_data_processing`
6. `dag_healthcare_nrt_monitoring`
7. `dag_healthcare_data_quality`
8. `dag_healthcare_dataform_execution`

All eight DAG workflows completed successfully during project validation.

## 9. Dataform Setup and Execution

The Dataform project is maintained at:

`dataform/healthcare_dataform/`

### Prerequisites

- Node.js
- npm
- Dataform CLI
-