import csv
import sys
import traceback
from pathlib import Path

# ==========================================
# 1. PROJECT PATH AND AUDIT IMPORT
# ==========================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from utils.audit_logger import AuditLogger


# ==========================================
# 2. PROJECT CONFIGURATION
# ==========================================

INPUT_FILE = (
    PROJECT_ROOT
    / "data"
    / "source"
    / "encounters"
    / "patient_encounters_messy.csv"
)

PATIENT_MASTER_FILE = (
    PROJECT_ROOT
    / "data"
    / "processed"
    / "patient_master.csv"
)

SILVER_OUTPUT = (
    PROJECT_ROOT
    / "data"
    / "processed"
    / "patient_encounters.csv"
)

REJECTED_OUTPUT = (
    PROJECT_ROOT
    / "data"
    / "rejected"
    / "patient_encounters_rejected.csv"
)


# ==========================================
# 3. VALIDATION REFERENCE DATA
# ==========================================

VALID_HOSPITALS = [
    "H001",
    "H002",
    "H003",
    "H004"
]

VALID_DEPARTMENTS = [
    "Cardiology",
    "Neurology",
    "Oncology",
    "Pediatrics",
    "Orthopedics",
    "General Medicine",
    "Emergency"
]

VALID_ENCOUNTER_TYPES = [
    "Inpatient",
    "Outpatient",
    "Emergency"
]

VALID_STATUSES = [
    "Completed",
    "Cancelled",
    "In Progress"
]

VALID_DOCTORS = [
    "D001", "D002", "D003", "D004",
    "D005", "D006", "D007", "D008"
]


# ==========================================
# 4. LOCAL CSV OUTPUT FUNCTION
# ==========================================

def write_local_csv(dataframe, output_file):

    output_file.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    rows = dataframe.collect()

    with open(
        output_file,
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=dataframe.columns
        )

        writer.writeheader()

        for row in rows:

            record = row.asDict()

            record = {
                key: (
                    value.isoformat()
                    if hasattr(value, "isoformat")
                    else value
                )
                for key, value in record.items()
            }

            writer.writerow(record)

    print("File saved:", output_file)


# ==========================================
# 5. INITIALIZE AUDIT LOGGER
# ==========================================

audit = AuditLogger(
    pipeline_name="patient_encounter_pipeline",
    pipeline_type="BATCH",
    source_name="patient_encounters_messy.csv",
    target_table="silver.patient_encounters"
)

audit_started = False
current_stage = "INITIALIZATION"


# ==========================================
# 6. CREATE SPARK SESSION
# ==========================================

spark = (
    SparkSession.builder
    .appName("Healthcare_Patient_Encounter_Pipeline")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


try:

    # ==========================================
    # 7. START PIPELINE AUDIT
    # ==========================================

    current_stage = "AUDIT_START"

    audit.start()
    audit_started = True

    print("\n========== PATIENT ENCOUNTER PIPELINE ==========")


    # ==========================================
    # 8. READ ENCOUNTER DATA
    # ==========================================

    current_stage = "READ_SOURCE_DATA"

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(str(INPUT_FILE))
    )

    incoming_count = df.count()

    print("Incoming records:", incoming_count)


    # ==========================================
    # 9. REMOVE DUPLICATES
    # ==========================================

    current_stage = "REMOVE_DUPLICATES"

    df = df.dropDuplicates(["encounter_id"])

    unique_count = df.count()

    duplicates_removed = incoming_count - unique_count

    print("Duplicates removed:", duplicates_removed)


    # ==========================================
    # 10. READ PATIENT MASTER REFERENCE
    # ==========================================

    current_stage = "READ_PATIENT_REFERENCE"

    patient_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(str(PATIENT_MASTER_FILE))
    )

    patient_reference = (
        patient_df
        .select(
            F.col("patient_id").alias("master_patient_id")
        )
        .distinct()
    )


    # ==========================================
    # 11. VALIDATE DATE COLUMNS
    # ==========================================

    current_stage = "VALIDATE_DATE_COLUMNS"

    df = (
        df
        .withColumn(
            "admission_date",
            F.try_to_timestamp(
                F.col("admission_date"),
                F.lit("yyyy-MM-dd")
            ).cast("date")
        )
        .withColumn(
            "discharge_date",
            F.try_to_timestamp(
                F.col("discharge_date"),
                F.lit("yyyy-MM-dd")
            ).cast("date")
        )
    )


    # ==========================================
    # 12. PATIENT REFERENCE JOIN
    # ==========================================

    current_stage = "PATIENT_REFERENCE_VALIDATION"

    df = df.join(
        patient_reference,
        df["patient_id"] == patient_reference["master_patient_id"],
        "left"
    )


    # ==========================================
    # 13. DATA QUALITY VALIDATIONS
    # ==========================================

    current_stage = "DATA_QUALITY_VALIDATION"

    df = df.withColumn(
        "rejection_reason",
        F.concat_ws(
            " | ",

            F.when(
                F.col("encounter_id").isNull()
                | (F.trim(F.col("encounter_id")) == ""),
                "Missing encounter ID"
            ),

            F.when(
                F.col("patient_id").isNull()
                | (F.trim(F.col("patient_id")) == "")
                | F.col("master_patient_id").isNull(),
                "Invalid or missing patient ID"
            ),

            F.when(
                F.col("hospital_id").isNull()
                | (F.trim(F.col("hospital_id")) == "")
                | (~F.trim(F.col("hospital_id")).isin(VALID_HOSPITALS)),
                "Invalid or missing hospital ID"
            ),

            F.when(
                F.col("department").isNull()
                | (~F.trim(F.col("department")).isin(VALID_DEPARTMENTS)),
                "Invalid department"
            ),

            F.when(
                F.col("doctor_id").isNull()
                | (~F.trim(F.col("doctor_id")).isin(VALID_DOCTORS)),
                "Invalid doctor ID"
            ),

            F.when(
                F.col("encounter_type").isNull()
                | (~F.trim(F.col("encounter_type")).isin(VALID_ENCOUNTER_TYPES)),
                "Invalid encounter type"
            ),

            F.when(
                F.col("encounter_status").isNull()
                | (~F.trim(F.col("encounter_status")).isin(VALID_STATUSES)),
                "Invalid encounter status"
            ),

            F.when(
                F.col("admission_date").isNull(),
                "Invalid or missing admission date"
            ),

            F.when(
                F.col("discharge_date").isNull(),
                "Invalid or missing discharge date"
            ),

            F.when(
                F.col("admission_date").isNotNull()
                & F.col("discharge_date").isNotNull()
                & (F.col("discharge_date") < F.col("admission_date")),
                "Discharge date before admission date"
            )
        )
    )


    # ==========================================
    # 14. SPLIT VALID AND REJECTED DATA
    # ==========================================

    current_stage = "SPLIT_VALID_REJECTED_DATA"

    valid_df = df.filter(
        F.col("rejection_reason") == ""
    )

    rejected_df = df.filter(
        F.col("rejection_reason") != ""
    )


    # ==========================================
    # 15. PREPARE SILVER DATA
    # ==========================================

    current_stage = "PREPARE_SILVER_DATA"

    silver_df = valid_df.select(
        "encounter_id",
        "patient_id",
        "hospital_id",
        "department",
        "doctor_id",
        "encounter_type",
        "admission_date",
        "discharge_date",
        "encounter_status"
    )


    # ==========================================
    # 16. COUNT VALID AND REJECTED RECORDS
    # ==========================================

    current_stage = "COUNT_PIPELINE_RECORDS"

    valid_count = valid_df.count()

    rejected_count = rejected_df.count()

    print("\n========== PIPELINE SUMMARY ==========")

    print("Incoming records:", incoming_count)
    print("Duplicates removed:", duplicates_removed)
    print("Unique encounters:", unique_count)
    print("Valid encounters:", valid_count)
    print("Rejected encounters:", rejected_count)


    # ==========================================
    # 17. SAVE OUTPUT FILES
    # ==========================================

    current_stage = "WRITE_OUTPUT_FILES"

    write_local_csv(
        silver_df,
        SILVER_OUTPUT
    )

    write_local_csv(
        rejected_df,
        REJECTED_OUTPUT
    )


    # ==========================================
    # 18. REJECTION REASON SUMMARY
    # ==========================================

    current_stage = "REJECTION_REASON_SUMMARY"

    print("\n========== REJECTION REASONS ==========")

    rejected_df.groupBy(
        "rejection_reason"
    ).count().show(
        truncate=False
    )


    # ==========================================
    # 19. UPDATE PIPELINE AUDIT METRICS
    # ==========================================

    current_stage = "UPDATE_AUDIT_METRICS"

    audit.set_metrics(
        records_read=incoming_count,
        records_written=valid_count,
        records_rejected=rejected_count,
        duplicates_removed=duplicates_removed
    )


    # ==========================================
    # 20. LOG DATA QUALITY RESULTS
    # ==========================================

    current_stage = "LOG_DATA_QUALITY"

    audit.log_data_quality(
        rule_name="patient_encounter_validation",
        rule_description=(
            "Validates encounter IDs, patient references, "
            "hospital IDs, departments, doctors, encounter types, "
            "statuses and admission/discharge dates."
        ),
        records_checked=unique_count,
        records_passed=valid_count,
        records_failed=rejected_count
    )


    # ==========================================
    # 21. COMPLETE PIPELINE AUDIT
    # ==========================================

    current_stage = "COMPLETE_AUDIT"

    audit.complete()

    print("\nAudit status: SUCCESS")

    print("\nPatient Encounter Pipeline completed successfully!")


except Exception as error:

    print("\n========== PIPELINE FAILED ==========")

    print("Failed stage:", current_stage)
    print("Error:", str(error))

    traceback.print_exc()

    if audit_started:

        try:

            audit.fail(str(error))

            audit.log_error(
                error_message=str(error),
                error_stage=current_stage,
                error_type=type(error).__name__,
                source_file=str(INPUT_FILE),
                retry_count=0
            )

        except Exception as audit_error:

            print("Audit logging also failed:", str(audit_error))

    raise


finally:

    spark.stop()