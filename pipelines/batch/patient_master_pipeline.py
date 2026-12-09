import sys
import traceback

from pathlib import Path

# Add project root to Python import path
PROJECT_ROOT = Path(__file__).resolve().parents[2]

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from utils.audit_logger import AuditLogger


# ==================================================
# 1. PROJECT PATHS
# ==================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

INPUT_FILE = (
    PROJECT_ROOT
    / "data"
    / "source"
    / "patients"
    / "patient_registration_messy.csv"
)

SILVER_OUTPUT = (
    PROJECT_ROOT
    / "data"
    / "processed"
    / "patient_master.csv"
)

REJECTED_OUTPUT = (
    PROJECT_ROOT
    / "data"
    / "rejected"
    / "patient_master_rejected.csv"
)


# ==================================================
# 2. IMPORT CSV WRITER
# ==================================================

import csv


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


# ==================================================
# 3. INITIALIZE AUDIT LOGGER
# ==================================================

audit = AuditLogger(
    pipeline_name="patient_master_pipeline",
    pipeline_type="BATCH",
    source_name="patient_registration_messy.csv",
    target_table="silver.patient_master"
)


spark = None

audit_started = False


# ==================================================
# 4. MAIN PIPELINE
# ==================================================

try:

    print("\n========== PATIENT MASTER PIPELINE ==========")

    # Start audit

    audit.start()

    audit_started = True

    # --------------------------------------------------
    # CREATE SPARK SESSION
    # --------------------------------------------------

    spark = (
        SparkSession.builder
        .appName("PatientMasterPipeline")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    # --------------------------------------------------
    # READ BRONZE SOURCE DATA
    # --------------------------------------------------

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(str(INPUT_FILE))
    )

    records_read = df.count()

    print("Incoming records:", records_read)

    # --------------------------------------------------
    # REMOVE DUPLICATE PATIENT IDS
    # --------------------------------------------------

    before_dedup = records_read

    df = df.dropDuplicates(["patient_id"])

    after_dedup = df.count()

    duplicates_removed = before_dedup - after_dedup

    print("Duplicates removed:", duplicates_removed)

    # --------------------------------------------------
    # PARSE DATE COLUMNS SAFELY
    # --------------------------------------------------

    df = (
        df
        .withColumn(
            "date_of_birth",
            F.try_to_timestamp(
                F.col("date_of_birth"),
                F.lit("yyyy-MM-dd")
            ).cast("date")
        )
        .withColumn(
            "registration_date",
            F.try_to_timestamp(
                F.col("registration_date"),
                F.lit("yyyy-MM-dd")
            ).cast("date")
        )
    )

    # --------------------------------------------------
    # DEFINE DATA QUALITY RULES
    # --------------------------------------------------

    valid_genders = ["Male", "Female", "Other"]

    valid_hospitals = ["H001", "H002", "H003", "H004"]

    df = df.withColumn(
        "rejection_reason",
        F.concat_ws(
            " | ",

            F.when(
                F.col("patient_id").isNull()
                | (F.trim("patient_id") == ""),
                "Missing patient ID"
            ),

            F.when(
                F.col("first_name").isNull()
                | (F.trim("first_name") == ""),
                "Missing first name"
            ),

            F.when(
                F.col("last_name").isNull()
                | (F.trim("last_name") == ""),
                "Missing last name"
            ),

            F.when(
                F.col("gender").isNull()
                | (F.trim(F.col("gender")) == "")
                | (~F.trim(F.col("gender")).isin(valid_genders)),
                "Invalid gender"
            ),

            F.when(
                F.col("date_of_birth").isNull(),
                "Invalid or missing date of birth"
            ),

            F.when(
                F.col("registration_date").isNull(),
                "Invalid or missing registration date"
            ),

            F.when(
                F.col("date_of_birth") > F.col("registration_date"),
                "Date of birth is after registration date"
            ),

            F.when(
                F.col("city").isNull()
                | (F.trim("city") == ""),
                "Missing city"
            ),

            F.when(
                F.col("hospital_id").isNull()
                | (F.trim(F.col("hospital_id")) == "")
                | (~F.trim(F.col("hospital_id")).isin(valid_hospitals)),
                "Invalid or missing hospital ID"
            )
        )
    )

    # --------------------------------------------------
    # SEPARATE VALID AND REJECTED RECORDS
    # --------------------------------------------------

    df_valid = df.filter(
        F.col("rejection_reason") == ""
    )

    df_rejected = df.filter(
        F.col("rejection_reason") != ""
    )

    # --------------------------------------------------
    # SELECT SILVER COLUMNS
    # --------------------------------------------------

    silver_df = df_valid.select(
        "patient_id",
        "first_name",
        "last_name",
        "gender",
        "date_of_birth",
        "city",
        "registration_date",
        "hospital_id"
    )

    # --------------------------------------------------
    # WRITE SILVER OUTPUT
    # --------------------------------------------------

    write_local_csv(
        silver_df,
        SILVER_OUTPUT
    )

    # --------------------------------------------------
    # WRITE REJECTED OUTPUT
    # --------------------------------------------------

    write_local_csv(
        df_rejected,
        REJECTED_OUTPUT
    )

    # --------------------------------------------------
    # CAPTURE FINAL COUNTS
    # --------------------------------------------------

    records_written = silver_df.count()

    records_rejected = df_rejected.count()

    print("\n========== PIPELINE SUMMARY ==========")

    print("Incoming records:", records_read)

    print("Duplicates removed:", duplicates_removed)

    print("Unique records:", after_dedup)

    print("Valid records:", records_written)

    print("Rejected records:", records_rejected)

    # --------------------------------------------------
    # PRINT REJECTION REASONS
    # --------------------------------------------------

    print("\n========== REJECTION REASONS ==========")

    df_rejected.groupBy("rejection_reason").count().show(
        truncate=False
    )

    # --------------------------------------------------
    # UPDATE AUDIT METRICS
    # --------------------------------------------------

    audit.set_metrics(
        records_read=records_read,
        records_written=records_written,
        records_rejected=records_rejected,
        duplicates_removed=duplicates_removed
    )

    # --------------------------------------------------
    # INSERT DATA QUALITY AUDIT
    # --------------------------------------------------

    audit.log_data_quality(
        rule_name="PATIENT_MASTER_VALIDATION",
        rule_description=(
            "Patient ID, names, gender, dates, "
            "city and hospital validation"
        ),
        records_checked=records_written + records_rejected,
        records_passed=records_written,
        records_failed=records_rejected
    )

    # --------------------------------------------------
    # COMPLETE EXECUTION AUDIT
    # --------------------------------------------------

    audit.complete()

    print("\nPatient Master Pipeline completed successfully!")

except Exception as error:

    print("\nPIPELINE FAILED:", str(error))

    print(traceback.format_exc())

    if audit_started:

        try:

            audit.fail(str(error))

            audit.log_error(
                error_message=str(error),
                error_stage="PATIENT_MASTER_PROCESSING",
                error_type=type(error).__name__,
                source_file="patient_registration_messy.csv",
                retry_count=0
            )

        except Exception as audit_error:

            print(
                "Audit logging failed:",
                str(audit_error)
            )

    raise

finally:

    if spark is not None:

        spark.stop()

        print("Spark session stopped.")
