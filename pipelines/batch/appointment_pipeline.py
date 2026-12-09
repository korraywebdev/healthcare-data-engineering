from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pathlib import Path
import csv
import sys
import traceback


# ============================================================
# HEALTHCARE APPOINTMENT PROCESSING PIPELINE
# Bronze -> Silver + Rejected
# ============================================================

BASE_DIR = Path(__file__).resolve().parents[2]

# Reusable BigQuery audit logger
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

from utils.audit_logger import AuditLogger

audit = AuditLogger(
    pipeline_name="appointment_pipeline",
    pipeline_type="BATCH",
    source_name="appointments_messy.csv",
    target_table="silver.appointments"
)

audit_started = False
current_stage = "INITIALIZATION"


SOURCE_FILE = (
    BASE_DIR / "data" / "source" / "appointments"
    / "appointments_messy.csv"
)

PATIENT_FILE = (
    BASE_DIR / "data" / "processed"
    / "patient_master.csv"
)

OUTPUT_FILE = (
    BASE_DIR / "data" / "processed"
    / "appointments.csv"
)

REJECTED_FILE = (
    BASE_DIR / "data" / "rejected"
    / "appointments_rejected.csv"
)


# ============================================================
# REFERENCE DATA
# ============================================================

VALID_HOSPITALS = ["H001", "H002", "H003", "H004"]

VALID_DEPARTMENTS = [
    "General Medicine",
    "Cardiology",
    "Neurology",
    "Orthopedics",
    "Pediatrics",
    "Dermatology",
    "ENT"
]

VALID_DOCTORS = [
    f"DOC{i:03d}" for i in range(1, 21)
]

VALID_APPOINTMENT_TYPES = [
    "Consultation",
    "Follow-up",
    "Diagnostic",
    "Vaccination",
    "Specialist"
]

VALID_STATUSES = [
    "Scheduled",
    "Completed",
    "Cancelled",
    "No-Show"
]

VALID_CANCELLATION_REASONS = [
    "Patient Request",
    "Doctor Unavailable",
    "Emergency",
    "Rescheduled",
    "Other"
]


# ============================================================
# SPARK SESSION
# ============================================================

spark = (
    SparkSession.builder
    .appName("HealthcareAppointmentPipeline")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


# ============================================================
# CSV OUTPUT HELPER
# ============================================================

def write_csv_file(dataframe, output_path):

    records = dataframe.collect()

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    with open(
        output_path,
        "w",
        encoding="utf-8",
        newline=""
    ) as file:

        writer = csv.writer(file)

        writer.writerow(dataframe.columns)

        for row in records:

            writer.writerow([
                "" if value is None else value
                for value in row
            ])

    print(f"File created: {output_path}")


# ============================================================
# MAIN PIPELINE
# ============================================================

def main():

    global audit_started, current_stage

    current_stage = "AUDIT_START"
    print("\\nStarting appointment pipeline audit...")
    audit.start()
    audit_started = True

    print("\n" + "=" * 65)
    print(" HEALTHCARE APPOINTMENT PROCESSING PIPELINE")
    print("=" * 65)

    # --------------------------------------------------------
    current_stage = "READ_SOURCE_DATA"

    # STEP 1: READ BRONZE APPOINTMENT DATA
    # --------------------------------------------------------

    print("\nSTEP 1: Reading appointment source data")

    if not SOURCE_FILE.exists():
        raise FileNotFoundError(
            f"Source file not found: {SOURCE_FILE}"
        )

    appointments = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(str(SOURCE_FILE))
    )

    incoming_count = appointments.count()

    print(f"Incoming records: {incoming_count}")

    # --------------------------------------------------------
    # STEP 2: STANDARDIZE STRING COLUMNS
    # --------------------------------------------------------

    print("\nSTEP 2: Standardizing source columns")

    for column in appointments.columns:

        appointments = appointments.withColumn(
            column,
            F.trim(F.col(column))
        )

    # --------------------------------------------------------
    current_stage = "LOAD_PATIENT_REFERENCE"

    # STEP 3: LOAD PATIENT MASTER REFERENCE
    # --------------------------------------------------------

    print("\nSTEP 3: Loading patient reference data")

    if not PATIENT_FILE.exists():
        raise FileNotFoundError(
            f"Patient reference file not found: {PATIENT_FILE}"
        )

    patients = (
        spark.read
        .option("header", True)
        .csv(str(PATIENT_FILE))
        .select(
            F.col("patient_id").alias("ref_patient_id")
        )
        .dropDuplicates(["ref_patient_id"])
    )

    patient_count = patients.count()

    print(f"Valid patient reference records: {patient_count}")

    # --------------------------------------------------------
    current_stage = "DEDUPLICATION"

    # STEP 4: REMOVE DUPLICATE APPOINTMENT IDS
    # --------------------------------------------------------

    print("\nSTEP 4: Removing duplicate appointment records")

    appointments = appointments.withColumn(
        "appointment_id",
        F.when(
            F.trim(F.col("appointment_id")) == "",
            F.lit(None)
        ).otherwise(F.col("appointment_id"))
    )

    # Preserve records with missing appointment IDs
    # so they can be sent to the rejected dataset.

    identified = appointments.filter(
        F.col("appointment_id").isNotNull()
    )

    missing_ids = appointments.filter(
        F.col("appointment_id").isNull()
    )

    window = Window.partitionBy(
        "appointment_id"
    ).orderBy(
        F.monotonically_increasing_id()
    )

    identified = (
        identified
        .withColumn(
            "_row_number",
            F.row_number().over(window)
        )
    )

    duplicates_removed = identified.filter(
        F.col("_row_number") > 1
    ).count()

    identified = identified.filter(
        F.col("_row_number") == 1
    ).drop("_row_number")

    appointments = identified.unionByName(
        missing_ids
    )

    after_dedup_count = appointments.count()

    print(f"Duplicates removed: {duplicates_removed}")
    print(f"Records after deduplication: {after_dedup_count}")

    # --------------------------------------------------------
    # STEP 5: SAFE DATE CONVERSION
    # --------------------------------------------------------

    print("\nSTEP 5: Parsing appointment dates")

    appointments = (
        appointments
        .withColumn(
            "appointment_date",
            F.to_date(
                F.try_to_timestamp(
                    F.col("appointment_date"),
                    F.lit("yyyy-MM-dd")
                )
            )
        )
        .withColumn(
            "booking_date",
            F.to_date(
                F.try_to_timestamp(
                    F.col("booking_date"),
                    F.lit("yyyy-MM-dd")
                )
            )
        )
    )

    # --------------------------------------------------------
    # STEP 6: PATIENT REFERENCE VALIDATION
    # --------------------------------------------------------

    print("\nSTEP 6: Validating patient references")

    appointments = appointments.join(
        patients,
        appointments.patient_id == patients.ref_patient_id,
        "left"
    )

    # --------------------------------------------------------
    current_stage = "DATA_QUALITY_VALIDATION"

    # STEP 7: DATA QUALITY VALIDATION
    # --------------------------------------------------------

    print("\nSTEP 7: Applying data quality rules")

    appointments = appointments.withColumn(
        "rejection_reason",

        F.concat_ws(
            " | ",

            F.when(
                F.col("appointment_id").isNull()
                | (F.col("appointment_id") == ""),
                "Missing appointment ID"
            ),

            F.when(
                F.col("patient_id").isNull()
                | (F.col("patient_id") == ""),
                "Missing patient ID"
            ),

            F.when(
                F.col("patient_id").isNotNull()
                & F.col("ref_patient_id").isNull(),
                "Invalid patient reference"
            ),

            F.when(
                ~F.col("hospital_id").isin(VALID_HOSPITALS)
                | F.col("hospital_id").isNull(),
                "Invalid hospital ID"
            ),

            F.when(
                ~F.col("department").isin(VALID_DEPARTMENTS)
                | F.col("department").isNull(),
                "Invalid department"
            ),

            F.when(
                ~F.col("doctor_id").isin(VALID_DOCTORS)
                | F.col("doctor_id").isNull(),
                "Invalid doctor ID"
            ),

            F.when(
                ~F.col("appointment_type").isin(
                    VALID_APPOINTMENT_TYPES
                ) | F.col("appointment_type").isNull(),
                "Invalid appointment type"
            ),

            F.when(
                ~F.col("appointment_status").isin(
                    VALID_STATUSES
                ) | F.col("appointment_status").isNull(),
                "Invalid appointment status"
            ),

            F.when(
                F.col("appointment_date").isNull(),
                "Invalid or missing appointment date"
            ),

            F.when(
                F.col("booking_date").isNull(),
                "Invalid or missing booking date"
            ),

            F.when(
                F.col("booking_date").isNotNull()
                & F.col("appointment_date").isNotNull()
                & (
                    F.col("booking_date")
                    > F.col("appointment_date")
                ),
                "Booking date after appointment date"
            ),

            F.when(
                ~F.col("appointment_time").rlike(
                    r"^([01]\d|2[0-3]):[0-5]\d$"
                ) | F.col("appointment_time").isNull(),
                "Invalid appointment time"
            ),

            F.when(
                (F.col("appointment_status") == "Cancelled")
                & (
                    ~F.col("cancellation_reason").isin(
                        VALID_CANCELLATION_REASONS
                    )
                    | F.col("cancellation_reason").isNull()
                    | (F.col("cancellation_reason") == "")
                ),
                "Missing or invalid cancellation reason"
            ),

            F.when(
                (F.col("appointment_status") != "Cancelled")
                & F.col("cancellation_reason").isNotNull()
                & (F.col("cancellation_reason") != ""),
                "Unexpected cancellation reason"
            )
        )
    )

    # --------------------------------------------------------
    # STEP 8: SPLIT VALID AND REJECTED RECORDS
    # --------------------------------------------------------

    print("\nSTEP 8: Separating valid and rejected records")

    valid_records = appointments.filter(
        F.col("rejection_reason") == ""
    )

    rejected_records = appointments.filter(
        F.col("rejection_reason") != ""
    )

    valid_records = valid_records.select(
        "appointment_id",
        "patient_id",
        "hospital_id",
        "department",
        "doctor_id",
        "appointment_type",
        "appointment_date",
        "appointment_time",
        "appointment_status",
        "booking_date",
        "cancellation_reason"
    )

    rejected_records = rejected_records.select(
        "appointment_id",
        "patient_id",
        "hospital_id",
        "department",
        "doctor_id",
        "appointment_type",
        "appointment_date",
        "appointment_time",
        "appointment_status",
        "booking_date",
        "cancellation_reason",
        "rejection_reason"
    )

    # --------------------------------------------------------
    # STEP 9: COUNT VALID AND REJECTED RECORDS
    # --------------------------------------------------------

    valid_count = valid_records.count()

    rejected_count = rejected_records.count()

    print(f"\nValid appointment records: {valid_count}")
    print(f"Rejected appointment records: {rejected_count}")

    # --------------------------------------------------------
    current_stage = "WRITE_OUTPUT_FILES"

    # STEP 10: WRITE OUTPUT FILES
    # --------------------------------------------------------

    print("\nSTEP 10: Writing output files")

    write_csv_file(
        valid_records,
        OUTPUT_FILE
    )

    write_csv_file(
        rejected_records,
        REJECTED_FILE
    )

    # --------------------------------------------------------
    # STEP 11: REJECTION REASON SUMMARY
    # --------------------------------------------------------

    print("\nSTEP 11: Rejection reason summary")

    rejected_records.groupBy(
        "rejection_reason"
    ).count().orderBy(
        F.desc("count")
    ).show(
        truncate=False
    )

    # --------------------------------------------------------
    # STEP 12: APPOINTMENT STATUS SUMMARY
    # --------------------------------------------------------

    print("\nSTEP 12: Valid appointment status summary")

    valid_records.groupBy(
        "appointment_status"
    ).count().orderBy(
        "appointment_status"
    ).show(
        truncate=False
    )

    # --------------------------------------------------------
    current_stage = "RECONCILIATION"

    # STEP 13: RECONCILIATION
    # --------------------------------------------------------

    print("\nSTEP 13: Final reconciliation")

    print(f"Incoming records:       {incoming_count}")

    print(f"Duplicates removed:     {duplicates_removed}")

    print(f"Records after dedup:    {after_dedup_count}")

    print(f"Valid records:          {valid_count}")

    print(f"Rejected records:       {rejected_count}")

    print(
        f"Valid + Rejected:       "
        f"{valid_count + rejected_count}"
    )

    reconciliation = (
        after_dedup_count
        == valid_count + rejected_count
    )

    print("\nReconciliation status:")

    if reconciliation:
        print("SUCCESS - All records accounted for")
    else:
        print("FAILED - Record count mismatch")

    # --------------------------------------------------------
    # FINAL SUMMARY
    # --------------------------------------------------------

    print("\n" + "=" * 65)
    print(" APPOINTMENT PIPELINE EXECUTION COMPLETED")
    print("=" * 65)

    print(f"Silver output: {OUTPUT_FILE}")

    print(f"Rejected output: {REJECTED_FILE}")

    print("=" * 65)

    if not reconciliation:
        raise RuntimeError(
            "Appointment reconciliation failed."
        )

    # --------------------------------------------------------
    # STEP 14: WRITE REUSABLE PIPELINE AUDIT
    # --------------------------------------------------------

    current_stage = "WRITE_AUDIT"

    print("\\n" + "=" * 65)
    print("WRITING APPOINTMENT PIPELINE AUDIT")
    print("=" * 65)

    audit.set_metrics(
        records_read=incoming_count,
        records_written=valid_count,
        records_rejected=rejected_count,
        duplicates_removed=duplicates_removed
    )

    audit.log_data_quality(
        rule_name="appointment_validation",
        rule_description=(
            "Validates appointment identifiers, patient references, "
            "hospital, department, doctor, appointment type and status, "
            "appointment and booking dates, appointment time, and "
            "cancellation reason consistency."
        ),
        records_checked=after_dedup_count,
        records_passed=valid_count,
        records_failed=rejected_count
    )

    audit.complete()
    print("Appointment pipeline audit completed successfully.")


# ============================================================
# EXECUTION ENTRY POINT
# ============================================================

if __name__ == "__main__":

    try:
        main()

    except Exception as error:
        print("\\nAPPOINTMENT PIPELINE FAILED")
        print(f"Failure stage: {current_stage}")
        print(f"Error: {error}")

        if audit_started:
            try:
                audit.fail(str(error))
                audit.log_error(
                    error_message=str(error),
                    error_stage=current_stage,
                    error_type=type(error).__name__,
                    source_file=str(SOURCE_FILE),
                    retry_count=0
                )
            except Exception as audit_error:
                print(f"Could not write failure audit: {audit_error}")

        traceback.print_exc()
        raise

    finally:
        try:
            spark.stop()
            print("Spark session stopped.")
        except Exception:
            pass
