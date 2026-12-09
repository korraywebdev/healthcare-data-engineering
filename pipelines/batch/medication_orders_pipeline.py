import csv
import sys
import traceback
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# ============================================================
# 1. PROJECT CONFIGURATION
# ============================================================

BASE_DIR = Path(__file__).resolve().parents[2]

if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

from utils.audit_logger import AuditLogger


INPUT_FILE = (
    BASE_DIR / "data" / "source" / "medications"
    / "medication_orders_messy.csv"
)

PATIENT_FILE = (
    BASE_DIR / "data" / "processed"
    / "patient_master.csv"
)

ENCOUNTER_FILE = (
    BASE_DIR / "data" / "processed"
    / "patient_encounters.csv"
)

OUTPUT_FILE = (
    BASE_DIR / "data" / "processed"
    / "medication_orders.csv"
)

REJECTED_FILE = (
    BASE_DIR / "data" / "rejected"
    / "medication_orders_rejected.csv"
)


# ============================================================
# 2. AUDIT CONFIGURATION
# ============================================================

audit = AuditLogger(
    pipeline_name="medication_orders_pipeline",
    pipeline_type="BATCH",
    source_name="medication_orders_messy.csv",
    target_table="silver.medication_orders"
)

audit_started = False
current_stage = "INITIALIZATION"
spark = None


# ============================================================
# 3. VALID REFERENCE VALUES
# ============================================================

VALID_HOSPITALS = [
    "H001", "H002", "H003", "H004"
]

VALID_MEDICATIONS = [
    "Paracetamol",
    "Amoxicillin",
    "Metformin",
    "Atorvastatin",
    "Omeprazole",
    "Cetirizine",
    "Ibuprofen",
    "Azithromycin",
    "Amlodipine",
    "Pantoprazole",
    "Vitamin D3",
    "Losartan",
    "Salbutamol",
    "Cefixime",
    "Levothyroxine"
]

VALID_CATEGORIES = [
    "Analgesic",
    "Antibiotic",
    "Antidiabetic",
    "Cardiovascular",
    "Gastrointestinal",
    "Antihistamine",
    "Supplement",
    "Respiratory",
    "Hormonal"
]

VALID_DOSAGES = [
    "5 mg",
    "10 mg",
    "250 mg",
    "500 mg",
    "650 mg",
    "1000 mg",
    "20 mg",
    "40 mg"
]

VALID_FREQUENCIES = [
    "Once Daily",
    "Twice Daily",
    "Three Times Daily",
    "As Needed"
]

VALID_ROUTES = [
    "Oral",
    "Intravenous",
    "Topical",
    "Inhalation"
]

VALID_STATUSES = [
    "Active",
    "Completed",
    "Discontinued"
]


# ============================================================
# 4. CSV WRITER
# ============================================================

def write_csv(df, output_path):

    records = df.collect()

    output_path = Path(output_path)

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    with open(
        output_path,
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=df.columns
        )

        writer.writeheader()

        for row in records:

            record = row.asDict()

            cleaned_record = {}

            for key, value in record.items():

                if value is None:
                    cleaned_record[key] = ""
                else:
                    cleaned_record[key] = str(value)

            writer.writerow(cleaned_record)

    return len(records)


# ============================================================
# 5. MAIN PIPELINE
# ============================================================

def main():

    global audit_started
    global current_stage
    global spark

    incoming_count = 0
    after_dedup_count = 0
    duplicates_removed = 0
    valid_count = 0
    rejected_count = 0

    try:

        # ----------------------------------------------------
        # START AUDIT
        # ----------------------------------------------------

        current_stage = "AUDIT_START"

        print("\nStarting medication pipeline audit...")

        audit.start()

        audit_started = True

        print("Audit execution started successfully.")

        # ----------------------------------------------------
        # STEP 1: VERIFY INPUT FILES
        # ----------------------------------------------------

        current_stage = "INPUT_VALIDATION"

        print("\n==========================================")
        print("HEALTHCARE MEDICATION PIPELINE STARTED")
        print("==========================================")

        required_files = [
            INPUT_FILE,
            PATIENT_FILE,
            ENCOUNTER_FILE
        ]

        for file_path in required_files:

            if not file_path.exists():

                raise FileNotFoundError(
                    f"Required file not found: {file_path}"
                )

        print("\nSTEP 1: Input files verified.")

        # ----------------------------------------------------
        # STEP 2: START SPARK
        # ----------------------------------------------------

        current_stage = "SPARK_INITIALIZATION"

        spark = (
            SparkSession.builder
            .appName("HealthcareMedicationOrdersPipeline")
            .master("local[*]")
            .getOrCreate()
        )

        spark.sparkContext.setLogLevel("ERROR")

        # ----------------------------------------------------
        # STEP 3: READ SOURCE DATA
        # ----------------------------------------------------

        current_stage = "READ_SOURCE_DATA"

        print("\nSTEP 2: Reading medication source data...")

        medication_df = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .option("mode", "PERMISSIVE")
            .csv(str(INPUT_FILE))
        )

        incoming_count = medication_df.count()

        print(
            "Incoming medication records:",
            incoming_count
        )

        # ----------------------------------------------------
        # STEP 4: REMOVE DUPLICATES
        # ----------------------------------------------------

        current_stage = "DEDUPLICATION"

        print("\nSTEP 3: Removing duplicate records...")

        identified_records = medication_df.filter(
            F.col("medication_order_id").isNotNull()
            &
            (
                F.trim(F.col("medication_order_id")) != ""
            )
        )

        missing_id_records = medication_df.filter(
            F.col("medication_order_id").isNull()
            |
            (
                F.trim(F.col("medication_order_id")) == ""
            )
        )

        identified_deduplicated = (
            identified_records
            .dropDuplicates(["medication_order_id"])
        )

        medication_df = identified_deduplicated.unionByName(
            missing_id_records
        )

        after_dedup_count = medication_df.count()

        duplicates_removed = (
            incoming_count - after_dedup_count
        )

        print(
            "Duplicates removed:",
            duplicates_removed
        )

        print(
            "Records after deduplication:",
            after_dedup_count
        )

        # ----------------------------------------------------
        # STEP 5: READ PATIENT MASTER
        # ----------------------------------------------------

        current_stage = "PATIENT_REFERENCE_VALIDATION"

        print("\nSTEP 4: Loading patient reference data...")

        patient_df = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .csv(str(PATIENT_FILE))
        )

        patient_reference = (
            patient_df
            .select(
                F.col("patient_id"),
                F.col("patient_id").alias("patient_exists")
            )
            .dropDuplicates(["patient_id"])
        )

        # ----------------------------------------------------
        # STEP 6: READ ENCOUNTER REFERENCE
        # ----------------------------------------------------

        current_stage = "ENCOUNTER_REFERENCE_VALIDATION"

        print("\nSTEP 5: Loading encounter reference data...")

        encounter_df = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .csv(str(ENCOUNTER_FILE))
        )

        encounter_reference = (
            encounter_df
            .select(
                F.col("encounter_id"),
                F.col("patient_id").alias(
                    "encounter_patient_id"
                ),
                F.col("hospital_id").alias(
                    "encounter_hospital_id"
                ),
                F.col("encounter_id").alias(
                    "encounter_exists"
                )
            )
            .dropDuplicates(["encounter_id"])
        )

        # ----------------------------------------------------
        # STEP 7: JOIN PATIENT REFERENCE
        # ----------------------------------------------------

        medication_df = medication_df.join(
            patient_reference,
            on="patient_id",
            how="left"
        )

        # ----------------------------------------------------
        # STEP 8: JOIN ENCOUNTER REFERENCE
        # ----------------------------------------------------

        medication_df = medication_df.join(
            encounter_reference,
            on="encounter_id",
            how="left"
        )

        print(
            "Patient and encounter reference joins completed."
        )

        # ----------------------------------------------------
        # STEP 9: SAFE DATE CONVERSION
        # ----------------------------------------------------

        current_stage = "DATE_VALIDATION"

        print("\nSTEP 6: Converting date fields...")

        medication_df = (
            medication_df

            .withColumn(
                "prescription_date",
                F.to_date(
                    F.try_to_timestamp(
                        F.col("prescription_date")
                    )
                )
            )

            .withColumn(
                "start_date",
                F.to_date(
                    F.try_to_timestamp(
                        F.col("start_date")
                    )
                )
            )

            .withColumn(
                "end_date",
                F.to_date(
                    F.try_to_timestamp(
                        F.col("end_date")
                    )
                )
            )
        )

        # ----------------------------------------------------
        # STEP 10: DATA QUALITY VALIDATION
        # ----------------------------------------------------

        current_stage = "DATA_QUALITY_VALIDATION"

        print("\nSTEP 7: Applying data quality rules...")

        conditions = [

            (
                F.col("medication_order_id").isNull()
                |
                (
                    F.trim(F.col("medication_order_id")) == ""
                ),
                "Missing medication order ID"
            ),

            (
                F.col("patient_id").isNull()
                |
                (
                    F.trim(F.col("patient_id")) == ""
                ),
                "Missing patient ID"
            ),

            (
                F.col("patient_exists").isNull(),
                "Invalid patient ID"
            ),

            (
                F.col("encounter_exists").isNull(),
                "Invalid encounter ID"
            ),

            (
                F.col("encounter_exists").isNotNull()
                &
                (
                    F.col("patient_id")
                    != F.col("encounter_patient_id")
                ),
                "Patient does not match encounter"
            ),

            (
                F.col("hospital_id").isNull()
                |
                (
                    F.trim(F.col("hospital_id")) == ""
                ),
                "Missing hospital ID"
            ),

            (
                ~F.col("hospital_id").isin(
                    VALID_HOSPITALS
                ),
                "Invalid hospital ID"
            ),

            (
                F.col("encounter_exists").isNotNull()
                &
                (
                    F.col("hospital_id")
                    != F.col("encounter_hospital_id")
                ),
                "Hospital does not match encounter"
            ),

            (
                F.col("medication_name").isNull()
                |
                (
                    F.trim(F.col("medication_name")) == ""
                ),
                "Missing medication name"
            ),

            (
                ~F.col("medication_name").isin(
                    VALID_MEDICATIONS
                ),
                "Invalid medication name"
            ),

            (
                F.col("medication_category").isNull()
                |
                (
                    F.trim(F.col("medication_category")) == ""
                ),
                "Missing medication category"
            ),

            (
                ~F.col("medication_category").isin(
                    VALID_CATEGORIES
                ),
                "Invalid medication category"
            ),

            (
                F.col("dosage").isNull()
                |
                (
                    F.trim(F.col("dosage")) == ""
                ),
                "Missing dosage"
            ),

            (
                ~F.col("dosage").isin(
                    VALID_DOSAGES
                ),
                "Invalid dosage"
            ),

            (
                F.col("frequency").isNull()
                |
                (
                    F.trim(F.col("frequency")) == ""
                ),
                "Missing frequency"
            ),

            (
                ~F.col("frequency").isin(
                    VALID_FREQUENCIES
                ),
                "Invalid frequency"
            ),

            (
                F.col("route").isNull()
                |
                (
                    F.trim(F.col("route")) == ""
                ),
                "Missing route"
            ),

            (
                ~F.col("route").isin(
                    VALID_ROUTES
                ),
                "Invalid route"
            ),

            (
                F.col("order_status").isNull()
                |
                (
                    F.trim(F.col("order_status")) == ""
                ),
                "Missing order status"
            ),

            (
                ~F.col("order_status").isin(
                    VALID_STATUSES
                ),
                "Invalid order status"
            ),

            (
                F.col("prescription_date").isNull(),
                "Invalid or missing prescription date"
            ),

            (
                F.col("start_date").isNull(),
                "Invalid or missing start date"
            ),

            (
                F.col("end_date").isNull(),
                "Invalid or missing end date"
            ),

            (
                F.col("start_date").isNotNull()
                &
                F.col("end_date").isNotNull()
                &
                (
                    F.col("end_date") < F.col("start_date")
                ),
                "End date is before start date"
            )
        ]

        # ----------------------------------------------------
        # STEP 11: GENERATE REJECTION REASONS
        # ----------------------------------------------------

        rejection_expressions = []

        for condition, reason in conditions:

            rejection_expressions.append(
                F.when(condition, F.lit(reason))
            )

        medication_df = medication_df.withColumn(
            "rejection_reason",
            F.concat_ws(
                " | ",
                *rejection_expressions
            )
        )

        # ----------------------------------------------------
        # STEP 12: SPLIT VALID AND REJECTED
        # ----------------------------------------------------

        current_stage = "VALID_REJECTED_SEPARATION"

        print("\nSTEP 8: Separating valid and rejected records...")

        valid_df = medication_df.filter(
            F.col("rejection_reason") == ""
        )

        rejected_df = medication_df.filter(
            F.col("rejection_reason") != ""
        )

        # ----------------------------------------------------
        # STEP 13: SELECT SILVER COLUMNS
        # ----------------------------------------------------

        silver_columns = [
            "medication_order_id",
            "patient_id",
            "encounter_id",
            "hospital_id",
            "medication_name",
            "medication_category",
            "dosage",
            "frequency",
            "route",
            "prescription_date",
            "start_date",
            "end_date",
            "order_status"
        ]

        silver_df = valid_df.select(
            *silver_columns
        )

        # ----------------------------------------------------
        # STEP 14: WRITE VALID RECORDS
        # ----------------------------------------------------

        current_stage = "OUTPUT_WRITING"

        print("\nSTEP 9: Writing Silver records...")

        valid_count = write_csv(
            silver_df,
            OUTPUT_FILE
        )

        print("\nValid medication records:", valid_count)
        print("Silver output:", OUTPUT_FILE)

        # ----------------------------------------------------
        # STEP 15: WRITE REJECTED RECORDS
        # ----------------------------------------------------

        rejected_count = write_csv(
            rejected_df,
            REJECTED_FILE
        )

        print(
            "Rejected medication records:",
            rejected_count
        )

        print("Rejected output:", REJECTED_FILE)

        # ----------------------------------------------------
        # STEP 16: REJECTION REASON SUMMARY
        # ----------------------------------------------------

        print("\n==========================================")
        print("REJECTION REASON SUMMARY")
        print("==========================================")

        rejected_df.groupBy(
            "rejection_reason"
        ).count().orderBy(
            F.desc("count")
        ).show(
            truncate=False
        )

        # ----------------------------------------------------
        # STEP 17: RECONCILIATION
        # ----------------------------------------------------

        current_stage = "RECONCILIATION"

        print("\n==========================================")
        print("PIPELINE RECONCILIATION")
        print("==========================================")

        print("Incoming records:", incoming_count)

        print("Duplicates removed:", duplicates_removed)

        print("Records after deduplication:", after_dedup_count)

        print("Valid records:", valid_count)

        print("Rejected records:", rejected_count)

        print(
            "Reconciliation total:",
            valid_count + rejected_count
        )

        if valid_count + rejected_count != after_dedup_count:

            raise RuntimeError(
                "Medication pipeline reconciliation failed."
            )

        print("\nRECONCILIATION PASSED")

        # ----------------------------------------------------
        # STEP 18: BIGQUERY AUDIT LOGGING
        # ----------------------------------------------------

        current_stage = "AUDIT_METRICS"

        print("\n==========================================")
        print("WRITING MEDICATION PIPELINE AUDIT")
        print("==========================================")

        audit.set_metrics(
            records_read=incoming_count,
            records_written=valid_count,
            records_rejected=rejected_count,
            duplicates_removed=duplicates_removed
        )

        audit.log_data_quality(
            rule_name="medication_orders_validation",
            rule_description=(
                "Validates medication order IDs, patient and "
                "encounter references, patient-encounter "
                "matching, hospital matching, medication "
                "attributes, dosage, frequency, route, "
                "order status and medication dates."
            ),
            records_checked=after_dedup_count,
            records_passed=valid_count,
            records_failed=rejected_count
        )

        current_stage = "AUDIT_COMPLETION"

        audit.complete()

        print("\nAudit status: SUCCESS")

        print(
            "Medication pipeline audit completed successfully."
        )

        print("\n==========================================")
        print("HEALTHCARE MEDICATION PIPELINE COMPLETED")
        print("==========================================")

    except Exception as error:

        print("\nMEDICATION PIPELINE FAILED")
        print("Failed stage:", current_stage)
        print("Error:", error)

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

                print("Failure details written to audit tables.")

            except Exception as audit_error:

                print(
                    "Audit error:",
                    audit_error
                )

        raise

    finally:

        if spark is not None:
            spark.stop()


# ============================================================
# 6. PIPELINE ENTRY POINT
# ============================================================

if __name__ == "__main__":

    try:

        main()

    except Exception:

        traceback.print_exc()

        sys.exit(1)