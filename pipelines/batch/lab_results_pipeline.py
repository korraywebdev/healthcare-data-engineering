"""
Healthcare Data Engineering Project
Pipeline 3: Laboratory Results Batch Processing

Features:
    - PySpark transformations
    - Duplicate removal
    - Patient and encounter reference validation
    - Numeric and date validation
    - Valid and rejected record separation
    - Reusable BigQuery audit logging
"""

import csv
import os
import sys
import traceback

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# ============================================================
# 1. PROJECT PATHS AND AUDIT IMPORT
# ============================================================

BASE_DIR = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..", "..")
)

if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from utils.audit_logger import AuditLogger


SOURCE_FILE = os.path.join(
    BASE_DIR, "data", "source", "laboratory",
    "lab_results_messy.csv"
)

PATIENT_REFERENCE_FILE = os.path.join(
    BASE_DIR, "data", "processed",
    "patient_master.csv"
)

ENCOUNTER_REFERENCE_FILE = os.path.join(
    BASE_DIR, "data", "processed",
    "patient_encounters.csv"
)

PROCESSED_DIR = os.path.join(
    BASE_DIR, "data", "processed"
)

REJECTED_DIR = os.path.join(
    BASE_DIR, "data", "rejected"
)

VALID_OUTPUT_FILE = os.path.join(
    PROCESSED_DIR, "lab_results.csv"
)

REJECTED_OUTPUT_FILE = os.path.join(
    REJECTED_DIR, "lab_results_rejected.csv"
)


# ============================================================
# 2. AUDIT CONFIGURATION
# ============================================================

audit = AuditLogger(
    pipeline_name="lab_results_pipeline",
    pipeline_type="BATCH",
    source_name="lab_results_messy.csv",
    target_table="silver.lab_results"
)

audit_started = False
current_stage = "INITIALIZATION"
spark = None


# ============================================================
# 3. EXPECTED DATA VALUES
# ============================================================

VALID_HOSPITAL_IDS = [
    "H001",
    "H002",
    "H003",
    "H004"
]

VALID_RESULT_STATUSES = [
    "Normal",
    "Abnormal",
    "Critical",
    "Pending",
    "Completed"
]


# ============================================================
# 4. CSV REFERENCE DATA READER
# ============================================================

def read_reference_ids(file_path, column_name):

    if not os.path.exists(file_path):
        raise FileNotFoundError(
            f"Reference file not found: {file_path}"
        )

    reference_ids = set()

    with open(
        file_path,
        mode="r",
        encoding="utf-8",
        newline=""
    ) as file:

        reader = csv.DictReader(file)

        if column_name not in reader.fieldnames:
            raise ValueError(
                f"Column {column_name} not found in {file_path}"
            )

        for row in reader:

            value = row.get(column_name)

            if value:
                value = value.strip()

                if value:
                    reference_ids.add(value)

    return reference_ids


# ============================================================
# 5. CSV OUTPUT WRITER
# ============================================================

def write_csv_file(dataframe, output_path):

    rows = dataframe.collect()

    column_names = dataframe.columns

    with open(
        output_path,
        mode="w",
        encoding="utf-8",
        newline=""
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=column_names
        )

        writer.writeheader()

        for row in rows:
            writer.writerow(row.asDict())

    return len(rows)


# ============================================================
# 6. MAIN PIPELINE
# ============================================================

def main():

    global audit_started
    global current_stage
    global spark

    # --------------------------------------------------------
    # START AUDIT EXECUTION
    # --------------------------------------------------------

    current_stage = "AUDIT_START"

    print("\nStarting laboratory pipeline audit...")

    audit.start()

    audit_started = True

    print("Audit execution started successfully.")

    # --------------------------------------------------------
    # STEP 1: CHECK INPUT FILES
    # --------------------------------------------------------

    current_stage = "INPUT_VALIDATION"

    print("\n" + "=" * 65)
    print("HEALTHCARE LABORATORY RESULTS PIPELINE")
    print("=" * 65)

    required_files = [
        SOURCE_FILE,
        PATIENT_REFERENCE_FILE,
        ENCOUNTER_REFERENCE_FILE
    ]

    for file_path in required_files:

        if not os.path.exists(file_path):
            raise FileNotFoundError(
                f"Required file does not exist: {file_path}"
            )

    os.makedirs(PROCESSED_DIR, exist_ok=True)
    os.makedirs(REJECTED_DIR, exist_ok=True)

    print("\nSTEP 1: Input files verified successfully.")

    # --------------------------------------------------------
    # STEP 2: LOAD REFERENCE DATA
    # --------------------------------------------------------

    current_stage = "REFERENCE_DATA_LOADING"

    valid_patient_ids = read_reference_ids(
        PATIENT_REFERENCE_FILE,
        "patient_id"
    )

    valid_encounter_ids = read_reference_ids(
        ENCOUNTER_REFERENCE_FILE,
        "encounter_id"
    )

    print("\nSTEP 2: Reference data loaded.")

    print(f"Valid patient IDs: {len(valid_patient_ids)}")
    print(f"Valid encounter IDs: {len(valid_encounter_ids)}")

    # --------------------------------------------------------
    # STEP 3: CREATE SPARK SESSION
    # --------------------------------------------------------

    current_stage = "SPARK_SESSION_INITIALIZATION"

    spark = (
        SparkSession.builder
        .appName("Healthcare_Laboratory_Results_Pipeline")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:

        # ----------------------------------------------------
        # STEP 4: READ RAW LABORATORY DATA
        # ----------------------------------------------------

        current_stage = "READ_SOURCE_DATA"

        print("\nSTEP 3: Reading laboratory source data...")

        raw_df = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .option("mode", "PERMISSIVE")
            .csv(SOURCE_FILE)
        )

        incoming_count = raw_df.count()

        print(
            f"Incoming laboratory records: {incoming_count}"
        )

        required_columns = [
            "lab_result_id",
            "patient_id",
            "encounter_id",
            "hospital_id",
            "test_name",
            "test_category",
            "result_value",
            "unit",
            "reference_min",
            "reference_max",
            "result_status",
            "collection_date",
            "result_date"
        ]

        missing_columns = [
            column
            for column in required_columns
            if column not in raw_df.columns
        ]

        if missing_columns:
            raise ValueError(
                f"Missing required columns: {missing_columns}"
            )

        # ----------------------------------------------------
        # STEP 5: CLEAN EMPTY STRINGS
        # ----------------------------------------------------

        current_stage = "DATA_CLEANING"

        print("\nSTEP 4: Cleaning empty values...")

        for column in required_columns:

            raw_df = raw_df.withColumn(
                column,
                F.trim(F.col(column))
            )

        # ----------------------------------------------------
        # STEP 6: SEPARATE MISSING IDs
        # ----------------------------------------------------

        current_stage = "MISSING_ID_VALIDATION"

        print("\nSTEP 5: Checking laboratory result IDs...")

        missing_id_df = raw_df.filter(
            F.col("lab_result_id").isNull()
            |
            (F.col("lab_result_id") == "")
        )

        records_with_id_df = raw_df.filter(
            F.col("lab_result_id").isNotNull()
            &
            (F.col("lab_result_id") != "")
        )

        missing_id_count = missing_id_df.count()

        # ----------------------------------------------------
        # STEP 7: REMOVE DUPLICATE IDs
        # ----------------------------------------------------

        current_stage = "DEDUPLICATION"

        unique_id_df = records_with_id_df.dropDuplicates(
            ["lab_result_id"]
        )

        unique_id_count = unique_id_df.count()

        duplicate_count = (
            records_with_id_df.count() - unique_id_count
        )

        deduplicated_df = unique_id_df.unionByName(
            missing_id_df
        )

        print(
            f"Duplicate records removed: {duplicate_count}"
        )

        print(
            f"Records with missing IDs: {missing_id_count}"
        )

        deduplicated_count = deduplicated_df.count()

        print(
            f"Records after deduplication: {deduplicated_count}"
        )

        # ----------------------------------------------------
        # STEP 8: VALIDATE PATIENT REFERENCES
        # ----------------------------------------------------

        current_stage = "PATIENT_REFERENCE_VALIDATION"

        print("\nSTEP 6: Validating patient references...")

        patient_reference_df = spark.createDataFrame(
            [(value,) for value in valid_patient_ids],
            ["valid_patient_id"]
        )

        patient_reference_df = F.broadcast(
            patient_reference_df
        )

        joined_df = deduplicated_df.join(
            patient_reference_df,
            deduplicated_df.patient_id
            == patient_reference_df.valid_patient_id,
            "left"
        )

        # ----------------------------------------------------
        # STEP 9: VALIDATE ENCOUNTER REFERENCES
        # ----------------------------------------------------

        current_stage = "ENCOUNTER_REFERENCE_VALIDATION"

        encounter_reference_df = spark.createDataFrame(
            [(value,) for value in valid_encounter_ids],
            ["valid_encounter_id"]
        )

        encounter_reference_df = F.broadcast(
            encounter_reference_df
        )

        joined_df = joined_df.join(
            encounter_reference_df,
            joined_df.encounter_id
            == encounter_reference_df.valid_encounter_id,
            "left"
        )

        print(
            "Patient and encounter reference checks completed."
        )

        # ----------------------------------------------------
        # STEP 10: CONVERT NUMERIC AND DATE FIELDS
        # ----------------------------------------------------

        current_stage = "NUMERIC_DATE_VALIDATION"

        print("\nSTEP 7: Validating numeric fields...")

        joined_df = (
            joined_df
            .withColumn(
                "result_value_numeric",
                F.expr(
                    "try_cast(result_value AS DOUBLE)"
                )
            )
            .withColumn(
                "reference_min_numeric",
                F.expr(
                    "try_cast(reference_min AS DOUBLE)"
                )
            )
            .withColumn(
                "reference_max_numeric",
                F.expr(
                    "try_cast(reference_max AS DOUBLE)"
                )
            )
            .withColumn(
                "collection_date_parsed",
                F.expr(
                    "try_cast(collection_date AS DATE)"
                )
            )
            .withColumn(
                "result_date_parsed",
                F.expr(
                    "try_cast(result_date AS DATE)"
                )
            )
        )

        # ----------------------------------------------------
        # STEP 11: BUILD DATA QUALITY RULES
        # ----------------------------------------------------

        current_stage = "DATA_QUALITY_VALIDATION"

        print("\nSTEP 8: Applying data quality rules...")

        rules = [

            (
                F.col("lab_result_id").isNull()
                |
                (F.col("lab_result_id") == ""),
                "Missing laboratory result ID"
            ),

            (
                F.col("patient_id").isNull()
                |
                (F.col("patient_id") == "")
                |
                F.col("valid_patient_id").isNull(),
                "Invalid or missing patient ID"
            ),

            (
                F.col("encounter_id").isNull()
                |
                (F.col("encounter_id") == "")
                |
                F.col("valid_encounter_id").isNull(),
                "Invalid or missing encounter ID"
            ),

            (
                F.col("hospital_id").isNull()
                |
                (~F.col("hospital_id").isin(
                    VALID_HOSPITAL_IDS
                )),
                "Invalid or missing hospital ID"
            ),

            (
                F.col("test_name").isNull()
                |
                (F.col("test_name") == ""),
                "Missing test name"
            ),

            (
                F.col("test_category").isNull()
                |
                (F.col("test_category") == ""),
                "Missing test category"
            ),

            (
                F.col("result_value").isNull()
                |
                (F.col("result_value") == "")
                |
                F.col("result_value_numeric").isNull(),
                "Invalid or missing result value"
            ),

            (
                F.col("unit").isNull()
                |
                (F.col("unit") == ""),
                "Missing laboratory result unit"
            ),

            (
                (
                    (F.col("reference_min") != "")
                    &
                    F.col("reference_min_numeric").isNull()
                )
                |
                (
                    (F.col("reference_max") != "")
                    &
                    F.col("reference_max_numeric").isNull()
                ),
                "Invalid reference range value"
            ),

            (
                (
                    F.col("reference_min_numeric").isNotNull()
                    &
                    F.col("reference_max_numeric").isNotNull()
                )
                &
                (
                    F.col("reference_min_numeric")
                    >
                    F.col("reference_max_numeric")
                ),
                "Reference minimum exceeds maximum"
            ),

            (
                F.col("result_status").isNull()
                |
                (~F.col("result_status").isin(
                    VALID_RESULT_STATUSES
                )),
                "Invalid or missing result status"
            ),

            (
                F.col("collection_date_parsed").isNull(),
                "Invalid or missing collection date"
            ),

            (
                F.col("result_date_parsed").isNull(),
                "Invalid or missing result date"
            ),

            (
                F.col("collection_date_parsed").isNotNull()
                &
                F.col("result_date_parsed").isNotNull()
                &
                (
                    F.col("result_date_parsed")
                    <
                    F.col("collection_date_parsed")
                ),
                "Result date before collection date"
            )
        ]

        # ----------------------------------------------------
        # STEP 12: GENERATE REJECTION REASONS
        # ----------------------------------------------------

        reason_expressions = [
            F.when(condition, reason)
            for condition, reason in rules
        ]

        validated_df = joined_df.withColumn(
            "rejection_reason",
            F.concat_ws(
                "; ",
                *reason_expressions
            )
        )

        # ----------------------------------------------------
        # STEP 13: SPLIT VALID AND REJECTED RECORDS
        # ----------------------------------------------------

        current_stage = "VALID_REJECTED_SEPARATION"

        print("\nSTEP 9: Splitting valid and rejected records...")

        valid_df = validated_df.filter(
            F.col("rejection_reason") == ""
        )

        rejected_df = validated_df.filter(
            F.col("rejection_reason") != ""
        )

        valid_count = valid_df.count()
        rejected_count = rejected_df.count()

        # ----------------------------------------------------
        # STEP 14: SELECT SILVER OUTPUT COLUMNS
        # ----------------------------------------------------

        silver_df = valid_df.select(

            "lab_result_id",
            "patient_id",
            "encounter_id",
            "hospital_id",
            "test_name",
            "test_category",

            F.col("result_value_numeric")
            .cast("string")
            .alias("result_value"),

            "unit",

            F.col("reference_min_numeric")
            .cast("string")
            .alias("reference_min"),

            F.col("reference_max_numeric")
            .cast("string")
            .alias("reference_max"),

            "result_status",

            F.date_format(
                "collection_date_parsed",
                "yyyy-MM-dd"
            ).alias("collection_date"),

            F.date_format(
                "result_date_parsed",
                "yyyy-MM-dd"
            ).alias("result_date")
        )

        # ----------------------------------------------------
        # STEP 15: SELECT REJECTED OUTPUT COLUMNS
        # ----------------------------------------------------

        rejected_output_df = rejected_df.select(

            "lab_result_id",
            "patient_id",
            "encounter_id",
            "hospital_id",
            "test_name",
            "test_category",
            "result_value",
            "unit",
            "reference_min",
            "reference_max",
            "result_status",
            "collection_date",
            "result_date",
            "rejection_reason"
        )

        # ----------------------------------------------------
        # STEP 16: WRITE OUTPUT FILES
        # ----------------------------------------------------

        current_stage = "OUTPUT_WRITING"

        print("\nSTEP 10: Writing output files...")

        written_valid_count = write_csv_file(
            silver_df,
            VALID_OUTPUT_FILE
        )

        written_rejected_count = write_csv_file(
            rejected_output_df,
            REJECTED_OUTPUT_FILE
        )

        # ----------------------------------------------------
        # STEP 17: FINAL SUMMARY
        # ----------------------------------------------------

        current_stage = "RECONCILIATION"

        print("\n" + "=" * 65)
        print("LABORATORY RESULTS PIPELINE COMPLETED")
        print("=" * 65)

        print(f"Incoming records          : {incoming_count}")
        print(f"Duplicate records removed : {duplicate_count}")
        print(f"Missing ID records        : {missing_id_count}")
        print(f"Records after dedup       : {deduplicated_count}")
        print(f"Valid Silver records      : {valid_count}")
        print(f"Rejected records          : {rejected_count}")
        print(f"Written Silver records    : {written_valid_count}")
        print(f"Written rejected records  : {written_rejected_count}")

        print("\nSilver output:")
        print(VALID_OUTPUT_FILE)

        print("\nRejected output:")
        print(REJECTED_OUTPUT_FILE)

        if valid_count + rejected_count != deduplicated_count:
            raise RuntimeError(
                "Data quality reconciliation failed."
            )

        if written_valid_count != valid_count:
            raise RuntimeError(
                "Silver output record count mismatch."
            )

        if written_rejected_count != rejected_count:
            raise RuntimeError(
                "Rejected output record count mismatch."
            )

        print("\nSUCCESS: Data reconciliation passed.")

        # ----------------------------------------------------
        # STEP 18: BIGQUERY AUDIT LOGGING
        # ----------------------------------------------------

        current_stage = "AUDIT_METRICS"

        print("\n" + "=" * 65)
        print("WRITING PIPELINE AUDIT RECORDS")
        print("=" * 65)

        audit.set_metrics(
            records_read=incoming_count,
            records_written=written_valid_count,
            records_rejected=written_rejected_count,
            duplicates_removed=duplicate_count
        )

        audit.log_data_quality(
            rule_name="lab_results_validation",
            rule_description=(
                "Validates laboratory result IDs, patient and "
                "encounter references, hospital IDs, required "
                "fields, numeric values, reference ranges, "
                "result statuses and dates."
            ),
            records_checked=deduplicated_count,
            records_passed=valid_count,
            records_failed=rejected_count
        )

        current_stage = "AUDIT_COMPLETION"

        audit.complete()

        print("\nAudit status: SUCCESS")
        print("Laboratory pipeline audit completed.")

        print("\n" + "=" * 65)
        print("LABORATORY PIPELINE FINISHED SUCCESSFULLY")
        print("=" * 65)

    finally:

        if spark is not None:
            spark.stop()


# ============================================================
# 7. PIPELINE ENTRY POINT AND ERROR AUDIT
# ============================================================

if __name__ == "__main__":

    try:

        main()

    except Exception as error:

        print("\nPIPELINE FAILED")
        print(f"Stage: {current_stage}")
        print(f"Error: {error}")

        if audit_started:

            try:

                audit.fail(str(error))

                audit.log_error(
                    error_message=str(error),
                    error_stage=current_stage,
                    error_type=type(error).__name__,
                    source_file=SOURCE_FILE,
                    retry_count=0
                )

                print("Failure details written to BigQuery audit.")

            except Exception as audit_error:

                print(
                    "Could not write failure audit: "
                    f"{audit_error}"
                )

        traceback.print_exc()

        sys.exit(1)