import argparse
import json
import uuid

from datetime import datetime, timezone, date

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions


# ==========================================================
# 1. PROJECT CONFIGURATION
# ==========================================================

PROJECT_ID = "gcp-project-2-511512"
REGION = "us-central1"

PUBSUB_SUBSCRIPTION = (
    "projects/gcp-project-2-511512/"
    "subscriptions/healthcare-patient-registration-sub"
)

VALID_TABLE = (
    "gcp-project-2-511512.silver.patient_registration_events"
)

REJECTED_TABLE = (
    "gcp-project-2-511512.silver.patient_registration_events_rejected"
)

AUDIT_TABLE = (
    "gcp-project-2-511512.healthcare_audit.nrt_event_audit"
)

PIPELINE_NAME = "nrt_patient_registration_pipeline"


# ==========================================================
# 2. BIGQUERY SCHEMAS
# ==========================================================

VALID_SCHEMA = {
    "fields": [
        {"name": "patient_id", "type": "STRING"},
        {"name": "first_name", "type": "STRING"},
        {"name": "last_name", "type": "STRING"},
        {"name": "gender", "type": "STRING"},
        {"name": "date_of_birth", "type": "DATE"},
        {"name": "city", "type": "STRING"},
        {"name": "registration_date", "type": "DATE"},
        {"name": "hospital_id", "type": "STRING"},
        {"name": "event_id", "type": "STRING"},
        {"name": "event_timestamp", "type": "TIMESTAMP"},
        {"name": "processing_timestamp", "type": "TIMESTAMP"},
    ]
}

REJECTED_SCHEMA = {
    "fields": [
        {"name": "patient_id", "type": "STRING"},
        {"name": "first_name", "type": "STRING"},
        {"name": "last_name", "type": "STRING"},
        {"name": "gender", "type": "STRING"},
        {"name": "date_of_birth", "type": "STRING"},
        {"name": "city", "type": "STRING"},
        {"name": "registration_date", "type": "STRING"},
        {"name": "hospital_id", "type": "STRING"},
        {"name": "event_id", "type": "STRING"},
        {"name": "event_timestamp", "type": "TIMESTAMP"},
        {"name": "processing_timestamp", "type": "TIMESTAMP"},
        {"name": "rejection_reason", "type": "STRING"},
    ]
}

AUDIT_SCHEMA = {
    "fields": [
        {"name": "event_id", "type": "STRING"},
        {"name": "pipeline_name", "type": "STRING"},
        {"name": "source_topic", "type": "STRING"},
        {"name": "target_table", "type": "STRING"},
        {"name": "event_timestamp", "type": "TIMESTAMP"},
        {"name": "processing_timestamp", "type": "TIMESTAMP"},
        {"name": "processing_status", "type": "STRING"},
        {"name": "error_message", "type": "STRING"},
        {"name": "processing_latency_ms", "type": "INT64"},
        {"name": "event_date", "type": "DATE"},
    ]
}


# ==========================================================
# 3. PATIENT EVENT VALIDATION
# ==========================================================

class ValidatePatientEvent(beam.DoFn):

    VALID = "valid"
    REJECTED = "rejected"

    def process(self, message):

        processing_time = datetime.now(timezone.utc)

        try:

            # Decode Pub/Sub message
            if isinstance(message, bytes):
                message = message.decode("utf-8")

            record = json.loads(message)

            # Generate event metadata if missing
            event_id = record.get("event_id") or str(uuid.uuid4())

            event_timestamp = record.get("event_timestamp")

            if event_timestamp:
                parsed_event_time = datetime.fromisoformat(
                    event_timestamp.replace("Z", "+00:00")
                )

                if parsed_event_time.tzinfo is None:
                    parsed_event_time = parsed_event_time.replace(
                        tzinfo=timezone.utc
                    )

                event_timestamp = parsed_event_time.astimezone(
                    timezone.utc
                ).isoformat()

            else:
                event_timestamp = processing_time.isoformat()

            # Required fields
            required_fields = [
                "patient_id",
                "first_name",
                "last_name",
                "gender",
                "date_of_birth",
                "city",
                "registration_date",
                "hospital_id",
            ]

            missing_fields = [
                field for field in required_fields
                if not str(record.get(field, "")).strip()
            ]

            if missing_fields:
                raise ValueError(
                    "Missing required fields: "
                    + ", ".join(missing_fields)
                )

            # Normalize values
            patient_id = str(record["patient_id"]).strip()
            first_name = str(record["first_name"]).strip()
            last_name = str(record["last_name"]).strip()
            gender = str(record["gender"]).strip().capitalize()
            city = str(record["city"]).strip()
            hospital_id = str(record["hospital_id"]).strip()

            # Validate gender
            if gender not in ["Male", "Female", "Other"]:
                raise ValueError("Invalid gender")

            # Validate dates
            dob = datetime.strptime(
                str(record["date_of_birth"]),
                "%Y-%m-%d"
            ).date()

            registration_date = datetime.strptime(
                str(record["registration_date"]),
                "%Y-%m-%d"
            ).date()

            if dob > date.today():
                raise ValueError("Date of birth cannot be in the future")

            if registration_date < dob:
                raise ValueError(
                    "Registration date cannot be before date of birth"
                )

            # Valid event
            valid_record = {
                "patient_id": patient_id,
                "first_name": first_name,
                "last_name": last_name,
                "gender": gender,
                "date_of_birth": dob.isoformat(),
                "city": city,
                "registration_date": registration_date.isoformat(),
                "hospital_id": hospital_id,
                "event_id": event_id,
                "event_timestamp": event_timestamp,
                "processing_timestamp": processing_time.isoformat(),
            }

            yield beam.pvalue.TaggedOutput(
                self.VALID,
                valid_record
            )

        except Exception as error:

            # Preserve invalid input for investigation
            rejected_record = {
                "patient_id": str(record.get("patient_id", "")) if "record" in locals() and isinstance(record, dict) else "",
                "first_name": str(record.get("first_name", "")) if "record" in locals() and isinstance(record, dict) else "",
                "last_name": str(record.get("last_name", "")) if "record" in locals() and isinstance(record, dict) else "",
                "gender": str(record.get("gender", "")) if "record" in locals() and isinstance(record, dict) else "",
                "date_of_birth": str(record.get("date_of_birth", "")) if "record" in locals() and isinstance(record, dict) else "",
                "city": str(record.get("city", "")) if "record" in locals() and isinstance(record, dict) else "",
                "registration_date": str(record.get("registration_date", "")) if "record" in locals() and isinstance(record, dict) else "",
                "hospital_id": str(record.get("hospital_id", "")) if "record" in locals() and isinstance(record, dict) else "",
                "event_id": str(record.get("event_id", "")) if "record" in locals() and isinstance(record, dict) else str(uuid.uuid4()),
                "event_timestamp": processing_time.isoformat(),
                "processing_timestamp": processing_time.isoformat(),
                "rejection_reason": str(error),
            }

            yield beam.pvalue.TaggedOutput(
                self.REJECTED,
                rejected_record
            )


# ==========================================================
# 4. AUDIT EVENT CREATION
# ==========================================================

def create_audit_record(record, status, target_table, error_message=""):

    event_time = datetime.fromisoformat(
        record["event_timestamp"].replace("Z", "+00:00")
    )

    processing_time = datetime.fromisoformat(
        record["processing_timestamp"].replace("Z", "+00:00")
    )

    latency_ms = int(
        (processing_time - event_time).total_seconds() * 1000
    )

    return {
        "event_id": record["event_id"],
        "pipeline_name": PIPELINE_NAME,
        "source_topic": "healthcare-patient-registration-events",
        "target_table": target_table,
        "event_timestamp": event_time.isoformat(),
        "processing_timestamp": processing_time.isoformat(),
        "processing_status": status,
        "error_message": error_message,
        "processing_latency_ms": max(0, latency_ms),
        "event_date": processing_time.date().isoformat(),
    }


# ==========================================================
# 5. LOCAL TEST DATA
# ==========================================================

def get_test_events():

    valid_event = {
        "patient_id": "NRT1001",
        "first_name": "Rahul",
        "last_name": "Sharma",
        "gender": "Male",
        "date_of_birth": "1998-05-15",
        "city": "Hyderabad",
        "registration_date": "2026-12-05",
        "hospital_id": "H001",
        "event_id": "EVENT1001",
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
    }

    invalid_event = {
        "patient_id": "NRT1002",
        "first_name": "Priya",
        "last_name": "Kumar",
        "gender": "Unknown",
        "date_of_birth": "1999-08-20",
        "city": "Hyderabad",
        "registration_date": "2026-12-05",
        "hospital_id": "H001",
        "event_id": "EVENT1002",
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
    }

    return [
        json.dumps(valid_event),
        json.dumps(invalid_event),
    ]


# ==========================================================
# 6. MAIN PIPELINE
# ==========================================================

def run_pipeline():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--local_test",
        action="store_true"
    )

    parser.add_argument(
        "--subscription",
        default=PUBSUB_SUBSCRIPTION
    )

    known_args, pipeline_args = parser.parse_known_args()

    if known_args.local_test:

        pipeline_options = PipelineOptions(
            pipeline_args,
            runner="DirectRunner"
        )

        print("\nStarting LOCAL patient registration test...")

    else:

        pipeline_options = PipelineOptions(
            pipeline_args,
            runner="DataflowRunner",
            project=PROJECT_ID,
            region=REGION,
            streaming=True,
            temp_location=(
                "gs://gcp-project-2-511512-healthcare-dataflow/"
                "temp"
            ),
            staging_location=(
                "gs://gcp-project-2-511512-healthcare-dataflow/"
                "staging"
            ),
            job_name="healthcare-patient-registration-nrt",
            service_account_email=(
                "yadagiri-korra@gcp-project-2-511512.iam.gserviceaccount.com"
            ),
            num_workers=1,
            max_num_workers=1,
            autoscaling_algorithm="NONE",
            save_main_session=True,
        )

        print("\nStarting DATAFLOW patient registration pipeline...")

    with beam.Pipeline(options=pipeline_options) as pipeline:

        # --------------------------------------------------
        # Read input
        # --------------------------------------------------

        if known_args.local_test:

            messages = (
                pipeline
                | "Create Test Events" >> beam.Create(
                    get_test_events()
                )
            )

        else:

            messages = (
                pipeline
                | "Read PubSub Events" >> beam.io.ReadFromPubSub(
                    subscription=known_args.subscription
                )
            )

        # --------------------------------------------------
        # Parse and validate
        # --------------------------------------------------

        results = (
            messages
            | "Validate Patient Events" >> beam.ParDo(
                ValidatePatientEvent()
            ).with_outputs(
                ValidatePatientEvent.VALID,
                ValidatePatientEvent.REJECTED
            )
        )

        valid_events = results.valid
        rejected_events = results.rejected

        # --------------------------------------------------
        # Local test output
        # --------------------------------------------------

        if known_args.local_test:

            valid_events | "Print Valid Events" >> beam.Map(
                lambda row: print(
                    "\nVALID EVENT:",
                    json.dumps(row, indent=2)
                )
            )

            rejected_events | "Print Rejected Events" >> beam.Map(
                lambda row: print(
                    "\nREJECTED EVENT:",
                    json.dumps(row, indent=2)
                )
            )

        # --------------------------------------------------
        # Cloud BigQuery writes
        # --------------------------------------------------

        else:

            valid_events | "Write Valid Events" >> beam.io.WriteToBigQuery(
                VALID_TABLE,
                schema=VALID_SCHEMA,
                create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                method=beam.io.WriteToBigQuery.Method.STREAMING_INSERTS,
            )

            rejected_events | "Write Rejected Events" >> beam.io.WriteToBigQuery(
                REJECTED_TABLE,
                schema=REJECTED_SCHEMA,
                create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                method=beam.io.WriteToBigQuery.Method.STREAMING_INSERTS,
            )

            valid_audit = (
                valid_events
                | "Create Valid Audit" >> beam.Map(
                    create_audit_record,
                    status="SUCCESS",
                    target_table=VALID_TABLE
                )
            )

            rejected_audit = (
                rejected_events
                | "Create Rejected Audit" >> beam.Map(
                    create_audit_record,
                    status="REJECTED",
                    target_table=REJECTED_TABLE,
                    error_message="Validation failed"
                )
            )

            audit_events = (
                (valid_audit, rejected_audit)
                | "Combine Audit Events" >> beam.Flatten()
            )

            audit_events | "Write NRT Audit" >> beam.io.WriteToBigQuery(
                AUDIT_TABLE,
                schema=AUDIT_SCHEMA,
                create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                method=beam.io.WriteToBigQuery.Method.STREAMING_INSERTS,
            )


if __name__ == "__main__":
    run_pipeline()