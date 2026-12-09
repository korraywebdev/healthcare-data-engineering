import argparse
import json
import math
import sys
import uuid

from datetime import datetime, timezone

import apache_beam as beam
from apache_beam import pvalue
from apache_beam.options.pipeline_options import (
    PipelineOptions,
    StandardOptions,
)


# =====================================================
# 1. PROJECT CONFIGURATION
# =====================================================

PROJECT_ID = "gcp-project-2-511512"
REGION = "us-central1"

SUBSCRIPTION = (
    "projects/gcp-project-2-511512/"
    "subscriptions/healthcare-patient-vitals-sub"
)

VALID_TABLE = (
    "gcp-project-2-511512.silver.patient_vitals_events"
)

REJECTED_TABLE = (
    "gcp-project-2-511512.silver.patient_vitals_events_rejected"
)

AUDIT_TABLE = (
    "gcp-project-2-511512.healthcare_audit.nrt_event_audit"
)

PIPELINE_NAME = "nrt_patient_vitals_pipeline"

TEMP_LOCATION = (
    "gs://gcp-project-2-511512-healthcare-dataflow/temp"
)

STAGING_LOCATION = (
    "gs://gcp-project-2-511512-healthcare-dataflow/staging"
)

SERVICE_ACCOUNT = (
    "yadagiri-korra@gcp-project-2-511512.iam.gserviceaccount.com"
)


# =====================================================
# 2. PATIENT / ENCOUNTER REFERENCE MAPPING
# =====================================================

VALID_REFERENCES = {
    "E000001": ("P00663", "H003"),
    "E000002": ("P00113", "H004"),
    "E000003": ("P00247", "H002"),
    "E000004": ("P00612", "H002"),
    "E000005": ("P00168", "H001"),
    "E000006": ("P00876", "H001"),
    "E000007": ("P00953", "H003"),
    "E000008": ("P00730", "H002"),
    "E000009": ("P00896", "H003"),
    "E000010": ("P00372", "H001"),
}


# =====================================================
# 3. VITAL VALIDATION RULES
# =====================================================

VITAL_RULES = {
    "Heart Rate": {
        "min": 30,
        "max": 220,
        "unit": "bpm",
    },
    "Systolic Blood Pressure": {
        "min": 50,
        "max": 250,
        "unit": "mmHg",
    },
    "Diastolic Blood Pressure": {
        "min": 30,
        "max": 150,
        "unit": "mmHg",
    },
    "Body Temperature": {
        "min": 30,
        "max": 45,
        "unit": "Celsius",
    },
    "Oxygen Saturation": {
        "min": 50,
        "max": 100,
        "unit": "%",
    },
}


# =====================================================
# 4. HELPER FUNCTIONS
# =====================================================

def current_timestamp():
    return datetime.now(timezone.utc).isoformat()


def parse_timestamp(value):
    if not value:
        raise ValueError("Missing timestamp")

    parsed = datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )

    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)

    return parsed.astimezone(timezone.utc)


# =====================================================
# 5. VALIDATE PATIENT VITAL EVENTS
# =====================================================

class ValidateVitalEvent(beam.DoFn):

    VALID_TAG = "valid"
    REJECTED_TAG = "rejected"

    def process(self, message):

        processing_time = current_timestamp()

        event = {}
        rejection_reasons = []

        try:

            # Decode Pub/Sub message
            event = json.loads(message.decode("utf-8"))

            event_id = event.get("event_id") or str(uuid.uuid4())

            event_timestamp = parse_timestamp(
                event.get("event_timestamp")
            )

            # Required fields
            required_fields = [
                "vital_id",
                "patient_id",
                "encounter_id",
                "hospital_id",
                "vital_type",
                "vital_value",
                "unit",
                "measured_at",
            ]

            for field in required_fields:
                if event.get(field) is None or str(event.get(field)).strip() == "":
                    rejection_reasons.append(
                        f"Missing required field: {field}"
                    )

            # Validate patient / encounter / hospital reference
            encounter_id = str(
                event.get("encounter_id", "")
            )

            reference = VALID_REFERENCES.get(encounter_id)

            if reference is None:
                rejection_reasons.append(
                    "Invalid encounter reference"
                )

            else:

                expected_patient, expected_hospital = reference

                if event.get("patient_id") != expected_patient:
                    rejection_reasons.append(
                        "Patient and encounter mismatch"
                    )

                if event.get("hospital_id") != expected_hospital:
                    rejection_reasons.append(
                        "Hospital and encounter mismatch"
                    )

            # Validate vital type and range
            vital_type = event.get("vital_type")

            rule = VITAL_RULES.get(vital_type)

            if rule is None:

                rejection_reasons.append(
                    "Invalid vital type"
                )

            else:

                try:

                    vital_value = float(
                        event.get("vital_value")
                    )

                    if not math.isfinite(vital_value):
                        raise ValueError("Non-finite value")

                    if not (
                        rule["min"] <= vital_value <= rule["max"]
                    ):
                        rejection_reasons.append(
                            f"Vital value outside allowed range "
                            f"({rule['min']} - {rule['max']})"
                        )

                except (ValueError, TypeError):
                    vital_value = None

                    rejection_reasons.append(
                        "Invalid numeric vital value"
                    )

                if event.get("unit") != rule["unit"]:
                    rejection_reasons.append(
                        "Invalid unit for vital type"
                    )

            # Validate measured timestamp
            try:

                measured_at = parse_timestamp(
                    event.get("measured_at")
                )

                if measured_at > datetime.now(timezone.utc):
                    rejection_reasons.append(
                        "Measurement timestamp is in the future"
                    )

            except (ValueError, TypeError):
                measured_at = None

                rejection_reasons.append(
                    "Invalid measurement timestamp"
                )

            # Prepare common audit information
            final_status = (
                "REJECTED"
                if rejection_reasons
                else "SUCCESS"
            )

            target_table = (
                REJECTED_TABLE
                if rejection_reasons
                else VALID_TABLE
            )

            latency_ms = max(
                0,
                int(
                    (
                        datetime.now(timezone.utc)
                        - event_timestamp
                    ).total_seconds() * 1000
                )
            )

            audit_record = {
                "event_id": event_id,
                "pipeline_name": PIPELINE_NAME,
                "source_topic": "healthcare-patient-vitals-events",
                "target_table": target_table,
                "event_timestamp": event_timestamp.isoformat(),
                "processing_timestamp": processing_time,
                "processing_status": final_status,
                "error_message": "; ".join(rejection_reasons),
                "processing_latency_ms": latency_ms,
                "event_date": event_timestamp.date().isoformat(),
            }

            yield pvalue.TaggedOutput("audit", audit_record)

            # Route rejected events
            if rejection_reasons:

                rejected_record = {
                    "vital_id": str(event.get("vital_id") or ""),
                    "patient_id": str(event.get("patient_id") or ""),
                    "encounter_id": str(event.get("encounter_id") or ""),
                    "hospital_id": str(event.get("hospital_id") or ""),
                    "vital_type": str(event.get("vital_type") or ""),
                    "vital_value": str(event.get("vital_value") or ""),
                    "unit": str(event.get("unit") or ""),
                    "measured_at": str(event.get("measured_at") or ""),
                    "event_id": event_id,
                    "event_timestamp": event_timestamp.isoformat(),
                    "processing_timestamp": processing_time,
                    "rejection_reason": "; ".join(rejection_reasons),
                }

                yield pvalue.TaggedOutput(
                    self.REJECTED_TAG,
                    rejected_record
                )

            else:

                valid_record = {
                    "vital_id": str(event["vital_id"]),
                    "patient_id": str(event["patient_id"]),
                    "encounter_id": str(event["encounter_id"]),
                    "hospital_id": str(event["hospital_id"]),
                    "vital_type": str(event["vital_type"]),
                    "vital_value": vital_value,
                    "unit": str(event["unit"]),
                    "measured_at": measured_at.isoformat(),
                    "event_id": event_id,
                    "event_timestamp": event_timestamp.isoformat(),
                    "processing_timestamp": processing_time,
                }

                yield pvalue.TaggedOutput(
                    self.VALID_TAG,
                    valid_record
                )

        except Exception as error:

            # Handle malformed JSON or unexpected event errors
            event_id = event.get("event_id") or str(uuid.uuid4())

            rejected_record = {
                "vital_id": str(event.get("vital_id") or ""),
                "patient_id": str(event.get("patient_id") or ""),
                "encounter_id": str(event.get("encounter_id") or ""),
                "hospital_id": str(event.get("hospital_id") or ""),
                "vital_type": str(event.get("vital_type") or ""),
                "vital_value": str(event.get("vital_value") or ""),
                "unit": str(event.get("unit") or ""),
                "measured_at": str(event.get("measured_at") or ""),
                "event_id": event_id,
                "event_timestamp": processing_time,
                "processing_timestamp": processing_time,
                "rejection_reason": f"Event processing error: {str(error)}",
            }

            audit_record = {
                "event_id": event_id,
                "pipeline_name": PIPELINE_NAME,
                "source_topic": "healthcare-patient-vitals-events",
                "target_table": REJECTED_TABLE,
                "event_timestamp": processing_time,
                "processing_timestamp": processing_time,
                "processing_status": "REJECTED",
                "error_message": str(error),
                "processing_latency_ms": 0,
                "event_date": processing_time[:10],
            }

            yield pvalue.TaggedOutput(
                self.REJECTED_TAG,
                rejected_record
            )

            yield pvalue.TaggedOutput(
                "audit",
                audit_record
            )


# =====================================================
# 6. BIGQUERY TABLE SCHEMAS
# =====================================================

VALID_SCHEMA = (
    "vital_id:STRING,"
    "patient_id:STRING,"
    "encounter_id:STRING,"
    "hospital_id:STRING,"
    "vital_type:STRING,"
    "vital_value:FLOAT,"
    "unit:STRING,"
    "measured_at:TIMESTAMP,"
    "event_id:STRING,"
    "event_timestamp:TIMESTAMP,"
    "processing_timestamp:TIMESTAMP"
)

REJECTED_SCHEMA = (
    "vital_id:STRING,"
    "patient_id:STRING,"
    "encounter_id:STRING,"
    "hospital_id:STRING,"
    "vital_type:STRING,"
    "vital_value:STRING,"
    "unit:STRING,"
    "measured_at:STRING,"
    "event_id:STRING,"
    "event_timestamp:TIMESTAMP,"
    "processing_timestamp:TIMESTAMP,"
    "rejection_reason:STRING"
)

AUDIT_SCHEMA = (
    "event_id:STRING,"
    "pipeline_name:STRING,"
    "source_topic:STRING,"
    "target_table:STRING,"
    "event_timestamp:TIMESTAMP,"
    "processing_timestamp:TIMESTAMP,"
    "processing_status:STRING,"
    "error_message:STRING,"
    "processing_latency_ms:INTEGER,"
    "event_date:DATE"
)


# =====================================================
# 7. LOCAL TEST
# =====================================================

def local_test():

    print("\nStarting Patient Vitals local test...")

    now = current_timestamp()

    valid_event = {
        "vital_id": "VITLOCAL001",
        "patient_id": "P00663",
        "encounter_id": "E000001",
        "hospital_id": "H003",
        "vital_type": "Heart Rate",
        "vital_value": 78,
        "unit": "bpm",
        "measured_at": now,
        "event_timestamp": now,
    }

    invalid_event = {
        "vital_id": "VITLOCAL002",
        "patient_id": "P00113",
        "encounter_id": "E000002",
        "hospital_id": "H004",
        "vital_type": "Oxygen Saturation",
        "vital_value": 125,
        "unit": "%",
        "measured_at": now,
        "event_timestamp": now,
    }

    test_events = [
        json.dumps(valid_event).encode("utf-8"),
        json.dumps(invalid_event).encode("utf-8"),
    ]

    with beam.Pipeline(options=PipelineOptions(flags=[])) as pipeline:

        results = (
            pipeline
            | "Create Test Events" >> beam.Create(test_events)
            | "Validate Events" >> beam.ParDo(
                ValidateVitalEvent()
            ).with_outputs(
                "valid",
                "rejected",
                "audit",
            )
        )

        valid_count = (
            results.valid
            | "Count Valid" >> beam.combiners.Count.Globally()
        )

        rejected_count = (
            results.rejected
            | "Count Rejected" >> beam.combiners.Count.Globally()
        )

        audit_count = (
            results.audit
            | "Count Audit" >> beam.combiners.Count.Globally()
        )

        valid_count | "Print Valid" >> beam.Map(
            lambda count: print("Valid events:", count)
        )

        rejected_count | "Print Rejected" >> beam.Map(
            lambda count: print("Rejected events:", count)
        )

        audit_count | "Print Audit" >> beam.Map(
            lambda count: print("Audit records:", count)
        )

    print("Patient Vitals local test completed.")


# =====================================================
# 8. CLOUD DATAFLOW PIPELINE
# =====================================================

def run_cloud_pipeline(pipeline_args):

    options = PipelineOptions(
        pipeline_args,
        runner="DataflowRunner",
        streaming=True,
        save_main_session=True,
    )

    options.view_as(StandardOptions).streaming = True

    options.view_as(
        beam.options.pipeline_options.GoogleCloudOptions
    ).project = PROJECT_ID

    options.view_as(
        beam.options.pipeline_options.GoogleCloudOptions
    ).region = REGION

    options.view_as(
        beam.options.pipeline_options.GoogleCloudOptions
    ).temp_location = TEMP_LOCATION

    options.view_as(
        beam.options.pipeline_options.GoogleCloudOptions
    ).staging_location = STAGING_LOCATION

    options.view_as(
        beam.options.pipeline_options.GoogleCloudOptions
    ).job_name = "healthcare-patient-vitals-nrt"

    options.view_as(
        beam.options.pipeline_options.GoogleCloudOptions
    ).service_account_email = SERVICE_ACCOUNT

    worker_options = options.view_as(
        beam.options.pipeline_options.WorkerOptions
    )

    worker_options.num_workers = 1
    worker_options.max_num_workers = 1

    worker_options.autoscaling_algorithm = "NONE"

    print("\nStarting Patient Vitals Dataflow pipeline...")

    with beam.Pipeline(options=options) as pipeline:

        messages = (
            pipeline
            | "Read Patient Vitals PubSub"
            >> beam.io.ReadFromPubSub(
                subscription=SUBSCRIPTION
            )
        )

        results = (
            messages
            | "Validate Patient Vitals"
            >> beam.ParDo(
                ValidateVitalEvent()
            ).with_outputs(
                "valid",
                "rejected",
                "audit",
            )
        )

        results.valid | "Write Valid Events to BigQuery" >> (
            beam.io.WriteToBigQuery(
                VALID_TABLE,
                schema=VALID_SCHEMA,
                create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                method=beam.io.WriteToBigQuery.Method.STREAMING_INSERTS,
            )
        )

        results.rejected | "Write Rejected Events to BigQuery" >> (
            beam.io.WriteToBigQuery(
                REJECTED_TABLE,
                schema=REJECTED_SCHEMA,
                create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                method=beam.io.WriteToBigQuery.Method.STREAMING_INSERTS,
            )
        )

        results.audit | "Write NRT Audit Records" >> (
            beam.io.WriteToBigQuery(
                AUDIT_TABLE,
                schema=AUDIT_SCHEMA,
                create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                method=beam.io.WriteToBigQuery.Method.STREAMING_INSERTS,
            )
        )

    print("Patient Vitals Dataflow pipeline completed.")


# =====================================================
# 9. MAIN
# =====================================================

if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--mode",
        choices=["local", "cloud"],
        default="local",
    )

    args, pipeline_args = parser.parse_known_args()

    if args.mode == "local":

        local_test()

    else:

        run_cloud_pipeline(pipeline_args)
