import argparse
import json
import uuid
from datetime import datetime, timezone, date

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.io.gcp.pubsub import ReadFromPubSub
from apache_beam.io.gcp.bigquery import WriteToBigQuery


PROJECT_ID = "gcp-project-2-511512"
REGION = "us-central1"

SUBSCRIPTION = (
    "projects/gcp-project-2-511512/"
    "subscriptions/healthcare-lab-results-sub"
)

VALID_TABLE = "gcp-project-2-511512.silver.lab_results_events"
REJECTED_TABLE = "gcp-project-2-511512.silver.lab_results_events_rejected"
AUDIT_TABLE = "gcp-project-2-511512.healthcare_audit.nrt_event_audit"

PIPELINE_NAME = "nrt_lab_results_pipeline"


VALID_SCHEMA = {
    "fields": [
        {"name": "lab_result_id", "type": "STRING"},
        {"name": "patient_id", "type": "STRING"},
        {"name": "encounter_id", "type": "STRING"},
        {"name": "hospital_id", "type": "STRING"},
        {"name": "test_name", "type": "STRING"},
        {"name": "test_category", "type": "STRING"},
        {"name": "result_value", "type": "FLOAT"},
        {"name": "unit", "type": "STRING"},
        {"name": "reference_min", "type": "FLOAT"},
        {"name": "reference_max", "type": "FLOAT"},
        {"name": "result_status", "type": "STRING"},
        {"name": "collection_date", "type": "DATE"},
        {"name": "result_date", "type": "DATE"},
        {"name": "event_id", "type": "STRING"},
        {"name": "event_timestamp", "type": "TIMESTAMP"},
        {"name": "processing_timestamp", "type": "TIMESTAMP"}
    ]
}


REJECTED_SCHEMA = {
    "fields": [
        {"name": "lab_result_id", "type": "STRING"},
        {"name": "patient_id", "type": "STRING"},
        {"name": "encounter_id", "type": "STRING"},
        {"name": "hospital_id", "type": "STRING"},
        {"name": "test_name", "type": "STRING"},
        {"name": "test_category", "type": "STRING"},
        {"name": "result_value", "type": "STRING"},
        {"name": "unit", "type": "STRING"},
        {"name": "reference_min", "type": "STRING"},
        {"name": "reference_max", "type": "STRING"},
        {"name": "result_status", "type": "STRING"},
        {"name": "collection_date", "type": "STRING"},
        {"name": "result_date", "type": "STRING"},
        {"name": "event_id", "type": "STRING"},
        {"name": "event_timestamp", "type": "TIMESTAMP"},
        {"name": "processing_timestamp", "type": "TIMESTAMP"},
        {"name": "rejection_reason", "type": "STRING"}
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
        {"name": "processing_latency_ms", "type": "INTEGER"},
        {"name": "event_date", "type": "DATE"}
    ]
}


def parse_timestamp(value):
    if not value:
        return None

    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))

    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)

    return parsed


def parse_date(value):
    return date.fromisoformat(value)


class ValidateLabEvent(beam.DoFn):

    VALID_TAG = "valid"
    REJECTED_TAG = "rejected"

    def process(self, message):

        processing_time = datetime.now(timezone.utc)
        event = {}

        try:
            event = json.loads(message.decode("utf-8"))

            event_id = event.get("event_id") or str(uuid.uuid4())
            event_timestamp = parse_timestamp(event.get("event_timestamp"))

            if event_timestamp is None:
                raise ValueError("Missing event_timestamp")

            required_fields = [
                "lab_result_id", "patient_id", "encounter_id",
                "hospital_id", "test_name", "test_category",
                "unit", "result_value", "reference_min",
                "reference_max", "result_status",
                "collection_date", "result_date"
            ]

            for field in required_fields:
                if event.get(field) is None or str(event[field]).strip() == "":
                    raise ValueError(f"Missing required field: {field}")

            result_value = float(event["result_value"])
            reference_min = float(event["reference_min"])
            reference_max = float(event["reference_max"])

            if reference_min > reference_max:
                raise ValueError("reference_min cannot exceed reference_max")

            if event["result_status"] not in ["Normal", "Abnormal", "Critical"]:
                raise ValueError("Invalid result_status")

            collection_date = parse_date(event["collection_date"])
            result_date = parse_date(event["result_date"])

            if result_date < collection_date:
                raise ValueError("result_date cannot be before collection_date")

            if result_date > processing_time.date():
                raise ValueError("result_date cannot be in the future")

            valid_record = {
                "lab_result_id": str(event["lab_result_id"]),
                "patient_id": str(event["patient_id"]),
                "encounter_id": str(event["encounter_id"]),
                "hospital_id": str(event["hospital_id"]),
                "test_name": str(event["test_name"]),
                "test_category": str(event["test_category"]),
                "result_value": result_value,
                "unit": str(event["unit"]),
                "reference_min": reference_min,
                "reference_max": reference_max,
                "result_status": event["result_status"],
                "collection_date": collection_date.isoformat(),
                "result_date": result_date.isoformat(),
                "event_id": event_id,
                "event_timestamp": event_timestamp.isoformat(),
                "processing_timestamp": processing_time.isoformat()
            }

            yield beam.pvalue.TaggedOutput(self.VALID_TAG, valid_record)

            latency_ms = max(
                0,
                int((processing_time - event_timestamp).total_seconds() * 1000)
            )

            yield beam.pvalue.TaggedOutput("audit", {
                "event_id": event_id,
                "pipeline_name": PIPELINE_NAME,
                "source_topic": "healthcare-lab-results-events",
                "target_table": VALID_TABLE,
                "event_timestamp": event_timestamp.isoformat(),
                "processing_timestamp": processing_time.isoformat(),
                "processing_status": "SUCCESS",
                "error_message": None,
                "processing_latency_ms": latency_ms,
                "event_date": processing_time.date().isoformat()
            })

        except Exception as error:

            rejection_reason = str(error)
            event_id = event.get("event_id") or str(uuid.uuid4())

            try:
                event_timestamp = parse_timestamp(event.get("event_timestamp"))
            except Exception:
                event_timestamp = None

            if event_timestamp is None:
                event_timestamp = processing_time

            latency_ms = max(
                0,
                int((processing_time - event_timestamp).total_seconds() * 1000)
            )

            rejected_record = {
                "lab_result_id": str(event.get("lab_result_id") or ""),
                "patient_id": str(event.get("patient_id") or ""),
                "encounter_id": str(event.get("encounter_id") or ""),
                "hospital_id": str(event.get("hospital_id") or ""),
                "test_name": str(event.get("test_name") or ""),
                "test_category": str(event.get("test_category") or ""),
                "result_value": str(event.get("result_value") or ""),
                "unit": str(event.get("unit") or ""),
                "reference_min": str(event.get("reference_min") or ""),
                "reference_max": str(event.get("reference_max") or ""),
                "result_status": str(event.get("result_status") or ""),
                "collection_date": str(event.get("collection_date") or ""),
                "result_date": str(event.get("result_date") or ""),
                "event_id": event_id,
                "event_timestamp": event_timestamp.isoformat(),
                "processing_timestamp": processing_time.isoformat(),
                "rejection_reason": rejection_reason
            }

            yield beam.pvalue.TaggedOutput(self.REJECTED_TAG, rejected_record)

            yield beam.pvalue.TaggedOutput("audit", {
                "event_id": event_id,
                "pipeline_name": PIPELINE_NAME,
                "source_topic": "healthcare-lab-results-events",
                "target_table": REJECTED_TABLE,
                "event_timestamp": event_timestamp.isoformat(),
                "processing_timestamp": processing_time.isoformat(),
                "processing_status": "REJECTED",
                "error_message": rejection_reason,
                "processing_latency_ms": latency_ms,
                "event_date": processing_time.date().isoformat()
            })


def local_test():

    print("\nRunning Lab Results local validation test...\n")

    today = datetime.now(timezone.utc).date()

    valid_event = {
        "lab_result_id": "LABTEST001",
        "patient_id": "P00663",
        "encounter_id": "E000001",
        "hospital_id": "H003",
        "test_name": "Hemoglobin",
        "test_category": "Hematology",
        "result_value": 14.5,
        "unit": "g/dL",
        "reference_min": 12.0,
        "reference_max": 17.5,
        "result_status": "Normal",
        "collection_date": today.isoformat(),
        "result_date": today.isoformat(),
        "event_id": str(uuid.uuid4()),
        "event_timestamp": datetime.now(timezone.utc).isoformat()
    }

    invalid_event = dict(valid_event)
    invalid_event["lab_result_id"] = "LABTEST002"
    invalid_event["result_status"] = "Unknown"
    invalid_event["event_id"] = str(uuid.uuid4())

    test_events = [valid_event, invalid_event]

    with beam.Pipeline() as pipeline:

        results = (
            pipeline
            | "Create test events" >> beam.Create([
                json.dumps(event).encode("utf-8")
                for event in test_events
            ])
            | "Validate lab events" >> beam.ParDo(
                ValidateLabEvent()
            ).with_outputs(
                ValidateLabEvent.VALID_TAG,
                ValidateLabEvent.REJECTED_TAG,
                "audit"
            )
        )

        valid_count = (
            results.valid
            | "Filter actual valid records" >> beam.Filter(
            lambda record: "lab_result_id" in record
            )
            | "Count valid" >> beam.combiners.Count.Globally()
    )

        rejected_count = (
            results.rejected
            | "Count rejected" >> beam.combiners.Count.Globally()
        )

        valid_count | "Print valid count" >> beam.Map(
            lambda count: print(f"Valid events: {count}")
        )

        rejected_count | "Print rejected count" >> beam.Map(
            lambda count: print(f"Rejected events: {count}")
        )


def run_cloud_pipeline():

    print("\nStarting Lab Results Dataflow pipeline...\n")

    options = PipelineOptions(
        runner="DataflowRunner",
        project=PROJECT_ID,
        region=REGION,
        temp_location="gs://gcp-project-2-511512-healthcare-dataflow/temp",
        staging_location="gs://gcp-project-2-511512-healthcare-dataflow/staging",
        job_name="healthcare-lab-results-nrt",
        service_account_email=(
            "yadagiri-korra@gcp-project-2-511512.iam.gserviceaccount.com"
        ),
        num_workers=1,
        autoscaling_algorithm="NONE",
        save_main_session=True
    )

    options.view_as(StandardOptions).streaming = True

    with beam.Pipeline(options=options) as pipeline:

        events = (
            pipeline
            | "Read from PubSub" >> ReadFromPubSub(
                subscription=SUBSCRIPTION
            )
        )

        results = (
            events
            | "Validate lab events" >> beam.ParDo(
                ValidateLabEvent()
            ).with_outputs(
                ValidateLabEvent.VALID_TAG,
                ValidateLabEvent.REJECTED_TAG,
                "audit"
            )
        )

        results.valid | "Write valid lab events" >> WriteToBigQuery(
            VALID_TABLE,
            schema=VALID_SCHEMA,
            write_disposition="WRITE_APPEND",
            create_disposition="CREATE_NEVER",
            method="STREAMING_INSERTS"
        )

        results.rejected | "Write rejected lab events" >> WriteToBigQuery(
            REJECTED_TABLE,
            schema=REJECTED_SCHEMA,
            write_disposition="WRITE_APPEND",
            create_disposition="CREATE_NEVER",
            method="STREAMING_INSERTS"
        )

        results.audit | "Write NRT audit records" >> WriteToBigQuery(
            AUDIT_TABLE,
            schema=AUDIT_SCHEMA,
            write_disposition="WRITE_APPEND",
            create_disposition="CREATE_NEVER",
            method="STREAMING_INSERTS"
        )


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--mode",
        choices=["local", "cloud"],
        default="local"
    )

    args, pipeline_args = parser.parse_known_args()

    if args.mode == "local":
        local_test()
    else:
        run_cloud_pipeline()
