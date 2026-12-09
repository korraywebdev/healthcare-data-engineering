import json
import time
import uuid
import random

from datetime import datetime, timezone, timedelta
from google.cloud import pubsub_v1


PROJECT_ID = "gcp-project-2-511512"
TOPIC_ID = "healthcare-lab-results-events"

publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(PROJECT_ID, TOPIC_ID)


# Actual patient, encounter and hospital combinations
# Retrieved from silver.patient_encounters

VALID_REFERENCES = [
    ("P00663", "E000001", "H003"),
    ("P00113", "E000002", "H004"),
    ("P00247", "E000003", "H002"),
    ("P00612", "E000004", "H002"),
    ("P00168", "E000005", "H001"),
    ("P00876", "E000006", "H001"),
    ("P00953", "E000007", "H003"),
    ("P00730", "E000008", "H002"),
    ("P00896", "E000009", "H003"),
    ("P00372", "E000010", "H001")
]


TESTS = [
    ("Hemoglobin", "Hematology", "g/dL", 12.0, 17.5),
    ("Glucose", "Biochemistry", "mg/dL", 70.0, 140.0),
    ("Creatinine", "Biochemistry", "mg/dL", 0.6, 1.3),
    ("Cholesterol", "Biochemistry", "mg/dL", 100.0, 200.0),
    ("Platelet Count", "Hematology", "10^3/uL", 150.0, 450.0)
]


RESULT_STATUSES = ["Normal", "Abnormal", "Critical"]


def generate_lab_event(counter):

    today = datetime.now(timezone.utc).date()

    patient_id, encounter_id, hospital_id = random.choice(
        VALID_REFERENCES
    )

    test = random.choice(TESTS)

    collection_date = today - timedelta(
        days=random.randint(1, 5)
    )

    result_date = collection_date + timedelta(
        days=random.randint(0, 1)
    )

    event = {
        "lab_result_id": f"LABNRT{counter:05d}",
        "patient_id": patient_id,
        "encounter_id": encounter_id,
        "hospital_id": hospital_id,
        "test_name": test[0],
        "test_category": test[1],
        "result_value": round(
            random.uniform(test[3] - 3, test[4] + 3), 2
        ),
        "unit": test[2],
        "reference_min": test[3],
        "reference_max": test[4],
        "result_status": random.choice(RESULT_STATUSES),
        "collection_date": collection_date.isoformat(),
        "result_date": result_date.isoformat(),
        "event_id": str(uuid.uuid4()),
        "event_timestamp": datetime.now(timezone.utc).isoformat()
    }

    # Intentionally invalid event 5:
    # Missing patient ID
    if counter == 5:
        event["patient_id"] = ""

    # Intentionally invalid event 10:
    # Invalid result status
    if counter == 10:
        event["result_status"] = "Unknown"

    return event


def publish_events(total_events=10):

    print("\nStarting Lab Results NRT event publishing...")
    print(f"Topic: {TOPIC_ID}")
    print(f"Total events: {total_events}\n")

    success_count = 0

    try:

        for counter in range(1, total_events + 1):

            event = generate_lab_event(counter)

            message = json.dumps(event).encode("utf-8")

            future = publisher.publish(
                topic_path,
                message,
                event_id=event["event_id"]
            )

            message_id = future.result(timeout=30)

            success_count += 1

            print(
                f"Published event {counter}: "
                f"{event['lab_result_id']} | "
                f"Message ID: {message_id}"
            )

            time.sleep(1)

        print("\nPublishing completed successfully.")
        print(f"Total published: {success_count}")

    finally:
        publisher.transport.close()


if __name__ == "__main__":
    publish_events(total_events=10)