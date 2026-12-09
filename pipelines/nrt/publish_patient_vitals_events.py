import json
import random
from datetime import datetime, timezone, timedelta

from google.cloud import pubsub_v1


PROJECT_ID = "gcp-project-2-511512"
TOPIC_ID = "healthcare-patient-vitals-events"

publisher = pubsub_v1.PublisherClient()

topic_path = publisher.topic_path(PROJECT_ID, TOPIC_ID)


# Actual patient, encounter and hospital mappings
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
    ("P00372", "E000010", "H001"),
]


VITAL_TYPES = [
    ("Heart Rate", "bpm", 60, 100),
    ("Systolic Blood Pressure", "mmHg", 100, 130),
    ("Diastolic Blood Pressure", "mmHg", 60, 85),
    ("Body Temperature", "Celsius", 36.0, 37.5),
    ("Oxygen Saturation", "%", 95, 100),
]


def generate_events():

    events = []

    for i in range(1, 11):

        patient_id, encounter_id, hospital_id = VALID_REFERENCES[i - 1]

        vital_type, unit, min_value, max_value = VITAL_TYPES[(i - 1) % 5]

        vital_value = round(
            random.uniform(min_value, max_value), 1
        )

        # Invalid event 1: missing patient ID
        if i == 5:
            patient_id = ""

        # Invalid event 2: oxygen saturation above allowed range
        if i == 10:
            vital_value = 125.0

        measured_at = (
            datetime.now(timezone.utc) - timedelta(minutes=i * 5)
        ).isoformat()

        event = {
            "vital_id": f"VITNRT{i:05d}",
            "patient_id": patient_id,
            "encounter_id": encounter_id,
            "hospital_id": hospital_id,
            "vital_type": vital_type,
            "vital_value": vital_value,
            "unit": unit,
            "measured_at": measured_at,
            "event_timestamp": datetime.now(timezone.utc).isoformat()
        }

        events.append(event)

    return events


def publish_events():

    events = generate_events()

    print("Starting Patient Vitals NRT event publishing...")
    print(f"Topic: {TOPIC_ID}")
    print(f"Total events: {len(events)}\n")

    for event in events:

        message = json.dumps(event).encode("utf-8")

        future = publisher.publish(topic_path, message)

        message_id = future.result()

        print(
            f"Published event: {event['vital_id']} "
            f"| Message ID: {message_id}"
        )

    print("\nPublishing completed successfully.")
    print(f"Total published: {len(events)}")

    publisher.transport.close()


if __name__ == "__main__":
    publish_events()