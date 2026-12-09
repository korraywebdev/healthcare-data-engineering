import json
import time
import uuid
import random

from datetime import datetime, timezone, timedelta
from google.cloud import pubsub_v1


# ==========================================
# 1. CONFIGURATION
# ==========================================

PROJECT_ID = "gcp-project-2-511512"

TOPIC_ID = "healthcare-patient-registration-events"

publisher = pubsub_v1.PublisherClient()

topic_path = publisher.topic_path(
    PROJECT_ID,
    TOPIC_ID
)


# ==========================================
# 2. SAMPLE DATA
# ==========================================

FIRST_NAMES = [
    "Rahul", "Priya", "Arjun", "Sneha",
    "Kiran", "Anjali", "Vikram", "Divya"
]

LAST_NAMES = [
    "Sharma", "Kumar", "Reddy", "Patel",
    "Rao", "Singh", "Gupta"
]

CITIES = [
    "Hyderabad", "Delhi", "Chennai",
    "Pune", "Bengaluru", "Mumbai"
]

GENDERS = ["Male", "Female", "Other"]

HOSPITALS = [
    "H001", "H002", "H003", "H004"
]


# ==========================================
# 3. GENERATE PATIENT EVENT
# ==========================================

def generate_patient_event(counter):

    today = datetime.now(timezone.utc).date()

    birth_date = today - timedelta(
        days=random.randint(18 * 365, 70 * 365)
    )

    event = {
        "patient_id": f"NRT{counter:05d}",
        "first_name": random.choice(FIRST_NAMES),
        "last_name": random.choice(LAST_NAMES),
        "gender": random.choice(GENDERS),
        "date_of_birth": birth_date.isoformat(),
        "city": random.choice(CITIES),
        "registration_date": today.isoformat(),
        "hospital_id": random.choice(HOSPITALS),
        "event_id": str(uuid.uuid4()),
        "event_timestamp": datetime.now(
            timezone.utc
        ).isoformat()
    }

    # Inject an invalid event every fifth message
    if counter % 5 == 0:
        event["gender"] = "Unknown"

    return event


# ==========================================
# 4. PUBLISH EVENTS TO PUB/SUB
# ==========================================

def publish_events(total_events=10):

    print("\nStarting Patient Registration Event Producer")

    print("Project:", PROJECT_ID)
    print("Topic:", TOPIC_ID)
    print("Total events:", total_events)

    success_count = 0

    try:

        for counter in range(1, total_events + 1):

            event = generate_patient_event(counter)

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
                f"Patient={event['patient_id']} "
                f"Message ID={message_id}"
            )

            time.sleep(1)

        print("\n================================")
        print("PUBLISHING COMPLETED")
        print("================================")

        print("Total published:", success_count)

    finally:
        publisher.transport.close()


# ==========================================
# 5. MAIN
# ==========================================

if __name__ == "__main__":

    publish_events(total_events=10)