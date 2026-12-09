import csv
import random
from datetime import date, datetime, timedelta
from pathlib import Path

# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent.parent

PATIENT_FILE = BASE_DIR / "data" / "processed" / "patient_master.csv"

OUTPUT_DIR = BASE_DIR / "data" / "source" / "appointments"

CLEAN_FILE = OUTPUT_DIR / "appointments.csv"
MESSY_FILE = OUTPUT_DIR / "appointments_messy.csv"

TOTAL_APPOINTMENTS = 5000
DUPLICATE_COUNT = 10
INVALID_COUNT = 10

random.seed(42)

# --------------------------------------------------
# REFERENCE DATA
# --------------------------------------------------

DEPARTMENTS = [
    "General Medicine",
    "Cardiology",
    "Neurology",
    "Orthopedics",
    "Pediatrics",
    "Dermatology",
    "ENT"
]

DOCTORS = [f"DOC{i:03d}" for i in range(1, 21)]

APPOINTMENT_TYPES = [
    "Consultation",
    "Follow-up",
    "Diagnostic",
    "Vaccination",
    "Specialist"
]

APPOINTMENT_STATUSES = [
    "Scheduled",
    "Completed",
    "Cancelled",
    "No-Show"
]

CANCELLATION_REASONS = [
    "Patient Request",
    "Doctor Unavailable",
    "Emergency",
    "Rescheduled",
    "Other"
]

FIELDS = [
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
]

# --------------------------------------------------
# LOAD VALID PATIENTS
# --------------------------------------------------

def load_patients():

    if not PATIENT_FILE.exists():
        raise FileNotFoundError(
            f"Patient master file not found: {PATIENT_FILE}"
        )

    with open(
        PATIENT_FILE,
        "r",
        encoding="utf-8",
        newline=""
    ) as file:

        patients = list(csv.DictReader(file))

    if not patients:
        raise ValueError("Patient master file is empty.")

    print(f"Loaded valid patients: {len(patients)}")

    return patients


# --------------------------------------------------
# GENERATE RANDOM DATES
# --------------------------------------------------

def random_date(start_date, end_date):

    days = (end_date - start_date).days

    return start_date + timedelta(
        days=random.randint(0, days)
    )


# --------------------------------------------------
# GENERATE CLEAN APPOINTMENTS
# --------------------------------------------------

def generate_clean_appointments(patients):

    records = []

    today = date.today()

    start_date = date(2025, 1, 1)

    end_date = today + timedelta(days=30)

    for number in range(1, TOTAL_APPOINTMENTS + 1):

        patient = random.choice(patients)

        appointment_date = random_date(
            start_date,
            end_date
        )

        # Booking date must be on or before appointment date.
        earliest_booking = max(
            start_date,
            appointment_date - timedelta(days=60)
        )

        booking_date = random_date(
            earliest_booking,
            appointment_date
        )

        # Past appointments cannot be Scheduled.
        if appointment_date > today:

            appointment_status = "Scheduled"

        else:

            appointment_status = random.choices(
                ["Completed", "Cancelled", "No-Show"],
                weights=[75, 15, 10],
                k=1
            )[0]

        cancellation_reason = ""

        if appointment_status == "Cancelled":

            cancellation_reason = random.choice(
                CANCELLATION_REASONS
            )

        appointment_time = (
            f"{random.randint(9, 17):02d}:"
            f"{random.choice([0, 15, 30, 45]):02d}"
        )

        record = {
            "appointment_id": f"APT{number:06d}",

            "patient_id": patient["patient_id"],

            "hospital_id": patient["hospital_id"],

            "department": random.choice(DEPARTMENTS),

            "doctor_id": random.choice(DOCTORS),

            "appointment_type": random.choice(
                APPOINTMENT_TYPES
            ),

            "appointment_date": appointment_date.isoformat(),

            "appointment_time": appointment_time,

            "appointment_status": appointment_status,

            "booking_date": booking_date.isoformat(),

            "cancellation_reason": cancellation_reason
        }

        records.append(record)

    return records


# --------------------------------------------------
# CREATE DUPLICATE RECORDS
# --------------------------------------------------

def generate_duplicates(clean_records):

    duplicates = random.sample(
        clean_records,
        DUPLICATE_COUNT
    )

    return [record.copy() for record in duplicates]


# --------------------------------------------------
# CREATE INTENTIONALLY INVALID RECORDS
# --------------------------------------------------

def generate_invalid_records(clean_records):

    invalid_records = []

    invalid_cases = [
        ("appointment_id", ""),
        ("patient_id", "P99999"),
        ("hospital_id", "H999"),
        ("department", ""),
        ("doctor_id", "DOC999"),
        ("appointment_type", "Unknown Type"),
        ("appointment_status", "Unknown"),
        ("appointment_date", "INVALID_DATE"),
        ("booking_date", "2099-12-31"),
        ("appointment_time", "25:99")
    ]

    for index, (column, invalid_value) in enumerate(
        invalid_cases
    ):

        record = clean_records[index].copy()

        # Give every invalid record a unique ID.
        # The missing-ID test must remain blank.

        if column != "appointment_id":
            record["appointment_id"] = (
                f"APTBAD{index:03d}"
            )

        record[column] = invalid_value

        invalid_records.append(record)

    return invalid_records

    invalid_records = []

    invalid_cases = [
        ("appointment_id", ""),
        ("patient_id", "P99999"),
        ("hospital_id", "H999"),
        ("department", ""),
        ("doctor_id", "DOC999"),
        ("appointment_type", "Unknown Type"),
        ("appointment_status", "Unknown"),
        ("appointment_date", "INVALID_DATE"),
        ("booking_date", "2099-12-31"),
        ("appointment_time", "25:99")
    ]

    for index, (column, invalid_value) in enumerate(
        invalid_cases
    ):

        record = clean_records[index].copy()

        record[column] = invalid_value

        invalid_records.append(record)

    return invalid_records


# --------------------------------------------------
# WRITE CSV
# --------------------------------------------------

def write_csv(file_path, records):

    with open(
        file_path,
        "w",
        encoding="utf-8",
        newline=""
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=FIELDS
        )

        writer.writeheader()

        writer.writerows(records)


# --------------------------------------------------
# MAIN EXECUTION
# --------------------------------------------------

def main():

    print("\n======================================")
    print(" HEALTHCARE APPOINTMENT DATA GENERATOR")
    print("======================================\n")

    OUTPUT_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    # Load Silver patient master.
    patients = load_patients()

    # Generate 5,000 clean records.
    clean_records = generate_clean_appointments(
        patients
    )

    print(
        f"Clean appointments generated: "
        f"{len(clean_records)}"
    )

    # Generate 10 duplicates.
    duplicate_records = generate_duplicates(
        clean_records
    )

    print(
        f"Duplicate records generated: "
        f"{len(duplicate_records)}"
    )

    # Generate 10 invalid records.
    invalid_records = generate_invalid_records(
        clean_records
    )

    print(
        f"Invalid records generated: "
        f"{len(invalid_records)}"
    )

    # Save clean dataset.
    write_csv(
        CLEAN_FILE,
        clean_records
    )

    # Combine clean, duplicate and invalid records.
    messy_records = (
        clean_records
        + duplicate_records
        + invalid_records
    )

    random.shuffle(messy_records)

    # Save messy dataset.
    write_csv(
        MESSY_FILE,
        messy_records
    )

    # --------------------------------------------------
    # FINAL VALIDATION
    # --------------------------------------------------

    print("\n======================================")
    print(" GENERATION SUMMARY")
    print("======================================")

    print(f"Clean records:       {len(clean_records)}")

    print(f"Duplicate records:   {len(duplicate_records)}")

    print(f"Invalid records:     {len(invalid_records)}")

    print(f"Total messy records: {len(messy_records)}")

    print("\nGenerated files:")

    print(f"Clean: {CLEAN_FILE}")

    print(f"Messy: {MESSY_FILE}")

    print("\n======================================")
    print(" APPOINTMENT DATA GENERATION SUCCESS")
    print("======================================")


if __name__ == "__main__":

    main()
