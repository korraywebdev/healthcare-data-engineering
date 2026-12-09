import csv
import random
from pathlib import Path
from datetime import date, timedelta

random.seed(42)

# Project paths
PROJECT_ROOT = Path(__file__).resolve().parent.parent

PATIENT_FILE = (
    PROJECT_ROOT
    / "data"
    / "processed"
    / "patient_master.csv"
)

OUTPUT_FILE = (
    PROJECT_ROOT
    / "data"
    / "source"
    / "encounters"
    / "patient_encounters.csv"
)

MESSY_OUTPUT_FILE = (
    PROJECT_ROOT
    / "data"
    / "source"
    / "encounters"
    / "patient_encounters_messy.csv"
)

# Reference data
HOSPITALS = ["H001", "H002", "H003", "H004"]

DEPARTMENTS = [
    "Cardiology",
    "Neurology",
    "Oncology",
    "Pediatrics",
    "Orthopedics",
    "General Medicine",
    "Emergency"
]

ENCOUNTER_TYPES = [
    "Inpatient",
    "Outpatient",
    "Emergency"
]

ENCOUNTER_STATUSES = [
    "Completed",
    "Cancelled",
    "In Progress"
]

DOCTORS = [
    "D001",
    "D002",
    "D003",
    "D004",
    "D005",
    "D006",
    "D007",
    "D008"
]

# Read valid patient IDs from Patient Master
with open(PATIENT_FILE, "r", newline="", encoding="utf-8") as file:
    patient_reader = csv.DictReader(file)
    patient_ids = [
        row["patient_id"]
        for row in patient_reader
    ]

print("Valid patient IDs loaded:", len(patient_ids))

# Generate encounters
records = []

START_DATE = date(2026, 1, 1)
END_DATE = date(2026, 11, 24)

TOTAL_RECORDS = 3000

for i in range(1, TOTAL_RECORDS + 1):

    encounter_id = f"E{i:06d}"

    patient_id = random.choice(patient_ids)

    admission_offset = random.randint(
        0,
        (END_DATE - START_DATE).days
    )

    admission_date = START_DATE + timedelta(
        days=admission_offset
    )

    max_duration = min(
        7,
        (END_DATE - admission_date).days
    )

    discharge_date = admission_date + timedelta(
        days=random.randint(0, max_duration)
    )

    record = {
        "encounter_id": encounter_id,
        "patient_id": patient_id,
        "hospital_id": random.choice(HOSPITALS),
        "department": random.choice(DEPARTMENTS),
        "doctor_id": random.choice(DOCTORS),
        "encounter_type": random.choice(ENCOUNTER_TYPES),
        "admission_date": admission_date.isoformat(),
        "discharge_date": discharge_date.isoformat(),
        "encounter_status": random.choice(ENCOUNTER_STATUSES)
    }

    records.append(record)

# Save clean source data
OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)

fieldnames = list(records[0].keys())

with open(OUTPUT_FILE, "w", newline="", encoding="utf-8") as file:
    writer = csv.DictWriter(file, fieldnames=fieldnames)
    writer.writeheader()
    writer.writerows(records)

# Create messy dataset
messy_records = [record.copy() for record in records]

# Introduce deliberate data-quality issues

messy_records[10]["encounter_id"] = ""

messy_records[20]["patient_id"] = "P99999"

messy_records[30]["hospital_id"] = "H999"

messy_records[40]["department"] = "UnknownDepartment"

messy_records[50]["encounter_type"] = "UnknownType"

messy_records[60]["admission_date"] = "invalid-date"

messy_records[70]["discharge_date"] = "invalid-date"

messy_records[80]["discharge_date"] = "2025-01-01"

# Introduce 5 duplicate encounters
messy_records.extend([
    record.copy()
    for record in records[:5]
])

# Save messy dataset
with open(
    MESSY_OUTPUT_FILE,
    "w",
    newline="",
    encoding="utf-8"
) as file:

    writer = csv.DictWriter(
        file,
        fieldnames=fieldnames
    )

    writer.writeheader()
    writer.writerows(messy_records)

print("\n========== ENCOUNTER DATA GENERATION ==========")

print("Clean records:", len(records))
print("Messy records:", len(messy_records))
print("Duplicates introduced: 5")
print("Invalid records introduced: 8")

print("\nClean file:", OUTPUT_FILE)
print("Messy file:", MESSY_OUTPUT_FILE)

print("\nEncounter data generation completed!")