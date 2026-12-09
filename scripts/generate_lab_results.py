
import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

random.seed(42)

BASE_DIR = Path(__file__).resolve().parents[1]

PATIENT_FILE = BASE_DIR / "data" / "processed" / "patient_master.csv"
ENCOUNTER_FILE = BASE_DIR / "data" / "processed" / "patient_encounters.csv"

OUTPUT_DIR = BASE_DIR / "data" / "source" / "laboratory"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

CLEAN_FILE = OUTPUT_DIR / "lab_results.csv"
MESSY_FILE = OUTPUT_DIR / "lab_results_messy.csv"

# Load valid patient IDs
with open(PATIENT_FILE, "r", encoding="utf-8", newline="") as file:
    patients = list(csv.DictReader(file))

patient_ids = [row["patient_id"] for row in patients]

# Load valid encounter records
with open(ENCOUNTER_FILE, "r", encoding="utf-8", newline="") as file:
    encounters = list(csv.DictReader(file))

# Only use encounters belonging to valid patients
valid_encounters = [
    row for row in encounters
    if row["patient_id"] in set(patient_ids)
]

if not patient_ids or not valid_encounters:
    raise ValueError("Patient or encounter reference data is empty.")

TESTS = {
    "Hemoglobin": {
        "category": "Hematology",
        "unit": "g/dL",
        "minimum": 12.0,
        "maximum": 17.5
    },
    "WBC": {
        "category": "Hematology",
        "unit": "10^3/uL",
        "minimum": 4.0,
        "maximum": 11.0
    },
    "Platelets": {
        "category": "Hematology",
        "unit": "10^3/uL",
        "minimum": 150.0,
        "maximum": 450.0
    },
    "Glucose": {
        "category": "Biochemistry",
        "unit": "mg/dL",
        "minimum": 70.0,
        "maximum": 140.0
    },
    "Creatinine": {
        "category": "Biochemistry",
        "unit": "mg/dL",
        "minimum": 0.6,
        "maximum": 1.3
    },
    "Sodium": {
        "category": "Electrolytes",
        "unit": "mmol/L",
        "minimum": 135.0,
        "maximum": 145.0
    },
    "Potassium": {
        "category": "Electrolytes",
        "unit": "mmol/L",
        "minimum": 3.5,
        "maximum": 5.1
    }
}

FIELDNAMES = [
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


def generate_record(index):
    encounter = random.choice(valid_encounters)
    test_name = random.choice(list(TESTS.keys()))
    test = TESTS[test_name]

    value = round(
        random.uniform(
            test["minimum"] - 2,
            test["maximum"] + 2
        ),
        2
    )

    if value < test["minimum"] or value > test["maximum"]:
        status = "Abnormal"
    else:
        status = "Normal"

    collection_date = datetime(2026, 1, 1) + timedelta(
        days=random.randint(0, 327)
    )

    result_date = collection_date + timedelta(
        days=random.randint(0, 2)
    )

    return {
        "lab_result_id": f"L{index:06d}",
        "patient_id": encounter["patient_id"],
        "encounter_id": encounter["encounter_id"],
        "hospital_id": encounter["hospital_id"],
        "test_name": test_name,
        "test_category": test["category"],
        "result_value": value,
        "unit": test["unit"],
        "reference_min": test["minimum"],
        "reference_max": test["maximum"],
        "result_status": status,
        "collection_date": collection_date.strftime("%Y-%m-%d"),
        "result_date": result_date.strftime("%Y-%m-%d")
    }


# Generate 5,000 clean records
clean_records = [
    generate_record(index)
    for index in range(1, 5001)
]

# Write clean CSV
with open(CLEAN_FILE, "w", encoding="utf-8", newline="") as file:
    writer = csv.DictWriter(file, fieldnames=FIELDNAMES)
    writer.writeheader()
    writer.writerows(clean_records)

# Create messy copy
messy_records = [record.copy() for record in clean_records]

# Introduce 10 deliberate quality issues
messy_records[9]["lab_result_id"] = ""
messy_records[19]["patient_id"] = "P99999"
messy_records[29]["encounter_id"] = "E999999"
messy_records[39]["hospital_id"] = "H999"
messy_records[49]["test_name"] = "InvalidTest"
messy_records[59]["result_value"] = ""
messy_records[69]["collection_date"] = "invalid-date"
messy_records[79]["result_date"] = "invalid-date"
messy_records[89]["result_value"] = -999
messy_records[99]["result_date"] = "2025-01-01"

# Add 13 exact duplicates
messy_records.extend(
    record.copy()
    for record in clean_records[:9] + clean_records[10:14]
)

random.shuffle(messy_records)

# Write messy CSV
with open(MESSY_FILE, "w", encoding="utf-8", newline="") as file:
    writer = csv.DictWriter(file, fieldnames=FIELDNAMES)
    writer.writeheader()
    writer.writerows(messy_records)

print("LABORATORY DATA GENERATION SUCCESSFUL")
print("-------------------------------------")
print("Valid patient IDs:", len(patient_ids))
print("Valid encounters:", len(valid_encounters))
print("Clean records:", len(clean_records))
print("Messy records:", len(messy_records))
print("Duplicates introduced:", 13)
print("Invalid records introduced:", 10)
print("Clean file:", CLEAN_FILE)
print("Messy file:", MESSY_FILE)
