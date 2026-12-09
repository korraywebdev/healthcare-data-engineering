import csv
import random
import os
from datetime import datetime, timedelta

# --------------------------------------------------
# HEALTHCARE MEDICATION DATA GENERATOR
# Generates synthetic medication order records
# --------------------------------------------------

random.seed(42)

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

PATIENT_FILE = os.path.join(
    BASE_DIR, "data", "processed", "patient_master.csv"
)

ENCOUNTER_FILE = os.path.join(
    BASE_DIR, "data", "processed", "patient_encounters.csv"
)

OUTPUT_DIR = os.path.join(
    BASE_DIR, "data", "source", "medications"
)

CLEAN_FILE = os.path.join(
    OUTPUT_DIR, "medication_orders.csv"
)

MESSY_FILE = os.path.join(
    OUTPUT_DIR, "medication_orders_messy.csv"
)

os.makedirs(OUTPUT_DIR, exist_ok=True)


# --------------------------------------------------
# MEDICATION REFERENCE DATA
# Synthetic educational examples only
# --------------------------------------------------

MEDICATIONS = [
    ("Paracetamol", "Analgesic"),
    ("Amoxicillin", "Antibiotic"),
    ("Metformin", "Antidiabetic"),
    ("Atorvastatin", "Cardiovascular"),
    ("Omeprazole", "Gastrointestinal"),
    ("Cetirizine", "Antihistamine"),
    ("Ibuprofen", "Analgesic"),
    ("Azithromycin", "Antibiotic"),
    ("Amlodipine", "Cardiovascular"),
    ("Pantoprazole", "Gastrointestinal"),
    ("Vitamin D3", "Supplement"),
    ("Losartan", "Cardiovascular"),
    ("Salbutamol", "Respiratory"),
    ("Cefixime", "Antibiotic"),
    ("Levothyroxine", "Hormonal")
]

DOSAGES = [
    "5 mg",
    "10 mg",
    "250 mg",
    "500 mg",
    "650 mg",
    "1000 mg",
    "20 mg",
    "40 mg"
]

FREQUENCIES = [
    "Once Daily",
    "Twice Daily",
    "Three Times Daily",
    "As Needed"
]

ROUTES = [
    "Oral",
    "Intravenous",
    "Topical",
    "Inhalation"
]

STATUSES = [
    "Active",
    "Completed",
    "Discontinued"
]

HOSPITALS = ["H001", "H002", "H003", "H004"]


# --------------------------------------------------
# LOAD VALID PATIENT REFERENCES
# --------------------------------------------------

def load_csv(path):

    with open(path, "r", newline="", encoding="utf-8") as file:
        return list(csv.DictReader(file))


patients = load_csv(PATIENT_FILE)
encounters = load_csv(ENCOUNTER_FILE)

if not patients:
    raise ValueError("Patient Master file is empty.")

if not encounters:
    raise ValueError("Patient Encounters file is empty.")

patient_ids = {
    row["patient_id"]
    for row in patients
    if row.get("patient_id")
}

# Map each patient to their valid encounters.
patient_encounters = {}

for row in encounters:

    patient_id = row.get("patient_id")
    encounter_id = row.get("encounter_id")

    if patient_id and encounter_id:
        patient_encounters.setdefault(patient_id, []).append(row)

# Only patients with at least one valid encounter.
eligible_patients = [
    patient_id
    for patient_id in patient_ids
    if patient_id in patient_encounters
]

if not eligible_patients:
    raise ValueError("No valid patient-encounter references found.")


# --------------------------------------------------
# GENERATE ONE MEDICATION ORDER
# --------------------------------------------------

def generate_order(order_number):

    patient_id = random.choice(eligible_patients)

    encounter = random.choice(patient_encounters[patient_id])

    medication_name, medication_category = random.choice(MEDICATIONS)

    prescription_date = (
        datetime(2026, 1, 1)
        + timedelta(days=random.randint(0, 330))
    )

    start_date = prescription_date + timedelta(
        days=random.randint(0, 2)
    )

    end_date = start_date + timedelta(
        days=random.randint(1, 30)
    )

    return {
        "medication_order_id": f"M{order_number:06d}",
        "patient_id": patient_id,
        "encounter_id": encounter["encounter_id"],
        "hospital_id": encounter["hospital_id"],
        "medication_name": medication_name,
        "medication_category": medication_category,
        "dosage": random.choice(DOSAGES),
        "frequency": random.choice(FREQUENCIES),
        "route": random.choice(ROUTES),
        "prescription_date": prescription_date.strftime("%Y-%m-%d"),
        "start_date": start_date.strftime("%Y-%m-%d"),
        "end_date": end_date.strftime("%Y-%m-%d"),
        "order_status": random.choice(STATUSES)
    }


# --------------------------------------------------
# GENERATE 5000 CLEAN RECORDS
# --------------------------------------------------

FIELDNAMES = [
    "medication_order_id",
    "patient_id",
    "encounter_id",
    "hospital_id",
    "medication_name",
    "medication_category",
    "dosage",
    "frequency",
    "route",
    "prescription_date",
    "start_date",
    "end_date",
    "order_status"
]

clean_records = [
    generate_order(i)
    for i in range(1, 5001)
]


# --------------------------------------------------
# CREATE MESSY DATA
# --------------------------------------------------

messy_records = [row.copy() for row in clean_records]

# Introduce 10 duplicate records.
for row in clean_records[:10]:
    messy_records.append(row.copy())

# Introduce 10 invalid records.
invalid_records = []

# 1. Missing medication order ID
row = generate_order(5001)
row["medication_order_id"] = ""
invalid_records.append(row)

# 2. Invalid patient reference
row = generate_order(5002)
row["patient_id"] = "P99999"
invalid_records.append(row)

# 3. Invalid encounter reference
row = generate_order(5003)
row["encounter_id"] = "E999999"
invalid_records.append(row)

# 4. Invalid hospital
row = generate_order(5004)
row["hospital_id"] = "H999"
invalid_records.append(row)

# 5. Missing medication name
row = generate_order(5005)
row["medication_name"] = ""
invalid_records.append(row)

# 6. Missing dosage
row = generate_order(5006)
row["dosage"] = ""
invalid_records.append(row)

# 7. Invalid frequency
row = generate_order(5007)
row["frequency"] = "Every Minute"
invalid_records.append(row)

# 8. Invalid prescription date
row = generate_order(5008)
row["prescription_date"] = "INVALID_DATE"
invalid_records.append(row)

# 9. End date before start date
row = generate_order(5009)
row["end_date"] = "2025-01-01"
invalid_records.append(row)

# 10. Invalid order status
row = generate_order(5010)
row["order_status"] = "Unknown"
invalid_records.append(row)

messy_records.extend(invalid_records)

random.shuffle(messy_records)


# --------------------------------------------------
# WRITE CSV FILES
# --------------------------------------------------

def write_csv(path, records):

    with open(
        path,
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=FIELDNAMES
        )

        writer.writeheader()
        writer.writerows(records)


write_csv(CLEAN_FILE, clean_records)
write_csv(MESSY_FILE, messy_records)


# --------------------------------------------------
# GENERATION SUMMARY
# --------------------------------------------------

print("\n========================================")
print("MEDICATION DATA GENERATION SUCCESSFUL")
print("========================================")

print(f"Valid patients: {len(patient_ids)}")
print(f"Eligible patients: {len(eligible_patients)}")
print(f"Valid encounters: {len(encounters)}")

print(f"Clean records generated: {len(clean_records)}")
print(f"Duplicates introduced: 10")
print(f"Invalid records introduced: {len(invalid_records)}")
print(f"Messy records generated: {len(messy_records)}")

print("\nGenerated files:")
print(CLEAN_FILE)
print(MESSY_FILE)

print("\n========================================")