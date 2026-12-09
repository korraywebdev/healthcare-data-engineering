
import csv
import random
from datetime import date, timedelta
from pathlib import Path

# Reproducible sample data
random.seed(42)

# Project paths
PROJECT_ROOT = Path(__file__).resolve().parent.parent
OUTPUT_FILE = (
    PROJECT_ROOT
    / "data"
    / "source"
    / "patients"
    / "patient_registration.csv"
)

# Synthetic data
first_names = [
    "Rahul", "Priya", "John", "Anil", "David",
    "Sneha", "Arjun", "Kavya", "Michael", "Neha"
]

last_names = [
    "Sharma", "Reddy", "Kumar", "Smith", "Patel",
    "Rao", "Williams", "Gupta", "Jones", "Verma"
]

genders = ["Male", "Female", "Other"]

cities = [
    "Hyderabad", "Bengaluru", "Chennai",
    "Mumbai", "Delhi", "Pune"
]

hospital_ids = ["H001", "H002", "H003", "H004"]

# Generate 1,000 synthetic patient records
records = []

for i in range(1, 1001):

    first_name = random.choice(first_names)
    last_name = random.choice(last_names)

    birth_date = date(
        random.randint(1940, 2010),
        random.randint(1, 12),
        1
    ) + timedelta(days=random.randint(0, 27))

    registration_date = date(2026, 1, 1) + timedelta(
        days=random.randint(0, 327)
    )

    record = {
        "patient_id": f"P{i:05d}",
        "first_name": first_name,
        "last_name": last_name,
        "gender": random.choice(genders),
        "date_of_birth": birth_date.isoformat(),
        "city": random.choice(cities),
        "registration_date": registration_date.isoformat(),
        "hospital_id": random.choice(hospital_ids)
    }

    records.append(record)

# Write CSV
OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)

with open(OUTPUT_FILE, "w", newline="", encoding="utf-8") as file:
    writer = csv.DictWriter(
        file,
        fieldnames=records[0].keys()
    )
    writer.writeheader()
    writer.writerows(records)

print("Patient dataset created successfully!")
print("Total records:", len(records))
print("Output file:", OUTPUT_FILE)
