
import csv
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent

INPUT_FILE = (
    PROJECT_ROOT / "data" / "source" / "patients"
    / "patient_registration.csv"
)

OUTPUT_FILE = (
    PROJECT_ROOT / "data" / "source" / "patients"
    / "patient_registration_messy.csv"
)

# Read the original clean data
with open(INPUT_FILE, "r", newline="", encoding="utf-8") as file:
    reader = csv.DictReader(file)
    records = list(reader)
    columns = reader.fieldnames

# Introduce controlled data-quality issues
records[10]["first_name"] = ""
records[20]["last_name"] = ""
records[30]["gender"] = ""
records[40]["gender"] = "UnknownX"
records[50]["date_of_birth"] = "invalid-date"
records[60]["registration_date"] = "not-a-date"
records[70]["hospital_id"] = ""
records[80]["hospital_id"] = "H999"

# Add two duplicate patient records
records.append(records[0].copy())
records.append(records[1].copy())

# Write a separate messy source file
with open(OUTPUT_FILE, "w", newline="", encoding="utf-8") as file:
    writer = csv.DictWriter(file, fieldnames=columns)
    writer.writeheader()
    writer.writerows(records)

print("Messy patient dataset created!")
print("Total records:", len(records))
print("Original clean file preserved:", INPUT_FILE)
print("New file:", OUTPUT_FILE)
