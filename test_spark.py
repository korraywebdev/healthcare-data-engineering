
from pyspark.sql import SparkSession

# Create Spark session
spark = (
    SparkSession.builder
    .appName("HealthcareProject")
    .master("local[*]")
    .getOrCreate()
)

print("Spark Version:", spark.version)

# Sample healthcare data
data = [
    (1, "Patient_A", 35),
    (2, "Patient_B", 45),
    (3, "Patient_C", 28)
]

columns = ["patient_id", "patient_name", "age"]

# Create DataFrame
df = spark.createDataFrame(data, columns)

# Display records
df.show()

# Count patients
print("Total Patients:", df.count())

spark.stop()
