
from pyspark.sql import SparkSession
from src.transformations.spark_session import get_spark_session

# Create Spark Session
spark = get_spark_session()

# Source and Bronze paths
source_path = "data/source/"
bronze_path = "data/bronze/"

# Source datasets
datasets = [
    "supplier",
    "procurement",
    "inventory",
    "shipment"
]

# Read and write each dataset
for dataset in datasets:

    print(f"\nProcessing {dataset} dataset...")

    df = spark.read \
        .option("header", True) \
        .option("inferSchema", True) \
        .csv(f"{source_path}{dataset}.csv")

    print("Source row count:", df.count())

    df.write \
        .mode("overwrite") \
        .parquet(f"{bronze_path}{dataset}")

    print(f"{dataset} successfully stored in Bronze layer!")

# Bronze Layer Validation

print("\n========== BRONZE VALIDATION ==========")

for dataset in datasets:

    bronze_df = spark.read.parquet(f"{bronze_path}{dataset}")

    print(f"\nDataset: {dataset}")
    print("Bronze row count:", bronze_df.count())
    print("Columns:", bronze_df.columns)
    bronze_df.printSchema()

print("\nBronze validation completed!")

spark.stop()

print("\nAll datasets ingested successfully!")