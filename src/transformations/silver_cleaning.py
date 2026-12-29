
from pyspark.sql import functions as F
from src.transformations.spark_session import get_spark_session

# Create Spark Session
spark = get_spark_session()

# Bronze and Silver paths
bronze_path = "data/bronze/"
silver_path = "data/silver/"

# Dataset names
datasets = ["supplier", "procurement", "inventory", "shipment"]


# Read Bronze datasets
supplier_df = spark.read.parquet(f"{bronze_path}supplier")
procurement_df = spark.read.parquet(f"{bronze_path}procurement")
inventory_df = spark.read.parquet(f"{bronze_path}inventory")
shipment_df = spark.read.parquet(f"{bronze_path}shipment")

print("All Bronze datasets loaded successfully!")


# ==========================================
# 1. SUPPLIER DATA CLEANING
# ==========================================

print("\n========== SUPPLIER CLEANING ==========")

print("Rows before cleaning:", supplier_df.count())

supplier_clean = supplier_df.dropDuplicates()

print("Rows after cleaning:", supplier_clean.count())

# Fill missing location
supplier_clean = supplier_clean.fillna({"location": "Unknown"})

# Replace invalid ratings with NULL
supplier_clean = supplier_clean.withColumn(
    "supplier_rating",
    F.when(
        (F.col("supplier_rating") < 1) |
        (F.col("supplier_rating") > 5),
        None
    ).otherwise(F.col("supplier_rating"))
)

supplier_clean.select(
    F.count(F.when(F.col("location").isNull(), 1)).alias("missing_locations"),
    F.count(F.when(F.col("supplier_rating").isNull(), 1)).alias("missing_ratings")
).show()

print("Supplier final records:", supplier_clean.count())


# ==========================================
# 2. PROCUREMENT DATA CLEANING
# ==========================================

print("\n========== PROCUREMENT CLEANING ==========")

print("Rows before cleaning:", procurement_df.count())

procurement_clean = procurement_df.dropDuplicates()

print("Rows after cleaning:", procurement_clean.count())

# Validate quantity
procurement_clean = procurement_clean.withColumn(
    "quantity",
    F.when(F.col("quantity") <= 0, None)
     .otherwise(F.col("quantity"))
)

# Validate total cost
procurement_clean = procurement_clean.withColumn(
    "total_cost",
    F.when(F.col("total_cost") <= 0, None)
     .otherwise(F.col("total_cost"))
)

procurement_clean.select(
    F.count(F.when(F.col("purchase_date").isNull(), 1)).alias("missing_dates"),
    F.count(F.when(F.col("total_cost").isNull(), 1)).alias("missing_costs"),
    F.count(F.when(F.col("quantity").isNull(), 1)).alias("invalid_quantities")
).show()

print("Procurement final records:", procurement_clean.count())


# ==========================================
# 3. INVENTORY DATA CLEANING
# ==========================================

print("\n========== INVENTORY CLEANING ==========")

print("Rows before cleaning:", inventory_df.count())

inventory_clean = inventory_df.dropDuplicates()

print("Rows after cleaning:", inventory_clean.count())

# Replace negative available quantity with NULL
inventory_clean = inventory_clean.withColumn(
    "available_quantity",
    F.when(F.col("available_quantity") < 0, None)
     .otherwise(F.col("available_quantity"))
)

# Replace reserved quantity greater than available quantity with NULL
inventory_clean = inventory_clean.withColumn(
    "reserved_quantity",
    F.when(
        F.col("reserved_quantity") > F.col("available_quantity"),
        None
    ).otherwise(F.col("reserved_quantity"))
)

inventory_clean.select(
    F.count(F.when(F.col("available_quantity").isNull(), 1)).alias("missing_available"),
    F.count(F.when(F.col("reserved_quantity").isNull(), 1)).alias("missing_reserved"),
    F.count(F.when(F.col("last_updated").isNull(), 1)).alias("missing_dates")
).show()

print("Inventory final records:", inventory_clean.count())


# ==========================================
# 4. SHIPMENT DATA CLEANING
# ==========================================

print("\n========== SHIPMENT CLEANING ==========")

print("Rows before cleaning:", shipment_df.count())

shipment_clean = shipment_df.dropDuplicates()

print("Rows after cleaning:", shipment_clean.count())

# Validate expected delivery date
shipment_clean = shipment_clean.withColumn(
    "expected_delivery_date",
    F.when(
        F.col("expected_delivery_date") < F.col("shipment_date"),
        None
    ).otherwise(F.col("expected_delivery_date"))
)

# Validate actual delivery date
shipment_clean = shipment_clean.withColumn(
    "actual_delivery_date",
    F.when(
        F.col("actual_delivery_date") < F.col("shipment_date"),
        None
    ).otherwise(F.col("actual_delivery_date"))
)

# Fill missing shipment status
shipment_clean = shipment_clean.fillna({"shipment_status": "Unknown"})

shipment_clean.select(
    F.count(F.when(F.col("expected_delivery_date").isNull(), 1)).alias("missing_expected_dates"),
    F.count(F.when(F.col("actual_delivery_date").isNull(), 1)).alias("missing_actual_dates"),
    F.count(F.when(F.col("shipment_status").isNull(), 1)).alias("missing_status")
).show()

print("Shipment final records:", shipment_clean.count())


# ==========================================
# 5. SAVE DATA INTO SILVER LAYER
# ==========================================

print("\n========== SAVING SILVER DATA ==========")

cleaned_datasets = {
    "supplier": supplier_clean,
    "procurement": procurement_clean,
    "inventory": inventory_clean,
    "shipment": shipment_clean
}

for name, df in cleaned_datasets.items():

    df.write \
        .mode("overwrite") \
        .parquet(f"{silver_path}{name}")

    print(f"{name} successfully saved to Silver!")


# ==========================================
# 6. FINAL SILVER VALIDATION
# ==========================================

print("\n========== FINAL SILVER VALIDATION ==========")

for name in datasets:

    df = spark.read.parquet(f"{silver_path}{name}")

    print(f"\nDataset: {name}")
    print("Total records:", df.count())
    print("Columns:", len(df.columns))

    df.printSchema()

print("\nAll Silver datasets processed successfully!")

spark.stop()
