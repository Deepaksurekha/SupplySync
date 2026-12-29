
from pyspark.sql import functions as F
from delta.tables import DeltaTable

from src.transformations.spark_session import get_spark_session

spark = get_spark_session()

# ==================================
# 1. READ SILVER SUPPLIER DATA
# ==================================

silver_path = "data/silver/supplier"
delta_path = "data/delta/supplier"

supplier_df = spark.read.parquet(silver_path)

# ==================================
# 2. INITIALIZE DELTA TABLE
# ==================================

if not DeltaTable.isDeltaTable(spark, delta_path):

    supplier_df.write.format("delta").mode("overwrite").save(delta_path)

    print("Supplier Delta table created.")

else:
    print("Supplier Delta table already exists.")

# ==================================
# 3. CREATE SOURCE UPDATE
# ==================================

updates_df = spark.createDataFrame(
    [
        ("SUP00001", "Supplier 1", "Mumbai", 4.5, "Active")
    ],
    [
        "supplier_id",
        "supplier_name",
        "location",
        "supplier_rating",
        "status"
    ]
)

# ==================================
# 4. APPLY SCD TYPE 1
# ==================================

delta_table = DeltaTable.forPath(spark, delta_path)

delta_table.alias("target").merge(
    updates_df.alias("source"),
    "target.supplier_id = source.supplier_id"
).whenMatchedUpdateAll(
).whenNotMatchedInsertAll(
).execute()

print("SCD TYPE 1 COMPLETED")

# ==================================
# 5. VALIDATE UPDATED RECORD
# ==================================

result_df = spark.read.format("delta").load(delta_path)

result_df.filter(
    F.col("supplier_id") == "SUP00001"
).show(truncate=False)

print("Total supplier records:", result_df.count())

spark.stop()
