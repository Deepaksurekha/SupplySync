
from pyspark.sql import functions as F
from delta.tables import DeltaTable

from src.transformations.spark_session import get_spark_session


# ======================================
# 1. CREATE SPARK SESSION
# ======================================

spark = get_spark_session()

silver_path = "data/silver/procurement"
delta_path = "data/delta/procurement"


# ======================================
# 2. READ SILVER PROCUREMENT DATA
# ======================================

procurement_df = spark.read.parquet(silver_path)

print("Silver records:", procurement_df.count())


# ======================================
# 3. ADD CDC TRACKING COLUMNS
# ======================================

procurement_cdc = (
    procurement_df
    .withColumn("last_updated", F.current_timestamp())
    .withColumn("is_deleted", F.lit(False))
)


# ======================================
# 4. CREATE DELTA TABLE IF NOT EXISTS
# ======================================

if not DeltaTable.isDeltaTable(spark, delta_path):

    procurement_cdc.write \
        .format("delta") \
        .mode("overwrite") \
        .save(delta_path)

    print("Delta procurement table created successfully!")

else:
    print("Delta procurement table already exists.")


# ======================================
# 5. READ AND VALIDATE DELTA TABLE
# ======================================

delta_df = spark.read.format("delta").load(delta_path)

print("Delta records:", delta_df.count())

delta_df.printSchema()
delta_df.show(5, truncate=False)


# ======================================
# 6. CDC INSERT USING DELTA MERGE
# ======================================

insert_data = [
    (
        "CDC_PO_001",
        "SUP00001",
        "PRD000001",
        50,
        "2026-12-28",
        25000.0
    )
]

insert_columns = [
    "purchase_order_id",
    "supplier_id",
    "product_id",
    "quantity",
    "purchase_date",
    "total_cost"
]

insert_df = spark.createDataFrame(
    insert_data,
    insert_columns
)

insert_df = (
    insert_df
    .withColumn("purchase_date", F.to_date("purchase_date"))
    .withColumn("last_updated", F.current_timestamp())
    .withColumn("is_deleted", F.lit(False))
)

delta_table = DeltaTable.forPath(spark, delta_path)

(
    delta_table.alias("target")
    .merge(
        insert_df.alias("source"),
        "target.purchase_order_id = source.purchase_order_id"
    )
    .whenNotMatchedInsertAll()
    .execute()
)

print("\nCDC INSERT COMPLETED")

spark.read.format("delta").load(delta_path).filter(
    F.col("purchase_order_id") == "CDC_PO_001"
).show(truncate=False)


# ======================================
# 7. CDC UPDATE USING DELTA MERGE
# ======================================

target_po_id = "PO00000218"

update_data = [
    (target_po_id, 177)
]

update_df = spark.createDataFrame(
    update_data,
    ["purchase_order_id", "quantity"]
)

update_df = update_df.withColumn(
    "last_updated",
    F.current_timestamp()
)

delta_table = DeltaTable.forPath(spark, delta_path)

(
    delta_table.alias("target")
    .merge(
        update_df.alias("source"),
        "target.purchase_order_id = source.purchase_order_id"
    )
    .whenMatchedUpdate(
        condition="target.quantity <> source.quantity",
        set={
            "quantity": "source.quantity",
            "last_updated": "source.last_updated"
        }
    )
    .execute()
)

print("\nCDC UPDATE COMPLETED")

spark.read.format("delta").load(delta_path).filter(
    F.col("purchase_order_id") == target_po_id
).select(
    "purchase_order_id",
    "quantity",
    "last_updated"
).show(truncate=False)


# ======================================
# 8. CDC SOFT DELETE USING DELTA MERGE
# ======================================

delete_po_id = "PO00000218"

delete_data = [
    (delete_po_id,)
]

delete_df = spark.createDataFrame(
    delete_data,
    ["purchase_order_id"]
)

delete_df = delete_df.withColumn(
    "last_updated",
    F.current_timestamp()
)

delta_table = DeltaTable.forPath(spark, delta_path)

(
    delta_table.alias("target")
    .merge(
        delete_df.alias("source"),
        "target.purchase_order_id = source.purchase_order_id"
    )
    .whenMatchedUpdate(
        condition="target.is_deleted = false",
        set={
            "is_deleted": "true",
            "last_updated": "source.last_updated"
        }
    )
    .execute()
)

print("\nCDC SOFT DELETE COMPLETED")

spark.read.format("delta").load(delta_path).filter(
    F.col("purchase_order_id") == delete_po_id
).select(
    "purchase_order_id",
    "quantity",
    "is_deleted",
    "last_updated"
).show(truncate=False)


# ======================================
# 9. FINAL CDC VALIDATION
# ======================================

print("\n========== FINAL CDC VALIDATION ==========")

final_df = spark.read.format("delta").load(delta_path)

total_records = final_df.count()

active_records = final_df.filter(
    F.col("is_deleted") == False
)

deleted_records = final_df.filter(
    F.col("is_deleted") == True
)

duplicate_records = (
    final_df
    .groupBy("purchase_order_id")
    .count()
    .filter(F.col("count") > 1)
)

print("Total records:", total_records)
print("Active records:", active_records.count())
print("Deleted records:", deleted_records.count())
print("Duplicate purchase orders:", duplicate_records.count())


print("\nINSERT VALIDATION")

final_df.filter(
    F.col("purchase_order_id") == "CDC_PO_001"
).show(truncate=False)


print("\nUPDATE AND DELETE VALIDATION")

final_df.filter(
    F.col("purchase_order_id") == "PO00000218"
).show(truncate=False)


# ======================================
# 10. DELTA TABLE HISTORY
# ======================================

print("\nDELTA TABLE HISTORY")

delta_table = DeltaTable.forPath(spark, delta_path)

delta_table.history().select(
    "version",
    "timestamp",
    "operation"
).show(truncate=False)


# ======================================
# 11. STOP SPARK SESSION
# ======================================

spark.stop()

print("\nCDC PROCESSING COMPLETED SUCCESSFULLY!")
