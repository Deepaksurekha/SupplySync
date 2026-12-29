
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType
from delta.tables import DeltaTable

from src.transformations.spark_session import get_spark_session


# 1. Create Spark session
spark = get_spark_session()

silver_path = "data/silver/procurement"
delta_path = "data/delta/procurement"


# 2. Read Silver procurement data
procurement_df = spark.read.parquet(silver_path)

print("Silver records:", procurement_df.count())


# 3. Add CDC tracking columns
procurement_cdc = (
    procurement_df
    .withColumn("last_updated", F.current_timestamp())
    .withColumn("is_deleted", F.lit(False))
)


# 4. Convert Silver Parquet data into Delta format
if not DeltaTable.isDeltaTable(spark, delta_path):

    procurement_cdc.write \
        .format("delta") \
        .mode("overwrite") \
        .save(delta_path)

    print("Delta procurement table created successfully!")

else:
    print("Delta procurement table already exists.")


# 5. Read and validate Delta table
delta_df = spark.read.format("delta").load(delta_path)

print("Delta records:", delta_df.count())

delta_df.printSchema()

delta_df.show(5, truncate=False)



# ======================================
# 6. CDC INSERT USING DELTA MERGE
# ======================================

from delta.tables import DeltaTable

# New purchase order event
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

# Access existing Delta table
delta_table = DeltaTable.forPath(spark, delta_path)

# Insert only if purchase order does not already exist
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

# Validate inserted record
spark.read.format("delta").load(delta_path).filter(
    F.col("purchase_order_id") == "CDC_PO_001"
).show(truncate=False)

print(
    "Total Delta records:",
    spark.read.format("delta").load(delta_path).count()
)


# ======================================
# 7. CDC UPDATE USING DELTA MERGE
# ======================================

target_po_id = "PO00000218"

# New updated purchase order data
update_data = [
    (
        target_po_id,
        177
    )
]

update_df = spark.createDataFrame(
    update_data,
    ["purchase_order_id", "quantity"]
)

update_df = update_df.withColumn(
    "last_updated",
    F.current_timestamp()
)

# Access Delta table
delta_table = DeltaTable.forPath(spark, delta_path)

# Update matching purchase order
(
    delta_table.alias("target")
    .merge(
        update_df.alias("source"),
        "target.purchase_order_id = source.purchase_order_id"
    )
    .whenMatchedUpdate(
        set={
            "quantity": "source.quantity",
            "last_updated": "source.last_updated"
        }
    )
    .execute()
)

print("\nCDC UPDATE COMPLETED")

# Validate updated record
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

# Create delete event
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

# Access Delta table
delta_table = DeltaTable.forPath(spark, delta_path)

# Mark matching record as deleted
(
    delta_table.alias("target")
    .merge(
        delete_df.alias("source"),
        "target.purchase_order_id = source.purchase_order_id"
    )
    .whenMatchedUpdate(
        set={
            "is_deleted": "true",
            "last_updated": "source.last_updated"
        }
    )
    .execute()
)

print("\nCDC SOFT DELETE COMPLETED")

# Validate deleted record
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

# Read latest Delta table
final_df = spark.read.format("delta").load(delta_path)

# 1. Total records
total_records = final_df.count()

# 2. Active records
active_records = final_df.filter(
    F.col("is_deleted") == False
)

# 3. Deleted records
deleted_records = final_df.filter(
    F.col("is_deleted") == True
)

# 4. Duplicate purchase orders
duplicate_records = (
    final_df
    .groupBy("purchase_order_id")
    .count()
    .filter(F.col("count") > 1)
)

# Print validation results
print("Total records:", total_records)
print("Active records:", active_records.count())
print("Deleted records:", deleted_records.count())
print("Duplicate purchase orders:", duplicate_records.count())

# 5. Validate inserted record
print("\nINSERT VALIDATION")

final_df.filter(
    F.col("purchase_order_id") == "CDC_PO_001"
).show(truncate=False)

# 6. Validate updated and deleted record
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





spark.stop()
