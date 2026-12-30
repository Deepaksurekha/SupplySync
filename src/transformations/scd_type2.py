from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.transformations.spark_session import get_spark_session


def process_scd_type2(spark):

    silver_path = "data/silver/supplier"
    delta_path = "data/delta/supplier_scd2"

    # ======================================
    # 1. READ SILVER SUPPLIER DATA
    # ======================================

    supplier_df = spark.read.parquet(silver_path)

    # ======================================
    # 2. CREATE INITIAL SCD TYPE 2 TABLE
    # ======================================

    if not DeltaTable.isDeltaTable(spark, delta_path):

        initial_df = (
            supplier_df
            .withColumn(
                "effective_start_date",
                F.lit("2025-01-01").cast("date")
            )
            .withColumn(
                "effective_end_date",
                F.lit(None).cast("date")
            )
            .withColumn("is_current", F.lit(True))
        )

        initial_df.write.format("delta").save(delta_path)

        print("Initial SCD Type 2 table created.")

    else:
        print("SCD Type 2 table already exists.")

    # ======================================
    # 3. GET DELTA TABLE
    # ======================================

    delta_table = DeltaTable.forPath(spark, delta_path)

    # ======================================
    # 4. CORRECT INITIAL HISTORY START DATE
    # ======================================

    delta_table.update(
        condition="effective_start_date = DATE '2026-01-01'",
        set={
            "effective_start_date":
                F.lit("2025-01-01").cast("date")
        }
    )

    print("Supplier history start date checked.")

    # ======================================
    # 5. GET SUPPLIER DETAILS
    # ======================================

    supplier = (
        supplier_df
        .filter(F.col("supplier_id") == "SUP00001")
        .first()
    )

    if supplier is None:
        raise ValueError("SUP00001 not found in Silver supplier data.")

    # ======================================
    # 6. CREATE UPDATED SUPPLIER RECORD
    # ======================================

    updates_df = spark.createDataFrame(
        [
            (
                supplier["supplier_id"],
                supplier["supplier_name"],
                "Mumbai, Maharashtra",
                supplier["supplier_rating"],
                supplier["status"]
            )
        ],
        supplier_df.schema
    )

    # ======================================
    # 7. CHECK CURRENT SUPPLIER LOCATION
    # ======================================

    current_df = (
        spark.read.format("delta")
        .load(delta_path)
        .filter(F.col("supplier_id") == "SUP00001")
        .filter(F.col("is_current") == True)
    )

    current_count = current_df.count()

    if current_count != 1:
        raise ValueError(
            f"Expected exactly one current record for SUP00001, "
            f"found {current_count}."
        )

    old_location = current_df.select("location").first()["location"]

    if old_location != "Mumbai, Maharashtra":

        # ======================================
        # 8. EXPIRE OLD SUPPLIER RECORD
        # ======================================

        delta_table.update(
            condition=(
                "supplier_id = 'SUP00001' AND is_current = true"
            ),
            set={
                "effective_end_date":
                    F.lit("2026-12-29").cast("date"),
                "is_current": F.lit(False)
            }
        )

        # ======================================
        # 9. INSERT NEW SUPPLIER RECORD
        # ======================================

        new_record = (
            updates_df
            .withColumn(
                "effective_start_date",
                F.lit("2026-12-29").cast("date")
            )
            .withColumn(
                "effective_end_date",
                F.lit(None).cast("date")
            )
            .withColumn("is_current", F.lit(True))
        )

        new_record.write \
            .format("delta") \
            .mode("append") \
            .save(delta_path)

        print("Old supplier record expired.")
        print("New supplier record inserted.")

    else:
        print("No location change detected.")
        print("Existing current record retained.")

    # ======================================
    # 10. FINAL VALIDATION
    # ======================================

    result_df = spark.read.format("delta").load(delta_path)

    print("\n========== SCD TYPE 2 VALIDATION ==========")

    result_df.filter(
        F.col("supplier_id") == "SUP00001"
    ).orderBy("effective_start_date").show(truncate=False)

    print("Total records:", result_df.count())

    print(
        "Current records:",
        result_df.filter(F.col("is_current") == True).count()
    )

    print(
        "Historical records:",
        result_df.filter(F.col("is_current") == False).count()
    )

    # Validate current-record uniqueness
    duplicate_current = (
        result_df
        .filter(F.col("is_current") == True)
        .groupBy("supplier_id")
        .count()
        .filter(F.col("count") > 1)
    )

    print(
        "Suppliers with multiple current records:",
        duplicate_current.count()
    )


# ======================================
# 11. MAIN EXECUTION
# ======================================

if __name__ == "__main__":

    spark = get_spark_session()

    try:
        process_scd_type2(spark)

    finally:
        spark.stop()
