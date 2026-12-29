from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.transformations.spark_session import get_spark_session


def process_scd_type2(spark):

    silver_path = "data/silver/supplier"
    delta_path = "data/delta/supplier_scd2"

    # 1. Read Silver supplier data
    supplier_df = spark.read.parquet(silver_path)

    # 2. Create initial SCD Type 2 table if it does not exist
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

    # 3. Get Delta table
    delta_table = DeltaTable.forPath(spark, delta_path)

    # 4. Correct initial history start date
    delta_table.update(
        condition="effective_start_date = DATE '2026-01-01'",
        set={
            "effective_start_date":
                F.lit("2025-01-01").cast("date")
        }
    )

    print("Supplier history start date updated.")

    # 5. Get actual supplier details
    supplier = (
        supplier_df
        .filter(F.col("supplier_id") == "SUP00001")
        .first()
    )

    # 6. Create updated supplier record
    updates_df = spark.createDataFrame(
        [(
            supplier["supplier_id"],
            supplier["supplier_name"],
            "Mumbai, Maharashtra",
            supplier["supplier_rating"],
            supplier["status"]
        )],
        supplier_df.schema
    )

    # 7. Check current supplier location
    current_df = (
        spark.read.format("delta")
        .load(delta_path)
        .filter(F.col("supplier_id") == "SUP00001")
        .filter(F.col("is_current") == True)
    )

    old_location = current_df.select("location").first()

    if old_location and old_location["location"] != "Mumbai, Maharashtra":

        # 8. Expire old supplier record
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

        # 9. Insert new supplier record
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

        new_record.write.format("delta").mode("append").save(delta_path)

        print("Old supplier record expired.")
        print("New supplier record inserted.")

    else:
        print("No location change detected.")

    # 10. Validation
    result_df = spark.read.format("delta").load(delta_path)

    print("\nSCD TYPE 2 VALIDATION")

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


if __name__ == "__main__":

    spark = get_spark_session()

    process_scd_type2(spark)

    spark.stop()