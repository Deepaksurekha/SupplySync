
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.transformations.spark_session import get_spark_session


def create_dim_supplier(spark):

    # Step 1: Read SCD Type 2 supplier data
    supplier_df = spark.read.format("delta").load(
        "data/delta/supplier_scd2"
    )

    # Step 2: Generate surrogate key
    window_spec = Window.orderBy(
        "supplier_id",
        "effective_start_date"
    )

    dim_supplier = supplier_df.withColumn(
        "supplier_sk",
        F.row_number().over(window_spec)
    )

    # Step 3: Select dimension columns
    dim_supplier = dim_supplier.select(
        "supplier_sk",
        "supplier_id",
        "supplier_name",
        "location",
        "supplier_rating",
        "status",
        "effective_start_date",
        "effective_end_date",
        "is_current"
    )

    # Step 4: Write dimension as Delta table
    output_path = "data/gold/star_schema/dim_supplier"

    (
        dim_supplier.write
        .format("delta")
        .mode("overwrite")
        .save(output_path)
    )

    # Step 5: Validate
    print("Supplier Dimension Created Successfully")

    dim_supplier.show(truncate=False)

    print("Total records:", dim_supplier.count())

    print(
        "Current records:",
        dim_supplier.filter(
            F.col("is_current") == True
        ).count()
    )


if __name__ == "__main__":

    spark = get_spark_session()

    create_dim_supplier(spark)

    spark.stop()
