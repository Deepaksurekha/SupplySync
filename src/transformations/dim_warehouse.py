
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.transformations.spark_session import get_spark_session


def create_dim_warehouse(spark):

    # Read Silver datasets
    inventory_df = spark.read.parquet("data/silver/inventory")
    shipment_df = spark.read.parquet("data/silver/shipment")

    # Collect warehouse IDs from both datasets
    warehouse_df = (
        inventory_df.select("warehouse_id")
        .union(shipment_df.select("warehouse_id"))
    )

    # Remove nulls and duplicates
    warehouse_df = (
        warehouse_df
        .filter(F.col("warehouse_id").isNotNull())
        .distinct()
    )

    # Generate surrogate key
    window_spec = Window.orderBy("warehouse_id")

    dim_warehouse = warehouse_df.withColumn(
        "warehouse_sk",
        F.row_number().over(window_spec)
    )

    # Select final columns
    dim_warehouse = dim_warehouse.select(
        "warehouse_sk",
        "warehouse_id"
    )

    # Save as Delta
    output_path = "data/gold/star_schema/dim_warehouse"

    (
        dim_warehouse.write
        .format("delta")
        .mode("overwrite")
        .save(output_path)
    )

    # Validation
    print("Warehouse Dimension Created Successfully")
    print("Total warehouses:", dim_warehouse.count())

    dim_warehouse.show(truncate=False)


if __name__ == "__main__":

    spark = get_spark_session()

    create_dim_warehouse(spark)

    spark.stop()