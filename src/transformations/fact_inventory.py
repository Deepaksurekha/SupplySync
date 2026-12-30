from pyspark.sql import functions as F

from src.transformations.spark_session import get_spark_session


def create_fact_inventory(spark):

    # Read Silver inventory data
    inventory = spark.read.parquet("data/silver/inventory")

    # Read dimension tables
    dim_product = spark.read.format("delta").load(
        "data/gold/star_schema/dim_product"
    )

    dim_warehouse = spark.read.format("delta").load(
        "data/gold/star_schema/dim_warehouse"
    )

    dim_date = spark.read.format("delta").load(
        "data/gold/star_schema/dim_date"
    )

    # Generate date key from last_updated
    inventory = inventory.withColumn(
        "last_updated_date_key",
        F.date_format("last_updated", "yyyyMMdd").cast("int")
    )

    # Join inventory with product dimension
    fact = inventory.join(
        dim_product.select("product_id", "product_sk"),
        on="product_id",
        how="left"
    )

    # Join inventory with warehouse dimension
    fact = fact.join(
        dim_warehouse.select("warehouse_id", "warehouse_sk"),
        on="warehouse_id",
        how="left"
    )

    # Join inventory with date dimension
    fact = fact.join(
        dim_date.select(
            F.col("date_key").alias("dim_date_key")
        ),
        fact.last_updated_date_key == F.col("dim_date_key"),
        how="left"
    )

    # Select final fact table columns
    fact = fact.select(
        "inventory_id",
        "product_sk",
        "warehouse_sk",
        "last_updated_date_key",
        "available_quantity",
        "reserved_quantity"
    )

    # Write fact table as Delta
    output_path = "data/gold/star_schema/fact_inventory"

    fact.write.format("delta").mode("overwrite").save(output_path)

    # Validation
    print("Fact Inventory Created Successfully")
    print("Total records:", fact.count())

    print(
        "Distinct inventory IDs:",
        fact.select("inventory_id").distinct().count()
    )

    fact.show(10, truncate=False)


if __name__ == "__main__":

    spark = get_spark_session()

    create_fact_inventory(spark)

    spark.stop()
