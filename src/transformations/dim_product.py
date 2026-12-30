
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.transformations.spark_session import get_spark_session


def create_dim_product(spark):

    # Read Silver datasets
    inventory_df = spark.read.parquet("data/silver/inventory")
    procurement_df = spark.read.parquet("data/silver/procurement")

    # Get product IDs from both datasets
    product_df = (
        inventory_df.select("product_id")
        .union(
            procurement_df.select("product_id")
        )
    )

    # Remove duplicates and null values
    dim_product = (
        product_df
        .filter(F.col("product_id").isNotNull())
        .distinct()
    )

    # Generate surrogate key
    dim_product = dim_product.withColumn(
        "product_sk",
        F.row_number().over(
            Window.orderBy("product_id")
        )
    )

    # Select final columns
    dim_product = dim_product.select(
        "product_sk",
        "product_id"
    )

    # Save as Delta table
    output_path = "data/gold/star_schema/dim_product"

    (
        dim_product.write
        .format("delta")
        .mode("overwrite")
        .save(output_path)
    )

    # Validation
    print("Product Dimension Created Successfully")
    print("Total products:", dim_product.count())
    dim_product.show(10, truncate=False)


if __name__ == "__main__":

    spark = get_spark_session()

    create_dim_product(spark)

    spark.stop()