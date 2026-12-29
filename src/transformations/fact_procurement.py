
from pyspark.sql import functions as F

from src.transformations.spark_session import get_spark_session


def create_fact_procurement(spark):

    # Step 1: Read Silver procurement data
    procurement_df = spark.read.parquet(
        "data/silver/procurement"
    )

    # Step 2: Read dimension tables
    supplier_dim = spark.read.format("delta").load(
        "data/gold/star_schema/dim_supplier"
    )

    product_dim = spark.read.format("delta").load(
        "data/gold/star_schema/dim_product"
    )

    date_dim = spark.read.format("delta").load(
        "data/gold/star_schema/dim_date"
    )

    # Step 3: Join procurement with SCD Type 2 supplier dimension
    # End date is exclusive to avoid matching two supplier versions
    supplier_join = (
        procurement_df.alias("p")
        .join(
            supplier_dim.alias("s"),
            (
                (F.col("p.supplier_id") == F.col("s.supplier_id"))
                & (F.col("p.purchase_date") >= F.col("s.effective_start_date"))
                & (
                    F.col("s.effective_end_date").isNull()
                    | (
                        F.col("p.purchase_date")
                        < F.col("s.effective_end_date")
                    )
                )
            ),
            "left"
        )
    )

    # Step 4: Join product dimension
    product_join = supplier_join.join(
        product_dim.alias("d"),
        F.col("p.product_id") == F.col("d.product_id"),
        "left"
    )

    # Step 5: Generate purchase date key
    product_join = product_join.withColumn(
        "purchase_date_key",
        F.date_format(
            F.col("p.purchase_date"),
            "yyyyMMdd"
        ).cast("int")
    )

    # Step 6: Join date dimension
    date_join = product_join.join(
        date_dim.alias("dt"),
        F.col("purchase_date_key") == F.col("dt.date_key"),
        "left"
    )

    # Step 7: Select fact table columns
    fact_procurement = date_join.select(
        F.col("p.purchase_order_id"),
        F.col("s.supplier_sk"),
        F.col("d.product_sk"),
        F.col("dt.date_key").alias("purchase_date_key"),
        F.col("p.quantity"),
        F.col("p.total_cost")
    )

    # Step 8: Save as Delta table
    output_path = "data/gold/star_schema/fact_procurement"

    (
        fact_procurement.write
        .format("delta")
        .mode("overwrite")
        .save(output_path)
    )

    # Step 9: Validation
    print("Fact Procurement Created Successfully")

    print("Total records:", fact_procurement.count())

    print(
        "Distinct purchase orders:",
        fact_procurement.select("purchase_order_id").distinct().count()
    )

    fact_procurement.show(10, truncate=False)


if __name__ == "__main__":

    spark = get_spark_session()

    create_fact_procurement(spark)

    spark.stop()
