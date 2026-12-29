
from pyspark.sql import functions as F
from src.transformations.spark_session import get_spark_session


def create_fact_shipment(spark):

    # Read Silver shipment data
    shipment = spark.read.parquet("data/silver/shipment")

    # Read dimension tables
    dim_warehouse = spark.read.format("delta").load(
        "data/gold/star_schema/dim_warehouse"
    )

    # Generate date keys
    shipment = (
        shipment
        .withColumn(
            "shipment_date_key",
            F.date_format("shipment_date", "yyyyMMdd").cast("int")
        )
        .withColumn(
            "expected_delivery_date_key",
            F.date_format("expected_delivery_date", "yyyyMMdd").cast("int")
        )
        .withColumn(
            "actual_delivery_date_key",
            F.date_format("actual_delivery_date", "yyyyMMdd").cast("int")
        )
    )

    # Join warehouse dimension
    fact = shipment.join(
        dim_warehouse.select("warehouse_id", "warehouse_sk"),
        on="warehouse_id",
        how="left"
    )

    # Calculate delivery metrics
    fact = (
        fact
        .withColumn(
            "delivery_days",
            F.when(
                F.col("actual_delivery_date").isNotNull(),
                F.datediff(
                    F.col("actual_delivery_date"),
                    F.col("shipment_date")
                )
            )
        )
        .withColumn(
            "delay_days",
            F.when(
                F.col("actual_delivery_date").isNotNull()
                & F.col("expected_delivery_date").isNotNull(),
                F.greatest(
                    F.datediff(
                        F.col("actual_delivery_date"),
                        F.col("expected_delivery_date")
                    ),
                    F.lit(0)
                )
            )
        )
    )

    # Select final fact columns
    fact = fact.select(
        "shipment_id",
        "purchase_order_id",
        "warehouse_sk",
        "shipment_date_key",
        "expected_delivery_date_key",
        "actual_delivery_date_key",
        "shipment_status",
        "delivery_days",
        "delay_days"
    )

    # Save as Delta table
    output_path = "data/gold/star_schema/fact_shipment"

    fact.write.format("delta").mode("overwrite").save(output_path)

    # Validation
    print("Fact Shipment Created Successfully")
    print("Total records:", fact.count())
    print(
        "Distinct shipment IDs:",
        fact.select("shipment_id").distinct().count()
    )

    fact.show(10, truncate=False)


if __name__ == "__main__":

    spark = get_spark_session()

    create_fact_shipment(spark)

    spark.stop()
