
from pyspark.sql import functions as F
from src.transformations.spark_session import get_spark_session


def create_supplier_performance(spark):

    supplier_df = spark.read.parquet("data/silver/supplier")
    procurement_df = spark.read.parquet("data/silver/procurement")

    joined_df = supplier_df.join(
        procurement_df,
        on="supplier_id",
        how="left"
    )

    supplier_performance_df = joined_df.groupBy(
        "supplier_id",
        "supplier_name",
        "location",
        "supplier_rating",
        "status"
    ).agg(
        F.countDistinct("purchase_order_id").alias("total_purchase_orders"),
        F.sum("quantity").alias("total_quantity"),
        F.sum("total_cost").alias("total_procurement_cost")
    )

    supplier_performance_df.write \
        .format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .save("data/gold/supplier_performance")

    print("Supplier Performance Gold dataset created.")
    supplier_performance_df.show(10, truncate=False)
    print("Total suppliers:", supplier_performance_df.count())


def create_procurement_summary(spark):

    procurement_df = spark.read.parquet("data/silver/procurement")

    procurement_summary_df = procurement_df.agg(
        F.countDistinct("purchase_order_id").alias("total_purchase_orders"),
        F.sum("quantity").alias("total_quantity"),
        F.sum("total_cost").alias("total_procurement_cost"),
        F.avg("total_cost").alias("average_order_cost")
    )

    procurement_summary_df.write \
        .format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .save("data/gold/procurement_summary")

    print("Procurement Summary Gold dataset created.")
    procurement_summary_df.show(truncate=False)


def create_inventory_summary(spark):

    inventory_df = spark.read.parquet("data/silver/inventory")

    inventory_summary_df = inventory_df.agg(
        F.countDistinct("inventory_id").alias("total_inventory_records"),
        F.sum("available_quantity").alias("total_available_quantity"),
        F.sum("reserved_quantity").alias("total_reserved_quantity"),
        F.sum(
            F.when(F.col("available_quantity") < 50, 1).otherwise(0)
        ).alias("low_stock_records"),
        F.countDistinct("warehouse_id").alias("total_warehouses")
    )

    inventory_summary_df.write \
        .format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .save("data/gold/inventory_summary")

    print("Inventory Summary Gold dataset created.")
    inventory_summary_df.show(truncate=False)


def create_shipment_performance(spark):

    shipment_df = spark.read.parquet("data/silver/shipment")

    shipment_performance_df = shipment_df.agg(

        F.countDistinct("shipment_id").alias("total_shipments"),

        # Delivered shipments
        F.countDistinct(
            F.when(
                F.col("actual_delivery_date").isNotNull(),
                F.col("shipment_id")
            )
        ).alias("delivered_shipments"),

        # Delivered after expected date
        F.countDistinct(
            F.when(
                F.col("actual_delivery_date").isNotNull() &
                F.col("expected_delivery_date").isNotNull() &
                (F.col("actual_delivery_date") >
                 F.col("expected_delivery_date")),
                F.col("shipment_id")
            )
        ).alias("delayed_shipments"),

        # Delivered on or before expected date
        F.countDistinct(
            F.when(
                F.col("actual_delivery_date").isNotNull() &
                F.col("expected_delivery_date").isNotNull() &
                (F.col("actual_delivery_date") <=
                 F.col("expected_delivery_date")),
                F.col("shipment_id")
            )
        ).alias("on_time_shipments"),

        # Delivered without expected date
        F.countDistinct(
            F.when(
                F.col("actual_delivery_date").isNotNull() &
                F.col("expected_delivery_date").isNull(),
                F.col("shipment_id")
            )
        ).alias("delivered_without_expected_date"),

        # Average delivery duration
        F.avg(
            F.datediff(
                F.col("actual_delivery_date"),
                F.col("shipment_date")
            )
        ).alias("average_delivery_days")
    )

    # On-time delivery percentage
    shipment_performance_df = shipment_performance_df.withColumn(
        "on_time_delivery_percentage",
        F.round(
            F.when(
                F.col("delivered_shipments") > 0,
                F.col("on_time_shipments") /
                F.col("delivered_shipments") * 100
            ).otherwise(0),
            2
        )
    )

    # Save Gold Delta table with updated schema
    shipment_performance_df.write \
        .format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .save("data/gold/shipment_performance")

    print("Shipment Performance Gold dataset created.")
    shipment_performance_df.show(truncate=False)

    # Shipment reconciliation validation
    result = shipment_performance_df.first()

    classified_shipments = (
        result["delayed_shipments"]
        + result["on_time_shipments"]
        + result["delivered_without_expected_date"]
    )

    print("\n========== SHIPMENT VALIDATION ==========")
    print("Total shipments:", result["total_shipments"])
    print("Delivered shipments:", result["delivered_shipments"])
    print("Delayed shipments:", result["delayed_shipments"])
    print("On-time shipments:", result["on_time_shipments"])
    print(
        "Delivered without expected date:",
        result["delivered_without_expected_date"]
    )
    print("Classified delivered shipments:", classified_shipments)

    if classified_shipments == result["delivered_shipments"]:
        print("Validation PASSED.")
    else:
        raise ValueError("Shipment classification validation FAILED.")


if __name__ == "__main__":

    spark = get_spark_session()

    try:
        create_supplier_performance(spark)
        create_procurement_summary(spark)
        create_inventory_summary(spark)
        create_shipment_performance(spark)

    finally:
        spark.stop()
