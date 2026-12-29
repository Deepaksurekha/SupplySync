
from pyspark.sql import functions as F

from src.transformations.spark_session import get_spark_session


def create_dim_date(spark):

    # Define date range
    start_date = "2025-01-01"
    end_date = "2027-12-31"

    # Generate calendar dates
    dim_date = spark.sql(f"""
        SELECT explode(
            sequence(
                to_date('{start_date}'),
                to_date('{end_date}'),
                interval 1 day
            )
        ) AS full_date
    """)

    # Generate date attributes
    dim_date = (
        dim_date
        .withColumn(
            "date_key",
            F.date_format("full_date", "yyyyMMdd").cast("int")
        )
        .withColumn("day", F.dayofmonth("full_date"))
        .withColumn("month", F.month("full_date"))
        .withColumn("month_name", F.date_format("full_date", "MMMM"))
        .withColumn("quarter", F.quarter("full_date"))
        .withColumn("year", F.year("full_date"))
    )

    # Select final columns
    dim_date = dim_date.select(
        "date_key",
        "full_date",
        "day",
        "month",
        "month_name",
        "quarter",
        "year"
    )

    # Save as Delta table
    output_path = "data/gold/star_schema/dim_date"

    (
        dim_date.write
        .format("delta")
        .mode("overwrite")
        .save(output_path)
    )

    # Validation
    print("Date Dimension Created Successfully")
    print("Total dates:", dim_date.count())

    dim_date.show(10, truncate=False)


if __name__ == "__main__":

    spark = get_spark_session()

    create_dim_date(spark)

    spark.stop()
