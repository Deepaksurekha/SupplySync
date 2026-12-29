from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip


def get_spark_session():

    builder = (
        SparkSession.builder
        .appName("SupplySync")
        .master("local[2]")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.shuffle.partitions", "4")
    )

    # Download and register Delta Lake JVM libraries
    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    return spark