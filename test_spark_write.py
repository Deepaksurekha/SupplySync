from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("HadoopWriteTest") \
    .master("local[2]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

data = [(1, "Deepak"), (2, "SupplySync")]
df = spark.createDataFrame(data, ["id", "name"])

df.write.mode("overwrite").csv("data/test_output", header=True)

print("Spark CSV write successful!")

spark.stop()