
from pyspark.sql import SparkSession

# 1. Create Spark Session
spark = SparkSession.builder \
    .appName("SupplySync_DataFrame") \
    .master("local[*]") \
    .getOrCreate()

# 2. Sample supplier data
data = [
    (1, "ABC Suppliers", "Bangalore", 4.5),
    (2, "XYZ Traders", "Mumbai", 3.8),
    (3, "Global Textiles", "Delhi", 4.2)
]

# 3. Define column names
columns = ["supplier_id", "supplier_name", "location", "rating"]

# 4. Create Spark DataFrame
df = spark.createDataFrame(data, columns)

# 5. Display DataFrame
print("\nSupplier Data:")
df.show()

# 6. Display DataFrame structure
print("\nDataFrame Schema:")
df.printSchema()

# 7. Display column names
print("\nColumn Names:")
print(df.columns)

# 8. Count total records
print("\nTotal Records:", df.count())

# 9. Display statistical summary
print("\nStatistical Summary:")
df.describe().show()



# Select supplier name and location
df.select("supplier_name", "location").show()

# Suppliers with rating greater than 4
df.filter(df.rating > 4).show()

# Suppliers from Mumbai
df.where(df.location == "Mumbai").show()

# Rating greater than 4 AND location is Bangalore
df.filter(
    (df.rating > 4) & (df.location == "Bangalore")
).show()

# Rating greater than 4 OR location is Mumbai
df.filter(
    (df.rating > 4) | (df.location == "Mumbai")
).show()


from pyspark.sql.functions import when

df = df.withColumn(
    "supplier_category",
    when(df.rating >= 4, "Good").otherwise("Average")
)

df.show()

df = df.withColumnRenamed("rating", "supplier_rating")

df.show()

df = df.drop("supplier_category")

df.show()



df.orderBy("rating").show()

from pyspark.sql.functions import asc

df.orderBy(asc("rating")).show()

from pyspark.sql.functions import desc

df.orderBy(desc("rating")).show()

df.distinct().show()

df.dropDuplicates(["location"]).show()


from pyspark.sql.functions import sum, avg, count, max, min

df.groupBy("location").count().show()

df.select(sum("supplier_rating")).show()

df.select(avg("supplier_rating")).show()

df.select(count("supplier_id")).show()

df.select(max("supplier_rating")).show()

df.select(min("supplier_rating")).show()

df.groupBy("location").agg(
    count("supplier_id").alias("total_suppliers"),
    avg("supplier_rating").alias("average_rating"),
    max("supplier_rating").alias("highest_rating"),
    min("supplier_rating").alias("lowest_rating")
).show()




# 10. Stop Spark (always at the end)
spark.stop()