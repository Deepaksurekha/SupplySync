
from pyspark.sql import SparkSession

# 1. Create Spark Session
spark = SparkSession.builder \
    .appName("SupplySync_DataFrame") \
    .master("local[2]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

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


# Step 44 - Handling Missing Values

data_with_nulls = [
    (1, "ABC Suppliers", "Bangalore", 4.5),
    (2, "XYZ Traders", None, 3.8),
    (3, "Global Textiles", "Delhi", None),
    (4, "Prime Traders", None, None)
]

columns = ["supplier_id", "supplier_name", "location", "rating"]

null_df = spark.createDataFrame(data_with_nulls, columns)

print("\nData containing missing values:")
null_df.show()

# Identify rows with missing location
null_df.filter(
    null_df.location.isNull()
).show()

# Identify rows with non-missing locations
null_df.filter(
    null_df.location.isNotNull()
).show()

# Remove rows containing NULL values
clean_df = null_df.dropna()

print("\nAfter removing NULL values:")
clean_df.show()


# Replace missing values
filled_df = null_df.fillna({
    "location": "Unknown",
    "rating": 0.0
})

print("\nAfter filling NULL values:")
filled_df.show()

# Step 45 - Handling Duplicates

duplicate_data = [
    (1, "ABC Suppliers", "Bangalore", 4.5),
    (2, "XYZ Traders", "Mumbai", 3.8),
    (3, "Global Textiles", "Delhi", 4.2),
    (1, "ABC Suppliers", "Bangalore", 4.5),
    (2, "XYZ Traders", "Mumbai", 3.8)
]

duplicate_columns = [
    "supplier_id", "supplier_name", "location", "rating"
]

duplicate_df = spark.createDataFrame(
    duplicate_data, duplicate_columns
)

print("\nData containing duplicates:")
duplicate_df.show()

print("Total records:", duplicate_df.count())


# Step 46 - Remove exact duplicate rows

distinct_df = duplicate_df.distinct()

print("\nAfter removing duplicates using distinct():")
distinct_df.show()

print("Records before removing duplicates:", duplicate_df.count())
print("Records after removing duplicates:", distinct_df.count())


# Step 47 - Remove duplicates based on supplier_id

key_deduplicated_df = duplicate_df.dropDuplicates(["supplier_id"])

print("\nAfter removing duplicates based on supplier_id:")
key_deduplicated_df.show()

print("Records after key-based deduplication:", key_deduplicated_df.count())


# Step 48 - PySpark Joins

procurement_data = [
    (101, 1, 50000),
    (102, 2, 75000),
    (103, 3, 60000),
    (104, 1, 30000)
]

procurement_columns = [
    "purchase_order_id", "supplier_id", "total_cost"
]

procurement_df = spark.createDataFrame(
    procurement_data, procurement_columns
)

print("\nProcurement Data:")
procurement_df.show()

print("\nInner Join:")
df.join(
    procurement_df,
    on="supplier_id",
    how="inner"
).show()

# Step 49 - Left Join

left_join_df = df.join(
    procurement_df,
    on="supplier_id",
    how="left"
)

print("\nLeft Join:")
left_join_df.show()


# Step 50 - Right Join

right_join_df = df.join(
    procurement_df,
    on="supplier_id",
    how="right"
)

print("\nRight Join:")
right_join_df.show()


# Step 51 - Full Outer Join

full_join_df = df.join(
    procurement_df,
    on="supplier_id",
    how="full"
)

print("\nFull Outer Join:")
full_join_df.show()


# Step 52 - Left Anti Join

left_anti_df = df.join(
    procurement_df,
    on="supplier_id",
    how="left_anti"
)

print("\nLeft Anti Join:")
left_anti_df.show()


# Step 53 - Left Semi Join

left_semi_df = df.join(
    procurement_df,
    on="supplier_id",
    how="left_semi"
)

print("\nLeft Semi Join:")
left_semi_df.show()


# Step 54 - Union and UnionByName

batch1_data = [
    (101, 1, 50000),
    (102, 2, 75000)
]

batch2_data = [
    (103, 3, 60000),
    (104, 1, 30000)
]

columns = ["purchase_order_id", "supplier_id", "total_cost"]

batch1_df = spark.createDataFrame(batch1_data, columns)
batch2_df = spark.createDataFrame(batch2_data, columns)

# Union
union_df = batch1_df.union(batch2_df)

print("\nUnion Result:")
union_df.show()

print("Total records:", union_df.count())


# Step 55 - UnionByName

batch3_data = [
    (50000, 101, 1),
    (75000, 102, 2)
]

reversed_columns = ["total_cost", "purchase_order_id", "supplier_id"]

batch3_df = spark.createDataFrame(batch3_data, reversed_columns)

union_by_name_df = batch1_df.unionByName(batch3_df)

print("\nUnionByName Result:")
union_by_name_df.show()

# Step 56 - String Functions

from pyspark.sql.functions import (
    upper, lower, initcap, trim,
    length, concat, lit, substring
)

# Convert supplier names to uppercase
print("\nUppercase:")
df.select(upper("supplier_name")).show()

# Convert supplier names to lowercase
print("\nLowercase:")
df.select(lower("supplier_name")).show()

# Capitalise first letter of each word
print("\nInitcap:")
df.select(initcap("supplier_name")).show()

# Find length of supplier names
print("\nString Length:")
df.select(
    "supplier_name",
    length("supplier_name").alias("name_length")
).show()

# Combine supplier name and location
print("\nConcat:")
df.select(
    concat(
        "supplier_name",
        lit(" - "),
        "location"
    ).alias("supplier_details")
).show()

# Extract first 3 characters
print("\nSubstring:")
df.select(
    "supplier_name",
    substring("supplier_name", 1, 3).alias("short_name")
).show()

# Remove leading and trailing spaces
print("\nTrim:")
df.select(trim("supplier_name")).show()







# ==========================================
# STEP 57 - DATE AND TIMESTAMP FUNCTIONS
# ==========================================

from pyspark.sql.functions import (
    to_date, current_date, current_timestamp,
    datediff, date_add, date_sub,
    year, month, dayofmonth, date_format,
    col, when, upper, lower, initcap, trim,
    length, concat, lit,
    row_number, rank, dense_rank,
    lag, lead, sum as spark_sum
)

date_data = [
    (101, "2026-12-01", "2026-12-05"),
    (102, "2026-12-10", "2026-12-15"),
    (103, "2026-12-15", "2026-12-20")
]

date_columns = ["purchase_order_id", "purchase_date", "delivery_date"]

date_df = spark.createDataFrame(date_data, date_columns)

date_df = date_df.withColumn(
    "purchase_date", to_date("purchase_date")
).withColumn(
    "delivery_date", to_date("delivery_date")
)

print("\nSTEP 57 - DATE FUNCTIONS")

date_df.withColumn(
    "delivery_days",
    datediff("delivery_date", "purchase_date")
).show()

date_df.select(
    "purchase_date",
    year("purchase_date").alias("year"),
    month("purchase_date").alias("month"),
    dayofmonth("purchase_date").alias("day"),
    date_format("purchase_date", "dd-MM-yyyy").alias("formatted_date")
).show()

date_df.select(current_date(), current_timestamp()).show()

date_df.withColumn(
    "next_date", date_add("purchase_date", 5)
).withColumn(
    "previous_date", date_sub("purchase_date", 5)
).show()


# ==========================================
# STEP 58 - WINDOW FUNCTIONS
# ==========================================

from pyspark.sql.window import Window

window_data = [
    (101, 1, 50000),
    (102, 2, 75000),
    (103, 3, 60000),
    (104, 1, 30000),
    (105, 2, 90000)
]

window_columns = ["purchase_order_id", "supplier_id", "total_cost"]

window_df = spark.createDataFrame(window_data, window_columns)

window_spec = Window.orderBy("total_cost")

print("\nSTEP 58 - ROW NUMBER")

window_df.withColumn(
    "row_number", row_number().over(window_spec)
).show()

print("\nRANK")

window_df.withColumn(
    "rank", rank().over(window_spec)
).show()

print("\nDENSE RANK")

window_df.withColumn(
    "dense_rank", dense_rank().over(window_spec)
).show()

print("\nLAG")

window_df.withColumn(
    "previous_cost", lag("total_cost", 1).over(window_spec)
).show()

print("\nLEAD")

window_df.withColumn(
    "next_cost", lead("total_cost", 1).over(window_spec)
).show()

running_window = (
    Window.orderBy("purchase_order_id")
    .rowsBetween(Window.unboundedPreceding, Window.currentRow)
)

print("\nRUNNING TOTAL")

window_df.withColumn(
    "running_total",
    spark_sum("total_cost").over(running_window)
).show()

print("\nSUPPLIER-WISE RANKING")

supplier_window = Window.partitionBy("supplier_id").orderBy(
    col("total_cost").desc()
)

window_df.withColumn(
    "supplier_rank", dense_rank().over(supplier_window)
).show()


# ==========================================
# STEP 59 - CONDITIONAL TRANSFORMATIONS
# ==========================================

print("\nSTEP 59 - SUPPLIER CATEGORIES")

supplier_category_df = df.withColumn(
    "supplier_category",
    when(col("supplier_rating") >= 4.5, "Excellent")
    .when(col("supplier_rating") >= 4.0, "Good")
    .when(col("supplier_rating") >= 3.0, "Average")
    .otherwise("Poor")
)

supplier_category_df.show()


# ==========================================
# STEP 60 - READ AND WRITE CSV FILES
# ==========================================

print("\nSTEP 60 - CSV OPERATIONS")

supplier_source_df = spark.read \
    .option("header", True) \
    .option("inferSchema", True) \
    .csv("data/source/supplier.csv")

supplier_source_df.show(5)

supplier_source_df.write \
    .mode("overwrite") \
    .option("header", True) \
    .csv("data/spark_output/supplier_csv")

print("CSV written successfully!")


# ==========================================
# STEP 61 - READ AND WRITE PARQUET FILES
# ==========================================

print("\nSTEP 61 - PARQUET OPERATIONS")

supplier_source_df.write \
    .mode("overwrite") \
    .parquet("data/spark_output/supplier_parquet")

parquet_df = spark.read.parquet(
    "data/spark_output/supplier_parquet"
)

parquet_df.show(5)

print("Parquet Schema:")
parquet_df.printSchema()


# ==========================================
# STEP 62 - SCHEMAS AND DATA TYPES
# ==========================================

print("\nSTEP 62 - SCHEMA AND DATA TYPES")

supplier_source_df.printSchema()

print("Column names:")
print(supplier_source_df.columns)

print("Data types:")
print(supplier_source_df.dtypes)

typed_supplier_df = supplier_source_df.withColumn(
    "supplier_rating",
    col("supplier_rating").cast("double")
)

print("Updated Schema:")
typed_supplier_df.printSchema()


# ==========================================
# STEP 63 - SPARK SQL
# ==========================================

print("\nSTEP 63 - SPARK SQL")

supplier_source_df.createOrReplaceTempView("suppliers")

sql_result = spark.sql("""
    SELECT
        location,
        COUNT(supplier_id) AS total_suppliers,
        AVG(supplier_rating) AS average_rating
    FROM suppliers
    GROUP BY location
""")

sql_result.show()


# ==========================================
# STEP 64 - PARTITIONING
# ==========================================

print("\nSTEP 64 - PARTITIONING")

print("Original partitions:")
print(supplier_source_df.rdd.getNumPartitions())

repartitioned_df = supplier_source_df.repartition(2)

print("After repartitioning:")
print(repartitioned_df.rdd.getNumPartitions())

supplier_source_df.write \
    .mode("overwrite") \
    .partitionBy("status") \
    .parquet("data/spark_output/supplier_partitioned")

print("Partitioned data written successfully!")


# ==========================================
# STEP 65 - CACHING AND PERSISTENCE
# ==========================================

print("\nSTEP 65 - CACHING")

cached_df = supplier_source_df.cache()

print("Cached data count:", cached_df.count())

cached_df.unpersist()

print("Cache released successfully!")


# ==========================================
# STEP 66 - PERFORMANCE OPTIMISATION
# ==========================================

print("\nSTEP 66 - PERFORMANCE OPTIMISATION")

optimized_df = supplier_source_df.select(
    "supplier_id",
    "supplier_name",
    "supplier_rating"
).filter(
    col("supplier_rating") >= 4.0
)

optimized_df.show()

print("Column selection and filtering completed.")


# ==========================================
# STEP 67 - EXECUTION PLAN
# ==========================================

print("\nSTEP 67 - EXECUTION PLAN")

optimized_df.explain()

print("\nALL PYSPARK PRACTICE STEPS COMPLETED!")



# 10. Stop Spark (always at the end)
spark.stop()