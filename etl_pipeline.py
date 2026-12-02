"""A small PySpark ETL pipeline on fake data.

raw CSV files  ->  clean (silver)  ->  summaries (gold)

Run: python etl_pipeline.py
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.master("local[2]")
    .appName("mini-etl")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

# 1. EXTRACT: read the raw files
orders_raw = spark.read.csv("data/raw/orders.csv", header=True)       # everything as text
customers = spark.read.csv("data/raw/customers.csv", header=True, inferSchema=True)
raw_count = orders_raw.count()

# 2. TRANSFORM (silver): fix types, remove bad rows
orders = (
    orders_raw
    .dropDuplicates()
    .withColumn("customer_id", F.col("customer_id").cast("int"))
    .withColumn("quantity", F.col("quantity").cast("int"))
    .withColumn("unit_price", F.col("unit_price").cast("double"))
    .withColumn("order_date", F.to_date("order_date", "yyyy-MM-dd"))   # bad text becomes null
)
after_dedup = orders.count()

valid = (
    F.col("quantity").isNotNull() & (F.col("quantity") > 0)
    & F.col("unit_price").isNotNull()
    & F.col("order_date").isNotNull()
)
good = orders.filter(valid)
rejected_invalid = orders.filter(~valid)

# Keep only orders whose customer exists (inner join), reject the others
silver = good.join(customers, "customer_id", "inner")
rejected_no_customer = good.join(customers, "customer_id", "left_anti")

silver = silver.withColumn("total", F.col("quantity") * F.col("unit_price"))

# 3. LOAD (gold): business summaries
daily_month = silver.withColumn("month", F.date_format("order_date", "yyyy-MM"))
revenue_by_month = daily_month.groupBy("month").agg(
    F.count("*").alias("orders"), F.round(F.sum("total"), 2).alias("revenue")
).orderBy("month")
revenue_by_city = silver.groupBy("city").agg(
    F.count("*").alias("orders"), F.round(F.sum("total"), 2).alias("revenue")
).orderBy(F.desc("revenue"))
top_products = silver.groupBy("product").agg(
    F.sum("quantity").alias("units_sold"), F.round(F.sum("total"), 2).alias("revenue")
).orderBy(F.desc("revenue"))

silver.write.mode("overwrite").parquet("data/silver/orders")
rejected_invalid.coalesce(1).write.mode("overwrite").option("header", True).csv("data/rejected/invalid_orders")
rejected_no_customer.coalesce(1).write.mode("overwrite").option("header", True).csv("data/rejected/unknown_customer")
for name, df in [("revenue_by_month", revenue_by_month), ("revenue_by_city", revenue_by_city), ("top_products", top_products)]:
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(f"data/gold/{name}")

# 4. CHECKS: nothing should disappear without being counted
silver_count = silver.count()
n_dup = raw_count - after_dedup
n_invalid = rejected_invalid.count()
n_nocust = rejected_no_customer.count()
assert raw_count == n_dup + n_invalid + n_nocust + silver_count, "row counts do not add up"

print(f"raw rows: {raw_count}")
print(f"  duplicates removed:      {n_dup}")
print(f"  invalid rows rejected:   {n_invalid}")
print(f"  unknown customer:        {n_nocust}")
print(f"  clean rows (silver):     {silver_count}")
print("Check passed: raw = duplicates + invalid + unknown customer + clean\n")
revenue_by_month.show()
revenue_by_city.show()
top_products.show()
spark.stop()
