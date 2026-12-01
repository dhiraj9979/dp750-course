# Databricks notebook source
# MAGIC %md
# MAGIC # M4-C3: Troubleshooting Spark Jobs and Notebooks
# MAGIC Run on **dp750-single-node** (classic compute: the Spark UI and `sparkContext` are needed).
# MAGIC 1. Session state: setup
# MAGIC 2. Partition sizing and AQE
# MAGIC 3. Driver overload: `collect()` on a large dataset (expected to crash the driver)
# MAGIC 4. Lost session state after the crash
# MAGIC 5. The fix: keep the work on the executors

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Session state: setup
# MAGIC Creates a Python variable, a temporary view, and a cached DataFrame. All three live only in this session.

# COMMAND ----------

from pyspark.sql import functions as F

catalog = spark.sql("SELECT current_catalog()").first()[0]

trips = spark.table("samples.nyctaxi.trips")
trips.createOrReplaceTempView("trips_view")

fares_by_zip = trips.groupBy("pickup_zip").agg(F.avg("fare_amount").alias("avg_fare")).cache()
fares_by_zip.count()  # materialise the cache

print(f"catalog = {catalog}")
print(f"trips_view rows = {spark.table('trips_view').count()}")
print(f"cached fares_by_zip rows = {fares_by_zip.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Partition sizing and AQE
# MAGIC The same aggregation twice. Compare the number of **tasks** in the shuffle stage in the Spark UI.

# COMMAND ----------

# 2a. AQE off: Spark uses the fixed number of shuffle partitions (200), even for tiny data
spark.conf.set("spark.sql.adaptive.enabled", "false")
spark.conf.set("spark.sql.shuffle.partitions", "200")

spark.sparkContext.setJobDescription("2a - AQE off: 200 shuffle partitions")
trips.groupBy("pickup_zip").count().write.format("noop").mode("overwrite").save()

# COMMAND ----------

# 2b. AQE on: Spark coalesces the tiny partitions at run time
spark.conf.set("spark.sql.adaptive.enabled", "true")

spark.sparkContext.setJobDescription("2b - AQE on: partitions coalesced")
trips.groupBy("pickup_zip").count().write.format("noop").mode("overwrite").save()

spark.conf.unset("spark.sql.shuffle.partitions")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Driver overload (expected to FAIL)
# MAGIC `collect()` pulls every row onto the single driver machine.
# MAGIC With 300 million rows, the driver runs out of memory and restarts.

# COMMAND ----------

big = spark.range(300_000_000).selectExpr("id", "sha2(cast(id AS string), 256) AS h")
rows = big.collect()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. After the restart: the session state is gone
# MAGIC Run these cells once the notebook has reattached.

# COMMAND ----------

print(catalog)  # Python variable

# COMMAND ----------

spark.table("trips_view").count()  # temporary view

# COMMAND ----------

# MAGIC %md
# MAGIC **Fix:** rerun the setup cell in section 1, or make each notebook self-contained.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. The fix for driver overload: keep the work on the executors

# COMMAND ----------

big = spark.range(300_000_000).selectExpr("id", "sha2(cast(id AS string), 256) AS h")

# Aggregate on the executors, and bring back only the small result
summary = big.agg(F.count("*").alias("rows"), F.countDistinct(F.substring("h", 1, 2)).alias("prefixes"))
display(summary)

# COMMAND ----------

# Look at a sample, not the whole dataset
display(big.limit(10))

# COMMAND ----------

# Or write the full result to a table, instead of collecting it
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.m4_demo")
big.limit(1_000_000).write.mode("overwrite").saveAsTable(f"{catalog}.m4_demo.hashed_ids")
print("Wrote 1,000,000 rows to m4_demo.hashed_ids")
