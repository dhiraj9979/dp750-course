# Databricks notebook source
# MAGIC %md
# MAGIC # M4-C5: Optimizing Delta Tables with OPTIMIZE, Liquid Clustering, and VACUUM
# MAGIC Run on **dp750-single-node**, top to bottom.
# MAGIC 0. Setup
# MAGIC 1. Create a table with many small files
# MAGIC 2. Measure it
# MAGIC 3. OPTIMIZE (compaction)
# MAGIC 4. Liquid clustering
# MAGIC 5. Table history and time travel
# MAGIC 6. VACUUM and its effect on time travel
# MAGIC 7. Clean up (optional)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Setup (not recorded)
# MAGIC Turns off the automatic features that would otherwise tidy the table for us, so each step is visible.

# COMMAND ----------

import time
from pyspark.sql import functions as F

catalog = spark.sql("SELECT current_catalog()").first()[0]
SCHEMA = f"{catalog}.m4_delta"
TABLE = f"{SCHEMA}.trips_events"
ZIP = 10150  # the zip code our demo query filters on

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
try:
    spark.sql(f"ALTER SCHEMA {SCHEMA} DISABLE PREDICTIVE OPTIMIZATION")
    print("Predictive optimization disabled for this schema")
except Exception as e:
    print(f"Could not change predictive optimization (fine for the demo): {str(e)[:120]}")

# No automatic compaction while writing, and no disk cache, so timings are comparable
spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "false")
spark.conf.set("spark.databricks.delta.autoCompact.enabled", "false")
spark.conf.set("spark.databricks.io.cache.enabled", "false")


def files_and_size():
    """Number of files and total size, from DESCRIBE DETAIL."""
    d = spark.sql(f"DESCRIBE DETAIL {TABLE}").first()
    return d["numFiles"], round(d["sizeInBytes"] / 1024 / 1024, 1)


def zip_query():
    """Runs the demo query, and reports how many files hold the matching rows."""
    start = time.time()
    result = spark.sql(f"""
        SELECT COUNT(*) AS trips, ROUND(SUM(fare_amount), 2) AS total_fare
        FROM {TABLE} WHERE pickup_zip = {ZIP}
    """).first()
    seconds = round(time.time() - start, 2)
    files_with_zip = spark.sql(f"""
        SELECT COUNT(DISTINCT _metadata.file_path) AS n
        FROM {TABLE} WHERE pickup_zip = {ZIP}
    """).first()["n"]
    print(f"Trips in zip {ZIP}: {result['trips']:,}  |  query time: {seconds} s  |  files holding zip {ZIP}: {files_with_zip}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Create a table with many small files
# MAGIC 20 million trips, written as 400 small files, as frequent small batches or streaming writes would leave them.

# COMMAND ----------

spark.sql(f"DROP TABLE IF EXISTS {TABLE}")

trips = (
    spark.range(20_000_000)
    .withColumnRenamed("id", "trip_id")
    .withColumn("pickup_zip", (F.lit(10001) + (F.rand(seed=1) * 300).cast("int")))
    .withColumn("trip_distance", F.round(F.rand(seed=2) * 20, 2))
    .withColumn("fare_amount", F.round(F.lit(2.5) + F.rand(seed=3) * 60, 2))
    .withColumn("pickup_date", F.date_add(F.lit("2026-01-01"), (F.rand(seed=4) * 300).cast("int")))
)

trips.repartition(400).write.mode("overwrite").saveAsTable(TABLE)

# Keep files small after OPTIMIZE too (about 16 MB), so file skipping is easy to see on demo-sized data
spark.sql(f"""
    ALTER TABLE {TABLE} SET TBLPROPERTIES (
        'delta.targetFileSize' = '16mb',
        'delta.autoOptimize.optimizeWrite' = 'false',
        'delta.autoOptimize.autoCompact' = 'false'
    )
""")
print("Table created")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Measure it

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE DETAIL m4_delta.trips_events

# COMMAND ----------

n, mb = files_and_size()
print(f"Files: {n}  |  total size: {mb} MB  |  average file: {round(mb / n, 2)} MB")
zip_query()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. OPTIMIZE: compact the small files

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE m4_delta.trips_events

# COMMAND ----------

n, mb = files_and_size()
print(f"Files: {n}  |  total size: {mb} MB  |  average file: {round(mb / n, 2)} MB")
zip_query()

# COMMAND ----------

# MAGIC %md
# MAGIC Fewer, larger files: less overhead per query. But zip **10150** is still spread across **every** file,
# MAGIC so a query for it must still open them all. Organising the data fixes that.
# MAGIC
# MAGIC *On a table without liquid clustering, you'd use* `OPTIMIZE m4_delta.trips_events ZORDER BY (pickup_zip)`.
# MAGIC *Liquid clustering replaces Z-ordering, and the two can't be combined on one table.*

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Liquid clustering on pickup_zip

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE m4_delta.trips_events CLUSTER BY (pickup_zip)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- FULL reclusters the rows already in the table; later runs only cluster new data
# MAGIC OPTIMIZE m4_delta.trips_events FULL

# COMMAND ----------

d = spark.sql(f"DESCRIBE DETAIL {TABLE}").first()
print(f"Clustering columns: {d['clusteringColumns']}")
n, mb = files_and_size()
print(f"Files: {n}  |  total size: {mb} MB")
zip_query()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Table history and time travel

# COMMAND ----------

history = spark.sql(f"DESCRIBE HISTORY {TABLE}")
display(
    history.select(
        "version", "timestamp", "operation",
        F.col("operationMetrics")["numRemovedFiles"].alias("files_removed"),
        F.col("operationMetrics")["numAddedFiles"].alias("files_added"),
    ).orderBy("version")
)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Version 0 is the original table, made of 400 small files that are still in storage
# MAGIC SELECT ROUND(SUM(fare_amount), 2) AS total_fare_version_0
# MAGIC FROM m4_delta.trips_events VERSION AS OF 0

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. VACUUM
# MAGIC With the default retention (7 days), nothing is deleted yet: the replaced files are only minutes old.

# COMMAND ----------

# MAGIC %sql
# MAGIC VACUUM m4_delta.trips_events DRY RUN

# COMMAND ----------

# MAGIC %md
# MAGIC **For demo purposes only:** a retention of 0 hours removes every file no longer in the current table.
# MAGIC Never do this on a production table: it breaks time travel, and can break running readers.

# COMMAND ----------

spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
to_delete = spark.sql(f"VACUUM {TABLE} RETAIN 0 HOURS DRY RUN").count()
print(f"Files that VACUUM would delete: {to_delete}")

# COMMAND ----------

spark.sql(f"VACUUM {TABLE} RETAIN 0 HOURS")
spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "true")
print("Vacuumed: old files deleted")

# COMMAND ----------

# Time travel to version 0 now fails: its files are gone
try:
    spark.sql(f"SELECT ROUND(SUM(fare_amount), 2) FROM {TABLE} VERSION AS OF 0").show()
except Exception as e:
    print("Time travel to version 0 failed:")
    print(str(e)[:300])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Clean up (optional, not recorded)

# COMMAND ----------

# spark.sql(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE")
spark.conf.unset("spark.databricks.io.cache.enabled")
spark.conf.unset("spark.databricks.delta.optimizeWrite.enabled")
spark.conf.unset("spark.databricks.delta.autoCompact.enabled")
print("Session settings restored")
