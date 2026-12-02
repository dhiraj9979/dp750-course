# Databricks notebook source
# MAGIC %md
# MAGIC # M4-C4: Diagnosing Skew, Spill, Shuffle, and Caching
# MAGIC **Cluster:** Single node | Standard_D4ds_v5 (4 cores, 16 GB) | latest LTS runtime | **Photon OFF** | **Dedicated** access mode
# MAGIC
# MAGIC Sections:
# MAGIC 0. Prep (run once, before recording)
# MAGIC 0b. Warm-up (run before recording, after any cluster restart)
# MAGIC 1. The problem: skewed sort-merge join
# MAGIC 2. Fix A: AQE skew-join handling
# MAGIC 3. Fix B: Broadcast join
# MAGIC 4. Fix C: Salting
# MAGIC 5. Caching
# MAGIC 6. Reset

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Prep (run once, not recorded)
# MAGIC Start with N = 20M. If Section 1 shows no spill in the Spark UI stage metrics, raise N (50M, then 100M) and rerun this cell.

# COMMAND ----------

from pyspark.sql import functions as F

spark.sql("CREATE SCHEMA IF NOT EXISTS skew_demo")
spark.sql("USE SCHEMA skew_demo")

N = 20_000_000  # raise to 50M / 100M if no spill appears

# 80% of rows share key 0 -> one hot partition
facts = (
    spark.range(N)
    .withColumn(
        "key",
        F.when(F.rand(seed=1) < 0.8, F.lit(0).cast("long"))
         .otherwise((F.rand(seed=2) * 100_000).cast("long")),
    )
    .withColumn("payload", F.sha2(F.col("id").cast("string"), 256))
)
facts.write.mode("overwrite").saveAsTable("facts")

dims = (
    spark.range(100_000)
    .withColumnRenamed("id", "key")
    .withColumn("attr", F.concat(F.lit("cat_"), (F.col("key") % 50).cast("string")))
)
dims.write.mode("overwrite").saveAsTable("dims")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0b. Warm-up (not recorded)
# MAGIC Reads both tables once, so Databricks' disk cache holds them.
# MAGIC Every query in the demo then starts from the same warm cache, which keeps the comparison fair.

# COMMAND ----------

spark.sql("USE SCHEMA skew_demo")
spark.sparkContext.setJobDescription("0 - Warm-up read")
spark.table("facts").write.format("noop").mode("overwrite").save()
spark.table("dims").write.format("noop").mode("overwrite").save()
print("Disk cache warmed")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. The problem: a skewed join
# MAGIC Turn off the automatic fixes so the problem is visible.

# COMMAND ----------

from pyspark.sql import functions as F
spark.sql("USE SCHEMA skew_demo")

spark.conf.set("spark.sql.adaptive.enabled", "false")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.sql.shuffle.partitions", "16")

facts = spark.table("facts")
dims = spark.table("dims")

# Show the key distribution: one key dominates
display(facts.groupBy("key").count().orderBy(F.desc("count")).limit(5))

# COMMAND ----------

spark.sparkContext.setJobDescription("1 - Skewed join (problem)")

result = (
    facts.join(dims, "key")
    .groupBy("attr")
    .agg(F.count("*").alias("cnt"), F.max("payload").alias("max_payload"))
)
result.write.format("noop").mode("overwrite").save()

# In the Spark UI -> Stages: open the join stage, sort tasks by Duration,
# compare Max vs Median, and check "Spill (Memory/Disk)" and "Shuffle Read Size".
# In the SQL/DataFrame tab: open the query DAG and find SortMergeJoin + Exchange.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Fix A: AQE skew-join handling

# COMMAND ----------

spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")  # keep it a sort-merge join

spark.sparkContext.setJobDescription("2 - AQE skew join (fix A)")
result.write.format("noop").mode("overwrite").save()

# In the SQL tab: the plan now shows the skewed partition split (skew=true on SortMergeJoin).

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Fix B: Broadcast the small table (no shuffle of facts)

# COMMAND ----------

spark.conf.set("spark.sql.adaptive.enabled", "false")

spark.sparkContext.setJobDescription("3 - Broadcast join (fix B)")
(
    facts.join(F.broadcast(dims), "key")
    .groupBy("attr")
    .agg(F.count("*").alias("cnt"), F.max("payload").alias("max_payload"))
    .write.format("noop").mode("overwrite").save()
)

# In the SQL tab: BroadcastHashJoin replaces SortMergeJoin; the facts-side Exchange disappears.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Fix C: Salting (when neither side is small enough to broadcast)

# COMMAND ----------

SALT = 16

facts_salted = facts.withColumn("salt", (F.rand(seed=3) * SALT).cast("long"))
dims_salted = dims.crossJoin(spark.range(SALT).withColumnRenamed("id", "salt"))

spark.sparkContext.setJobDescription("4 - Salted join (fix C)")
(
    facts_salted.join(dims_salted, ["key", "salt"])
    .groupBy("attr")
    .agg(F.count("*").alias("cnt"), F.max("payload").alias("max_payload"))
    .write.format("noop").mode("overwrite").save()
)

# In the Spark UI -> Stages: task durations are now far more even (Max close to Median).

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Caching a reused DataFrame

# COMMAND ----------

dims_cached = dims.cache()
dims_cached.count()  # materialize the cache

spark.sparkContext.setJobDescription("5 - Reuse cached dims")
display(dims_cached.groupBy("attr").count().orderBy("attr"))

# In the Spark UI -> Storage tab: dims is listed with its size and fraction cached.
# Point out: cache only what is reused, and unpersist when done.

# COMMAND ----------

dims_cached.unpersist()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Reset session settings

# COMMAND ----------

spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")
spark.conf.unset("spark.sql.adaptive.autoBroadcastJoinThreshold")
spark.conf.unset("spark.sql.shuffle.partitions")
