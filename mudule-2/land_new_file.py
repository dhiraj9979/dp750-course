# Databricks notebook source
# MAGIC %md
# MAGIC # Land a new taxi file
# MAGIC Simulates a source system delivering a new batch of 5,000 taxi trips into the landing volume.
# MAGIC Used as the first task of the Module 2 job.

# COMMAND ----------

from datetime import datetime

catalog = spark.sql("SELECT current_catalog()").first()[0]
batch = datetime.now().strftime("batch_%Y%m%d_%H%M%S")

(spark.table("samples.nyctaxi.trips").limit(5000)
    .write.mode("overwrite").option("header", True)
    .csv(f"/Volumes/{catalog}/dp750/landing/taxi/{batch}"))

print(f"New file landed: {batch} (5,000 rows)")
dbutils.notebook.exit(batch)
