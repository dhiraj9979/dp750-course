# Databricks notebook source
# MAGIC %md
# MAGIC # M4-C1: Monitoring Cluster Consumption to Control Performance and Cost
# MAGIC Run the cells in order. Results come from Databricks **system tables**.
# MAGIC 1. Grant access to the system tables (metastore admin only, run once)
# MAGIC 2. A first look at `system.billing.usage`
# MAGIC 3. DBUs per day, by product
# MAGIC 4. Which clusters and jobs used the most DBUs
# MAGIC 5. Estimated list cost (DBUs only)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Grant access to the system tables
# MAGIC Run by a **metastore admin**. Safe to run again: the grants already exist from the course setup.

# COMMAND ----------

me = spark.sql("SELECT current_user()").first()[0]
for schema in ["system.billing", "system.lakeflow", "system.compute"]:
    try:
        spark.sql(f"GRANT USE SCHEMA, SELECT ON SCHEMA {schema} TO `{me}`")
        print(f"Granted read access on {schema} to {me}")
    except Exception as e:
        print(f"Could not grant on {schema}: {str(e)[:150]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. A first look at the usage table
# MAGIC One row per usage record: what was used (SKU), how much (DBUs), when, and by which cluster or job.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   usage_date,
# MAGIC   billing_origin_product,
# MAGIC   sku_name,
# MAGIC   usage_quantity,
# MAGIC   usage_unit,
# MAGIC   usage_metadata.cluster_id,
# MAGIC   usage_metadata.job_id
# MAGIC FROM system.billing.usage
# MAGIC ORDER BY usage_start_time DESC
# MAGIC LIMIT 20

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. DBUs per day, by product
# MAGIC Tip: click **+ → Visualization → Bar**, X = `usage_date`, Y = `dbus`, Group by = `billing_origin_product`, stacked.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   usage_date,
# MAGIC   billing_origin_product,
# MAGIC   ROUND(SUM(usage_quantity), 2) AS dbus
# MAGIC FROM system.billing.usage
# MAGIC WHERE usage_unit = 'DBU'
# MAGIC   AND usage_date >= current_date() - INTERVAL 60 DAYS
# MAGIC GROUP BY usage_date, billing_origin_product
# MAGIC ORDER BY usage_date

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4a. Which clusters used the most DBUs?

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH cluster_names AS (
# MAGIC   SELECT cluster_id, cluster_name
# MAGIC   FROM system.compute.clusters
# MAGIC   QUALIFY ROW_NUMBER() OVER (PARTITION BY cluster_id ORDER BY change_time DESC) = 1
# MAGIC )
# MAGIC SELECT
# MAGIC   COALESCE(c.cluster_name, u.usage_metadata.cluster_id) AS cluster,
# MAGIC   u.billing_origin_product,
# MAGIC   ROUND(SUM(u.usage_quantity), 2) AS dbus
# MAGIC FROM system.billing.usage u
# MAGIC LEFT JOIN cluster_names c
# MAGIC   ON u.usage_metadata.cluster_id = c.cluster_id
# MAGIC WHERE u.usage_unit = 'DBU'
# MAGIC   AND u.usage_metadata.cluster_id IS NOT NULL
# MAGIC GROUP BY ALL
# MAGIC ORDER BY dbus DESC
# MAGIC LIMIT 10

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4b. Which jobs used the most DBUs?

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH job_names AS (
# MAGIC   SELECT job_id, name
# MAGIC   FROM system.lakeflow.jobs
# MAGIC   QUALIFY ROW_NUMBER() OVER (PARTITION BY job_id ORDER BY change_time DESC) = 1
# MAGIC )
# MAGIC SELECT
# MAGIC   COALESCE(j.name, u.usage_metadata.job_id) AS job,
# MAGIC   ROUND(SUM(u.usage_quantity), 2) AS dbus,
# MAGIC   COUNT(DISTINCT u.usage_metadata.job_run_id) AS runs
# MAGIC FROM system.billing.usage u
# MAGIC LEFT JOIN job_names j
# MAGIC   ON u.usage_metadata.job_id = j.job_id
# MAGIC WHERE u.usage_unit = 'DBU'
# MAGIC   AND u.usage_metadata.job_id IS NOT NULL
# MAGIC GROUP BY ALL
# MAGIC ORDER BY dbus DESC
# MAGIC LIMIT 10

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Estimated list cost, by product
# MAGIC Uses Databricks **list prices** for DBUs only. It doesn't include the Azure VM cost, discounts, or taxes,
# MAGIC so use Azure Cost Management for the full bill.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   u.billing_origin_product,
# MAGIC   p.currency_code,
# MAGIC   ROUND(SUM(u.usage_quantity), 2) AS dbus,
# MAGIC   ROUND(SUM(u.usage_quantity * p.pricing.default), 2) AS est_list_cost
# MAGIC FROM system.billing.usage u
# MAGIC JOIN system.billing.list_prices p
# MAGIC   ON u.sku_name = p.sku_name
# MAGIC  AND u.cloud = p.cloud
# MAGIC  AND u.usage_unit = p.usage_unit
# MAGIC  AND u.usage_start_time >= p.price_start_time
# MAGIC  AND (p.price_end_time IS NULL OR u.usage_start_time < p.price_end_time)
# MAGIC WHERE u.usage_unit = 'DBU'
# MAGIC GROUP BY u.billing_origin_product, p.currency_code
# MAGIC ORDER BY est_list_cost DESC
