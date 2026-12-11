# Databricks notebook source
from pyspark.sql.functions import col, when, current_timestamp, to_timestamp

bronze_df = spark.table("workspace.payments_lakehouse.bronze_transactions")

# Data Quality Rules: user_id must not be null AND amount must be > 0
bad_df = bronze_df.filter(col("user_id").isNull() | (col("amount") <= 0)) \
    .withColumn(
        "rejection_reason",
        when(col("user_id").isNull(), "NULL_USER_ID")
        .when(col("amount") <= 0, "INVALID_AMOUNT")
        .otherwise("UNKNOWN")
    ) \
    .withColumn("quarantined_at", current_timestamp())

bad_df.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.payments_lakehouse.quarantine_transactions")

print(f"Quarantined {bad_df.count()} bad records.")

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import row_number

# Keep only valid records and cast txn_timestamp string to proper timestamp
valid_df = bronze_df.filter(col("user_id").isNotNull() & (col("amount") > 0)) \
    .withColumn("txn_timestamp", to_timestamp(col("txn_timestamp")))

# Deduplicate: keep only the latest record per txn_id
window_spec = Window.partitionBy("txn_id").orderBy(col("txn_timestamp").desc())

clean_silver_df = valid_df.withColumn("rn", row_number().over(window_spec)) \
    .filter(col("rn") == 1) \
    .drop("rn") \
    .withColumn("processed_at", current_timestamp())

# Register as temp view so we can use SQL MERGE in the next cell
clean_silver_df.createOrReplaceTempView("staged_silver_txns")

print(f"Prepared {clean_silver_df.count()} clean, unique records for Silver.")

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS workspace.payments_lakehouse.silver_transactions (
# MAGIC     txn_id STRING,
# MAGIC     user_id STRING,
# MAGIC     merchant STRING,
# MAGIC     amount DOUBLE,
# MAGIC     status STRING,
# MAGIC     txn_timestamp TIMESTAMP,
# MAGIC     ingestion_timestamp TIMESTAMP,
# MAGIC     processed_at TIMESTAMP
# MAGIC ) USING DELTA;
# MAGIC
# MAGIC MERGE INTO workspace.payments_lakehouse.silver_transactions AS target
# MAGIC USING staged_silver_txns AS source
# MAGIC ON target.txn_id = source.txn_id
# MAGIC WHEN MATCHED THEN
# MAGIC     UPDATE SET
# MAGIC         target.user_id = source.user_id,
# MAGIC         target.merchant = source.merchant,
# MAGIC         target.amount = source.amount,
# MAGIC         target.status = source.status,
# MAGIC         target.txn_timestamp = source.txn_timestamp,
# MAGIC         target.ingestion_timestamp = source.ingestion_timestamp,
# MAGIC         target.processed_at = source.processed_at
# MAGIC WHEN NOT MATCHED THEN
# MAGIC     INSERT *;

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from workspace.payments_lakehouse.silver_transactions order by txn_id;

# COMMAND ----------

