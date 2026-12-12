# Databricks notebook source
# MAGIC %sql
# MAGIC create schema if not exists workspace.payments_lakehouse;
# MAGIC create volume if not exists workspace.payments_lakehouse.raw_data;

# COMMAND ----------

import json
from datetime import datetime

raw_records = [
    {"txn_id": "TXN001", "user_id": "U101", "merchant": "Amazon", "amount": 300.00, "status": "SUCCESS", "payment_method": "UPI", "txn_timestamp": "2026-12-02T09:00:00Z"},
    {"txn_id": "TXN007", "user_id": "U105", "merchant": "Netflix", "amount": 649.00, "status": "SUCCESS", "payment_method": "CARD", "txn_timestamp": "2026-12-02T09:15:00Z"}
]

file_path = "/Volumes/workspace/payments_lakehouse/raw_data/transactions_batch2.json"

with open(file_path, "w") as f:
    for rec in raw_records:
        f.write(json.dumps(rec) + "\n")

print(f"Written {len(raw_records)} Batch 2 records to {file_path}")

# COMMAND ----------

from pyspark.sql.functions import current_timestamp

raw_df = spark.read.json("/Volumes/workspace/payments_lakehouse/raw_data/transactions_batch2.json")

bronze_df = raw_df.withColumn("ingestion_timestamp", current_timestamp())

bronze_df.write.format("delta") \
    .mode("append") \
    .option("mergeSchema", "true") \
    .saveAsTable("workspace.payments_lakehouse.bronze_transactions")

print("Bronze table created successfully!")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from workspace.payments_lakehouse.bronze_transactions;

# COMMAND ----------

