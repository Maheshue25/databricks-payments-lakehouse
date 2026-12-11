# Databricks notebook source
# MAGIC %sql
# MAGIC create schema if not exists workspace.payments_lakehouse;
# MAGIC create volume if not exists workspace.payments_lakehouse.raw_data;

# COMMAND ----------

import json
from datetime import datetime

raw_records = [
    {"txn_id": "TXN001", "user_id": "U101", "merchant": "Amazon", "amount": 250.50, "status": "SUCCESS", "txn_timestamp": "2026-12-01T10:15:00Z"},
    {"txn_id": "TXN002", "user_id": "U102", "merchant": "Swiggy", "amount": 45.00, "status": "PENDING", "txn_timestamp": "2026-12-01T10:20:00Z"},
    {"txn_id": "TXN002", "user_id": "U102", "merchant": "Swiggy", "amount": 45.00, "status": "SUCCESS", "txn_timestamp": "2026-12-01T10:22:00Z"}, # Duplicate with latest status
    {"txn_id": "TXN003", "user_id": "U101", "merchant": "Uber", "amount": 18.75, "status": "SUCCESS", "txn_timestamp": "2026-12-01T11:00:00Z"},
    {"txn_id": "TXN004", "user_id": None, "merchant": "Zomato", "amount": 32.00, "status": "SUCCESS", "txn_timestamp": "2026-12-01T11:10:00Z"},   # Bad record: NULL user_id
    {"txn_id": "TXN005", "user_id": "U103", "merchant": "Flipkart", "amount": -120.00, "status": "FAILED", "txn_timestamp": "2026-12-01T11:30:00Z"}, # Bad record: Negative amount
    {"txn_id": "TXN006", "user_id": "U104", "merchant": "Apple", "amount": 1299.99, "status": "SUCCESS", "txn_timestamp": "2026-12-01T12:00:00Z"}
]

file_path = "/Volumes/workspace/payments_lakehouse/raw_data/transactions_batch1.json"

with open(file_path, "w") as f:
    for rec in raw_records:
        f.write(json.dumps(rec) + "\n")

print(f"Written {len(raw_records)} records to {file_path}")

# COMMAND ----------

from pyspark.sql.functions import current_timestamp

raw_df = spark.read.json("/Volumes/workspace/payments_lakehouse/raw_data/transactions_batch1.json")

bronze_df = raw_df.withColumn("ingestion_timestamp", current_timestamp())

bronze_df.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.payments_lakehouse.bronze_transactions")

print("Bronze table created successfully!")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from workspace.payments_lakehouse.bronze_transactions;

# COMMAND ----------

