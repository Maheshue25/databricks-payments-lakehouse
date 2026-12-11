# Databricks Payments Lakehouse (Medallion Architecture)

An end-to-end data engineering pipeline built on the **Databricks Unified Data Analytics Platform** using **PySpark, Spark SQL, Delta Lake, and Unity Catalog Volumes** to ingest, validate, deduplicate, and aggregate payment transaction data.

## Architecture Flow

```text
Raw JSON (Unity Catalog Volume)
       │
       ▼
[Bronze Layer]  ──► workspace.payments_lakehouse.bronze_transactions (Raw + Ingestion Timestamp)
       │
       ├──► [Quarantine Table] ──► workspace.payments_lakehouse.quarantine_transactions (Nulls / Invalid Amounts)
       │
       ▼
[Silver Layer]  ──► workspace.payments_lakehouse.silver_transactions (Deduplicated via Window + Delta MERGE Upsert)
       │
       ├──► [Gold Layer 1] ──► workspace.payments_lakehouse.gold_merchant_revenue (Daily Revenue per Merchant + OPTIMIZE/ZORDER)
       └──► [Gold Layer 2] ──► workspace.payments_lakehouse.gold_high_value_alerts (Risk-Tiered High-Value Transactions)



Tech Stack
Platform: Databricks Unified Data Analytics Platform (Serverless Compute)

Processing: PySpark, Spark SQL

Storage & Governance: Delta Lake, Unity Catalog Volumes

Key Features: Medallion Architecture (Bronze/Silver/Gold), Data Quality Quarantine, Deduplication (ROW_NUMBER()), ACID Upserts (MERGE), OPTIMIZE & ZORDER, Delta Time Travel

databricks-payments-lakehouse/
├── notebooks/
│   ├── 01_bronze_ingestion.py        # Schema/Volume setup, raw JSON generation & Bronze Delta ingestion
│   ├── 02_silver_transformation.py   # Data quality quarantine, Window deduplication & Delta MERGE
│   └── 03_gold_aggregations.sql      # Merchant revenue & risk alert Gold tables, OPTIMIZE/ZORDER & Time Travel
├── .gitignore
└── README.md


Pipeline Breakdown
Bronze Ingestion (01_bronze_ingestion.py): Sets up the Unity Catalog schema and raw data Volume, generates sample payment JSON records (including duplicates, null user IDs, and negative amounts), and ingests them unaltered into a Bronze Delta table with an audit ingestion_timestamp.

Silver Transformation (02_silver_transformation.py): Splits incoming Bronze records using PySpark quality rules—routing invalid records to a quarantine_transactions table with explicit rejection reasons (NULL_USER_ID, INVALID_AMOUNT), deduplicating valid records using Window.partitionBy("txn_id") + row_number(), and performing an idempotent SQL MERGE into silver_transactions.

Gold Aggregations & Tuning (03_gold_aggregations.sql): Builds business-ready Delta tables for daily merchant revenue and risk-tiered high-value transaction alerts, runs OPTIMIZE ... ZORDER BY (merchant) for file compaction and data skipping, and verifies auditability via DESCRIBE HISTORY and VERSION AS OF Time Travel queries.