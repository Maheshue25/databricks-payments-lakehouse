-- Databricks notebook source
CREATE OR REPLACE TABLE workspace.payments_lakehouse.gold_merchant_revenue
USING DELTA AS
SELECT
    DATE(txn_timestamp) AS txn_date,
    merchant,
    COUNT(txn_id) AS total_transactions,
    ROUND(SUM(amount), 2) AS total_revenue,
    ROUND(AVG(amount), 2) AS avg_transaction_value
FROM workspace.payments_lakehouse.silver_transactions
WHERE status = 'SUCCESS'
GROUP BY DATE(txn_timestamp), merchant;

SELECT * FROM workspace.payments_lakehouse.gold_merchant_revenue ORDER BY total_revenue DESC;

-- COMMAND ----------

CREATE OR REPLACE TABLE workspace.payments_lakehouse.gold_high_value_alerts
USING DELTA AS
SELECT
    txn_id,
    user_id,
    merchant,
    amount,
    txn_timestamp,
    CASE
        WHEN amount >= 1000 THEN 'CRITICAL_REVIEW'
        WHEN amount >= 200 THEN 'MEDIUM_REVIEW'
        ELSE 'NORMAL'
    END AS risk_tier
FROM workspace.payments_lakehouse.silver_transactions
WHERE status = 'SUCCESS' AND amount >= 200;

SELECT * FROM workspace.payments_lakehouse.gold_high_value_alerts ORDER BY amount DESC;

-- COMMAND ----------

OPTIMIZE workspace.payments_lakehouse.gold_merchant_revenue
ZORDER BY (merchant);

-- COMMAND ----------


DESCRIBE HISTORY workspace.payments_lakehouse.silver_transactions;

-- COMMAND ----------

-- 2. Query previous version using Time Travel
SELECT * FROM workspace.payments_lakehouse.silver_transactions VERSION AS OF 0;