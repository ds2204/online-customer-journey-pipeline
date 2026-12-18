-- BigQuery version of the silver events table and a cost-aware query.
-- Written for BigQuery Standard SQL; the local project runs the same logic on DuckDB + Parquet.

-- 1) Partition by day and cluster by customer: queries that filter on date and customer
--    read only the partitions and blocks they need, which cuts bytes scanned (and slot time).
CREATE TABLE IF NOT EXISTS online.silver_events
(
  platform STRING, event_name STRING, event_ts TIMESTAMP, device_id STRING, customer_id STRING,
  session_id INT64, sku STRING, transaction_id STRING, revenue NUMERIC, stitched BOOL
)
PARTITION BY DATE(event_ts)
CLUSTER BY customer_id, event_name
OPTIONS (require_partition_filter = TRUE, partition_expiration_days = 400);

-- 2) Stitch GA4 web events to customers (UNNEST the repeated event_params field).
CREATE TEMP TABLE identity_map AS
SELECT user_pseudo_id AS device_id, ANY_VALUE(user_id) AS customer_id
FROM `project.analytics_123.events_*`
WHERE _TABLE_SUFFIX BETWEEN '20261101' AND '20261130' AND user_id IS NOT NULL
GROUP BY device_id;

SELECT
  e.event_name,
  TIMESTAMP_MICROS(e.event_timestamp) AS event_ts,
  COALESCE(e.user_id, m.customer_id) AS customer_id,
  (SELECT value.int_value FROM UNNEST(e.event_params) WHERE key = 'ga_session_id') AS session_id
FROM `project.analytics_123.events_*` AS e
LEFT JOIN identity_map AS m ON m.device_id = e.user_pseudo_id
WHERE _TABLE_SUFFIX BETWEEN '20261124' AND '20261130'   -- read 7 daily shards, not the whole month
QUALIFY ROW_NUMBER() OVER (PARTITION BY e.user_pseudo_id, e.event_name, e.event_timestamp) = 1;
