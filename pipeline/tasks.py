"""Pipeline tasks: raw landing files -> bronze -> silver (deduped, stitched) -> gold marts.

SQL runs on DuckDB locally; it is written in the same style as BigQuery Standard SQL
(UNNEST of repeated fields, QUALIFY, window functions) so it ports with small changes.
Every task is idempotent: it uses CREATE OR REPLACE, so a failed run can be safely re-run.
"""
import glob, json, os, shutil
import duckdb

ROOT = os.path.join(os.path.dirname(__file__), "..")
RAW = os.path.join(ROOT, "data", "raw")
LAKE = os.path.join(ROOT, "data", "lake")
DB = os.path.join(ROOT, "data", "warehouse.duckdb")


def connect():
    return duckdb.connect(DB)


def ingest_web(con):
    """Bronze: flatten GA4-style nested web events; keep the landing date from the file name."""
    con.execute(f"""
    CREATE OR REPLACE TABLE bronze_web AS
    SELECT
      'web' AS platform,
      event_name,
      make_timestamp(event_timestamp) AS event_ts,
      user_pseudo_id AS device_id,
      user_id AS customer_id,
      device.category AS device_category,
      (SELECT p.value.int_value FROM (SELECT unnest(event_params) AS p) WHERE p.key = 'ga_session_id') AS session_id,
      (SELECT p.value.string_value FROM (SELECT unnest(event_params) AS p) WHERE p.key = 'medium') AS medium,
      items[1].item_id AS sku,
      items[1].price AS unit_price,
      items[1].quantity AS quantity,
      ecommerce.transaction_id AS transaction_id,
      ecommerce.purchase_revenue AS revenue,
      ecommerce.fulfillment AS fulfillment,
      CAST(regexp_extract(filename, 'dt=([0-9-]+)', 1) AS DATE) AS landed_date
    FROM read_json('{RAW}/web_events/*.jsonl', filename=true, format='newline_delimited',
                   columns={{event_name:'VARCHAR', event_timestamp:'BIGINT', user_pseudo_id:'VARCHAR',
                            user_id:'VARCHAR', device:'STRUCT(category VARCHAR)',
                            event_params:'STRUCT(key VARCHAR, value STRUCT(int_value BIGINT, string_value VARCHAR))[]',
                            items:'STRUCT(item_id VARCHAR, price DOUBLE, quantity INTEGER)[]',
                            ecommerce:'STRUCT(transaction_id VARCHAR, purchase_revenue DOUBLE, fulfillment VARCHAR)'}})
    """)
    return con.execute("SELECT count(*) FROM bronze_web").fetchone()[0]


def detect_app_schema_drift():
    """Compare the set of keys in each landed app file against the first file's contract."""
    files = sorted(glob.glob(f"{RAW}/app_events/*.jsonl"))
    def keys(fn):
        ks = set()
        with open(fn) as f:
            for i, line in enumerate(f):
                ks |= set(json.loads(line).keys())
                if i > 2000: break
        return ks
    contract = keys(files[0])
    drift = []
    for fn in files[1:]:
        k = keys(fn)
        added, removed = sorted(k - contract), sorted(contract - k)
        if added or removed:
            drift.append({"file": os.path.basename(fn), "added": added, "removed": removed})
    return drift


def ingest_app(con):
    """Bronze: app events have a different, flatter schema; coalesce the renamed device field (schema drift)."""
    con.execute(f"""
    CREATE OR REPLACE TABLE bronze_app AS
    SELECT
      'app' AS platform,
      eventName AS event_name,
      make_timestamp(eventTimeMs * 1000) AS event_ts,
      appInstanceId AS device_id,
      customerId AS customer_id,
      coalesce(deviceType, device_type) AS device_category,
      sessionId AS session_id,
      'app' AS medium,
      sku, unitPrice AS unit_price, quantity,
      orderId AS transaction_id, orderValue AS revenue, fulfillment,
      CAST(regexp_extract(filename, 'dt=([0-9-]+)', 1) AS DATE) AS landed_date
    FROM read_json('{RAW}/app_events/*.jsonl', filename=true, format='newline_delimited', union_by_name=true,
                   columns={{eventName:'VARCHAR', eventTimeMs:'BIGINT', appInstanceId:'VARCHAR', customerId:'VARCHAR',
                            sessionId:'BIGINT', sku:'VARCHAR', unitPrice:'DOUBLE', quantity:'INTEGER',
                            deviceType:'VARCHAR', device_type:'VARCHAR', orderId:'VARCHAR', orderValue:'DOUBLE',
                            fulfillment:'VARCHAR'}})
    """)
    return con.execute("SELECT count(*) FROM bronze_app").fetchone()[0]


def ingest_oms(con):
    """Bronze: order management system, BOPIS pickups and the product catalog."""
    con.execute(f"CREATE OR REPLACE TABLE bronze_orders AS SELECT * FROM read_csv('{RAW}/orders.csv', all_varchar=true)")
    con.execute(f"CREATE OR REPLACE TABLE bronze_pickups AS SELECT * FROM read_csv('{RAW}/pickups.csv', all_varchar=true)")
    con.execute(f"CREATE OR REPLACE TABLE dim_product AS SELECT * FROM read_csv('{RAW}/products.csv', types={{'sku':'VARCHAR'}})")


def build_silver_events(con):
    """Silver: union both platforms, drop retry duplicates, re-date late arrivals, stitch identity."""
    con.execute("""
    CREATE OR REPLACE TABLE stg_events AS
    SELECT *, CAST(event_ts AS DATE) AS event_date,
           CAST(event_ts AS DATE) <> landed_date AS is_late_arrival
    FROM (SELECT * FROM bronze_web UNION ALL BY NAME SELECT * FROM bronze_app)
    QUALIFY row_number() OVER (PARTITION BY platform, device_id, session_id, event_name, event_ts, sku) = 1
    """)
    # identity graph: any device that was ever logged in maps to that customer (cookie + app id -> customer)
    con.execute("""
    CREATE OR REPLACE TABLE identity_map AS
    SELECT device_id, platform, any_value(customer_id) AS customer_id, count(DISTINCT customer_id) AS n_customers
    FROM stg_events WHERE customer_id IS NOT NULL
    GROUP BY 1, 2
    """)
    con.execute("""
    CREATE OR REPLACE TABLE silver_events AS
    SELECT e.* EXCLUDE (customer_id),
           coalesce(e.customer_id, m.customer_id) AS customer_id,
           e.customer_id IS NULL AND m.customer_id IS NOT NULL AS stitched
    FROM stg_events e LEFT JOIN identity_map m USING (device_id, platform)
    """)


def build_silver_orders(con):
    """Silver: typed orders; quarantine rows with a missing customer_id instead of dropping them silently."""
    con.execute("""
    CREATE OR REPLACE TABLE silver_orders AS
    SELECT order_id, nullif(customer_id, '') AS customer_id, CAST(order_ts AS TIMESTAMPTZ) AS order_ts,
           CAST(CAST(order_ts AS TIMESTAMPTZ) AS DATE) AS order_date,
           channel, fulfillment, nullif(store_id, '') AS store_id, CAST(order_total AS DOUBLE) AS order_total
    FROM bronze_orders
    """)
    con.execute("CREATE OR REPLACE TABLE quarantine_orders AS SELECT * FROM silver_orders WHERE customer_id IS NULL")
    con.execute("""
    CREATE OR REPLACE TABLE silver_pickups AS
    SELECT order_id, store_id, CAST(ready_ts AS TIMESTAMPTZ) AS ready_ts,
           CAST(nullif(picked_up_ts, '') AS TIMESTAMPTZ) AS picked_up_ts
    FROM bronze_pickups
    """)


def export_lake(con):
    """Write silver events as Parquet partitioned by event_date and sorted by customer_id
    (the local equivalent of a BigQuery table partitioned by date and clustered by customer)."""
    if os.path.exists(LAKE):
        shutil.rmtree(LAKE)
    os.makedirs(LAKE)
    con.execute(f"""
    COPY (SELECT * FROM silver_events ORDER BY event_date, customer_id)
    TO '{LAKE}/events' (FORMAT PARQUET, PARTITION_BY (event_date))
    """)


def build_gold(con):
    """Gold: customer journey marts used by analysts and dashboards."""
    con.execute("""
    CREATE OR REPLACE TABLE gold_sessions AS
    SELECT platform, session_id, device_id, any_value(customer_id) AS customer_id,
           any_value(device_category) AS device_category, any_value(medium) AS medium,
           min(event_ts) AS session_start, min(event_date) AS session_date,
           max(event_name = 'search')::INT AS did_search,
           max(event_name = 'view_item')::INT AS did_view,
           max(event_name = 'add_to_cart')::INT AS did_cart,
           max(event_name = 'begin_checkout')::INT AS did_checkout,
           max(event_name = 'purchase')::INT AS did_purchase,
           any_value(sku) AS sku
    FROM silver_events WHERE session_id <> 1
    GROUP BY 1, 2, 3
    """)
    con.execute("""
    CREATE OR REPLACE TABLE gold_funnel AS
    SELECT platform, device_category, count(*) AS sessions,
           sum(did_view) AS viewed, sum(did_cart) AS carted, sum(did_checkout) AS checked_out,
           sum(did_purchase) AS purchased,
           round(sum(did_purchase) / count(*), 4) AS conversion_rate
    FROM gold_sessions GROUP BY ALL ORDER BY platform, device_category
    """)
    con.execute("""
    CREATE OR REPLACE TABLE gold_cart_abandonment AS
    SELECT p.department, sum(did_cart) AS carts, sum(did_cart * (1 - did_purchase)) AS abandoned,
           round(sum(did_cart * (1 - did_purchase)) / nullif(sum(did_cart), 0), 4) AS abandonment_rate,
           round(sum(did_cart * (1 - did_purchase) * p.price), 2) AS abandoned_value
    FROM gold_sessions s JOIN dim_product p USING (sku)
    GROUP BY 1 ORDER BY abandoned_value DESC
    """)
    con.execute("""
    CREATE OR REPLACE TABLE gold_cross_device AS
    WITH buyers AS (
      SELECT customer_id, min(session_start) FILTER (WHERE did_purchase = 1) AS first_purchase
      FROM gold_sessions WHERE customer_id IS NOT NULL GROUP BY 1 HAVING first_purchase IS NOT NULL),
    paths AS (
      SELECT b.customer_id,
             count(DISTINCT s.platform) FILTER (WHERE s.session_start <= b.first_purchase) AS platforms_before_buy,
             max(s.platform = 'web' AND s.customer_id IS NOT NULL AND s.did_purchase = 0) AS browsed_web
      FROM buyers b JOIN gold_sessions s USING (customer_id) GROUP BY 1)
    SELECT count(*) AS buyers,
           sum((platforms_before_buy > 1)::INT) AS cross_device_buyers,
           round(sum((platforms_before_buy > 1)::INT) / count(*), 4) AS cross_device_share
    FROM paths
    """)
    con.execute("""
    CREATE OR REPLACE TABLE gold_bopis_pickup AS
    SELECT store_id, count(*) AS bopis_orders,
           round(avg(date_diff('minute', ready_ts, picked_up_ts)) / 60, 1) AS avg_hours_to_pickup,
           round(avg((picked_up_ts IS NOT NULL AND date_diff('hour', ready_ts, picked_up_ts) <= 24)::INT), 4) AS picked_within_24h,
           sum((picked_up_ts IS NULL)::INT) AS never_picked_up
    FROM silver_pickups GROUP BY 1 ORDER BY picked_within_24h
    """)
    con.execute("""
    CREATE OR REPLACE TABLE gold_revenue_recon AS
    WITH tracked AS (
      SELECT event_date AS d, transaction_id, revenue FROM silver_events WHERE event_name = 'purchase'),
    oms AS (SELECT order_date AS d, order_id, order_total FROM silver_orders WHERE channel IN ('web','app'))
    SELECT coalesce(o.d, t.d) AS day,
           round(sum(o.order_total), 2) AS oms_revenue,
           round(sum(t.revenue) FILTER (WHERE o.order_id IS NOT NULL), 2) AS tracked_matched_revenue,
           count(o.order_id) AS oms_orders,
           count(t.transaction_id) FILTER (WHERE o.order_id IS NOT NULL) AS tracked_orders,
           count(o.order_id) FILTER (WHERE t.transaction_id IS NULL) AS untracked_orders,
           count(t.transaction_id) FILTER (WHERE o.order_id IS NULL) AS phantom_purchases
    FROM oms o FULL OUTER JOIN tracked t ON o.order_id = t.transaction_id
    GROUP BY 1 ORDER BY 1
    """)


def build_tag_health(con):
    """Tag monitoring: daily purchase-tag coverage by platform vs the order system, with an alert flag."""
    con.execute("""
    CREATE OR REPLACE TABLE gold_tag_health AS
    WITH tracked AS (SELECT DISTINCT transaction_id FROM silver_events WHERE event_name = 'purchase')
    SELECT o.order_date AS day, o.channel AS platform, count(*) AS oms_orders,
           count(t.transaction_id) AS tagged_orders,
           round(count(t.transaction_id) / count(*), 4) AS tag_coverage,
           count(t.transaction_id) / count(*) < 0.95 AS alert
    FROM silver_orders o LEFT JOIN tracked t ON t.transaction_id = o.order_id
    WHERE o.channel IN ('web', 'app')
    GROUP BY 1, 2 ORDER BY 1, 2
    """)


def write_run_metadata(con, run_id, started_at, row_counts):
    """Metadata captured on every run: table, rows, sources and run id, so any number can be traced."""
    con.execute("""CREATE TABLE IF NOT EXISTS etl_run_metadata (
        run_id VARCHAR, started_at TIMESTAMPTZ, table_name VARCHAR, row_count BIGINT, source VARCHAR)""")
    sources = {"bronze_web": "data/raw/web_events/*.jsonl", "bronze_app": "data/raw/app_events/*.jsonl",
               "bronze_orders": "data/raw/orders.csv", "silver_events": "bronze_web + bronze_app",
               "silver_orders": "bronze_orders", "gold_sessions": "silver_events",
               "gold_revenue_recon": "silver_events + silver_orders", "gold_tag_health": "silver_events + silver_orders"}
    for t, n in row_counts.items():
        con.execute("INSERT INTO etl_run_metadata VALUES (?, ?, ?, ?, ?)", [run_id, started_at, t, n, sources.get(t, "")])
