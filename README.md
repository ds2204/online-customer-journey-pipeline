# Online Customer Journey Pipeline

Stitches web and app clickstream, order-system data and in-store pickups (BOPIS) into one customer journey,
then proves every run is correct with 12 quality gates. Built to mirror the work of an online data engineering
team: ETL from many sources, identity stitching, tag monitoring, and keeping warehouse cost low.

**Results page:** `docs/index.html` (publish with GitHub Pages: Settings → Pages → `/docs`).

> All data is synthetic. Defects are planted on purpose (retry duplicates, late events, schema drift,
> a 2-day broken purchase tag, test transactions, null keys) so each check has something real to catch.

## What it does

| Layer | What happens |
|---|---|
| Land | Web events (GA4-style nested JSON), app events (flatter camelCase schema), orders, BOPIS pickups, catalog. ~418K raw events, 30 days. |
| Bronze | Flatten nested `event_params` / `items`, keep landing date, detect and handle app schema drift (`deviceType` → `device_type`). |
| Silver | Drop client retry duplicates, re-date late-arriving events, stitch cookies and app IDs to customers (one device → one customer), quarantine orders with null keys. |
| Gold | Sessions, funnel by platform/device, cart abandonment by department, cross-device buyers, BOPIS pickup times by store, daily revenue reconciliation, purchase-tag health. |
| Serve | FastAPI data access API, Parquet lake partitioned by date and sorted by customer. |

## Results (from the latest run)

- **12/12 quality gates pass**, each matched against the planted defect count (6,152 duplicates removed of 6,152 planted; 3,314 late events re-dated).
- **Broken tag caught:** web purchase-tag coverage fell to 64.7% on Nov 18–19; the TAG-001 alert fired on exactly those two days.
- **Stitching:** anonymous events fell from 59.1% to 18.7%; 11.1% of buyers used both web and app before buying.
- **$0.00 revenue gap** between tracked purchases and the order system on matched orders; 432 untracked orders and 25 test transactions flagged.
- **Cost:** the same 7-day revenue answer from 99.3% fewer bytes (partition pruning + column selection).
- **PySpark parity:** the Spark batch job produces the same silver rows and stitched rows as DuckDB; the Structured Streaming job (2-day watermark, checkpointed micro-batches) matches batch for the web feed.

## Run it

```bash
pip install -r requirements.txt
python pipeline/generate_data.py      # synthetic data with planted defects
python run_pipeline.py                # bronze → silver → gold + quality gates (exit 1 if any fail)
python pipeline/cost_benchmark.py     # bytes scanned: full scan vs partition + column pruning
RUN_SPARK=1 pytest -q                 # 16 tests: pipeline, API, Spark batch + streaming parity
uvicorn api.app:app --reload          # then open http://127.0.0.1:8000/docs
```

Spark jobs: `python spark/stitch_events_job.py` (Dataproc-style batch) and `python spark/stream_events_job.py`
(Structured Streaming). Both need Java 17.

## BigQuery

`bigquery/ddl_and_queries.sql` has the BigQuery Standard SQL version: a table partitioned by `DATE(event_ts)` and
clustered by `customer_id, event_name`, and GA4 stitching with `UNNEST(event_params)`.
`bigquery/run_on_bigquery.sh` loads the silver table into your project (works on the free sandbox) and compares
bytes processed with and without the partition filter using free dry runs.

## Orchestration and CI

- `dags/online_customer_journey_dag.py`: Airflow DAG (Cloud Composer-ready), daily, retries, quality gates as the last task so bad data never reaches dashboards.
- `run_pipeline.py`: runs the same tasks locally in dependency order.
- `.github/workflows/ci.yml`: on every push, generates data, runs the pipeline, the cost benchmark and all tests.

## Metadata and rules

- `pipeline/rules.json`: every data quality and tag rule with table, severity and owner.
- `etl_run_metadata` table: run ID, table, row count and source for every run.

## Layout

```
pipeline/   generate_data.py, tasks.py, quality.py, rules.json, cost_benchmark.py
spark/      stitch_events_job.py, stream_events_job.py
api/        app.py (FastAPI)
dags/       online_customer_journey_dag.py
bigquery/   ddl_and_queries.sql, run_on_bigquery.sh
tests/      test_pipeline.py, test_api.py, test_spark_parity.py
docs/       index.html (results page)
```
