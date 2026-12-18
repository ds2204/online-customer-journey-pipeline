"""Data access API (FastAPI) over the gold marts.

Run:  uvicorn api.app:app --reload   then open http://127.0.0.1:8000/docs
"""
import json, os
import duckdb
from fastapi import FastAPI, HTTPException

ROOT = os.path.join(os.path.dirname(__file__), "..")
DB = os.path.join(ROOT, "data", "warehouse.duckdb")
app = FastAPI(title="Online Customer Journey API", version="1.0")


def rows(sql, params=None):
    con = duckdb.connect(DB, read_only=True)
    try:
        cur = con.execute(sql, params or [])
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]
    finally:
        con.close()


@app.get("/health")
def health():
    last = rows("SELECT run_id, max(started_at) AS started_at FROM etl_run_metadata GROUP BY 1 ORDER BY 2 DESC LIMIT 1")
    return {"status": "ok", "last_run": last[0] if last else None}


@app.get("/customers/{customer_id}/journey")
def journey(customer_id: str):
    sessions = rows("""SELECT platform, device_category, session_start, did_search, did_view, did_cart,
                              did_checkout, did_purchase, sku
                       FROM gold_sessions WHERE customer_id = ? ORDER BY session_start""", [customer_id])
    if not sessions:
        raise HTTPException(status_code=404, detail="customer not found")
    orders = rows("SELECT order_id, order_ts, channel, fulfillment, order_total FROM silver_orders WHERE customer_id = ? ORDER BY order_ts", [customer_id])
    return {"customer_id": customer_id, "platforms": sorted({s["platform"] for s in sessions}),
            "sessions": sessions, "orders": orders}


@app.get("/metrics/funnel")
def funnel(platform: str | None = None):
    if platform:
        return rows("SELECT * FROM gold_funnel WHERE platform = ?", [platform])
    return rows("SELECT * FROM gold_funnel")


@app.get("/metrics/tag-health")
def tag_health(alerts_only: bool = False):
    where = "WHERE alert" if alerts_only else ""
    return rows(f"SELECT * FROM gold_tag_health {where} ORDER BY day, platform")


@app.get("/quality/latest")
def quality():
    with open(os.path.join(ROOT, "reports", "run_log.json")) as f:
        log = json.load(f)
    return {"run_id": log.get("run_id"), "checks": log["quality"]}
