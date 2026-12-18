import json, os, sys
import duckdb, pytest

ROOT = os.path.join(os.path.dirname(__file__), "..")
sys.path.insert(0, ROOT)
DB = os.path.join(ROOT, "data", "warehouse.duckdb")


@pytest.fixture(scope="module")
def con():
    c = duckdb.connect(DB, read_only=True)
    yield c
    c.close()


def test_all_quality_gates_pass():
    log = json.load(open(os.path.join(ROOT, "reports", "run_log.json")))
    assert all(r["status"] == "PASS" for r in log["quality"]), log["quality"]


def test_no_duplicate_events(con):
    n = con.execute("""SELECT count(*) FROM (SELECT platform, device_id, session_id, event_name, event_ts, sku
                       FROM silver_events GROUP BY ALL HAVING count(*) > 1)""").fetchone()[0]
    assert n == 0


def test_stitching_never_overwrites_logged_in_customer(con):
    n = con.execute("SELECT count(*) FROM silver_events s JOIN stg_events g USING (platform, device_id, session_id, event_name, event_ts, sku) "
                    "WHERE g.customer_id IS NOT NULL AND s.customer_id <> g.customer_id").fetchone()[0]
    assert n == 0


def test_funnel_is_monotonic(con):
    for sessions, viewed, carted, checked_out, purchased in con.execute(
            "SELECT sessions, viewed, carted, checked_out, purchased FROM gold_funnel").fetchall():
        assert sessions >= viewed >= carted >= checked_out >= purchased


def test_revenue_reconciles_on_matched_orders(con):
    gap = con.execute("""SELECT abs(sum(o.order_total) - sum(e.revenue)) FROM silver_orders o
                         JOIN silver_events e ON e.transaction_id = o.order_id AND e.event_name = 'purchase'""").fetchone()[0]
    assert round(gap, 2) == 0


def test_tag_outage_alert_fires_only_on_outage_days(con):
    days = [str(r[0]) for r in con.execute("SELECT day FROM gold_tag_health WHERE alert ORDER BY day").fetchall()]
    assert days == ["2026-11-18", "2026-11-19"]


def test_metadata_written_for_every_run(con):
    n = con.execute("SELECT count(DISTINCT table_name) FROM etl_run_metadata").fetchone()[0]
    assert n >= 8


def test_cost_benchmark_same_answer_less_data():
    r = json.load(open(os.path.join(ROOT, "reports", "cost_benchmark.json")))
    assert r["same_answer"] and r["pruned_and_column_bytes"] < r["full_scan_bytes"]
