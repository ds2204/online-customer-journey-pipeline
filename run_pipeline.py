"""Run the full pipeline locally in dependency order (same tasks the Airflow DAG schedules)."""
import json, os, sys, time
sys.path.insert(0, os.path.dirname(__file__))
from pipeline import tasks, quality

def main():
    t0 = time.time()
    con = tasks.connect()
    log = {}
    log["bronze_web_rows"] = tasks.ingest_web(con)
    log["bronze_app_rows"] = tasks.ingest_app(con)
    log["schema_drift"] = tasks.detect_app_schema_drift()
    tasks.ingest_oms(con)
    tasks.build_silver_events(con)
    tasks.build_silver_orders(con)
    tasks.export_lake(con)
    tasks.build_gold(con)
    tasks.build_tag_health(con)
    from datetime import datetime, timezone
    run_id = datetime.now(timezone.utc).strftime("run_%Y%m%dT%H%M%S")
    counts = {t: con.execute(f"SELECT count(*) FROM {t}").fetchone()[0] for t in
              ["bronze_web", "bronze_app", "bronze_orders", "silver_events", "silver_orders",
               "gold_sessions", "gold_revenue_recon", "gold_tag_health"]}
    tasks.write_run_metadata(con, run_id, datetime.now(timezone.utc), counts)
    log["run_id"], log["row_counts"] = run_id, counts
    results = quality.run_checks(con, log)
    log["quality"] = results
    log["runtime_seconds"] = round(time.time() - t0, 1)
    os.makedirs("reports", exist_ok=True)
    with open("reports/run_log.json", "w") as f:
        json.dump(log, f, indent=2, default=str)
    failed = [r for r in results if r["status"] == "FAIL"]
    for r in results:
        print(f"[{r['status']}] {r['check']}: {r['detail']}")
    print(f"done in {log['runtime_seconds']}s; {len(results) - len(failed)}/{len(results)} checks passed")
    sys.exit(1 if failed else 0)

if __name__ == "__main__":
    main()
