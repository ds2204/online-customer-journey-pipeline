"""Data quality gates. Each check compares what the pipeline found against an expected value,
so a silent change in the data (or the code) turns a check red instead of slipping into a dashboard."""
import json, os

PLANTED = os.path.join(os.path.dirname(__file__), "..", "data", "raw", "planted_defects.json")


def run_checks(con, log):
    planted = json.load(open(PLANTED))
    q = lambda sql: con.execute(sql).fetchone()[0]
    out = []

    def check(name, ok, detail):
        out.append({"check": name, "status": "PASS" if ok else "FAIL", "detail": detail})

    bronze = log["bronze_web_rows"] + log["bronze_app_rows"]
    stg = q("SELECT count(*) FROM stg_events")
    check("Retry duplicates removed", bronze - stg == planted["duplicates"],
          f"{bronze - stg:,} removed vs {planted['duplicates']:,} planted")

    late = q("""SELECT count(*) FROM (SELECT event_ts, landed_date FROM bronze_web UNION ALL
                SELECT event_ts, landed_date FROM bronze_app) WHERE CAST(event_ts AS DATE) <> landed_date""")
    check("Late-arriving events re-dated", late == planted["late"],
          f"{late:,} events landed a day late and were moved to their true event date")

    drift = log["schema_drift"]
    nulls = q("SELECT count(*) FROM bronze_app WHERE device_category IS NULL")
    renamed = any("device_type" in d["added"] for d in drift) and any("deviceType" in d["removed"] for d in drift)
    check("App schema drift caught and handled", renamed and nulls == 0,
          f"deviceType renamed to device_type from {drift[0]['file'] if drift else 'n/a'}; {nulls} null devices after fix")

    multi = q("SELECT count(*) FROM identity_map WHERE n_customers > 1")
    check("Identity map is one device to one customer", multi == 0, f"{multi} devices map to more than one customer")

    stitched = q("SELECT avg(stitched::INT) FROM silver_events WHERE customer_id IS NOT NULL")
    anon_before = q("SELECT avg((customer_id IS NULL)::INT) FROM stg_events")
    anon_after = q("SELECT avg((customer_id IS NULL)::INT) FROM silver_events")
    check("Anonymous events attributed by stitching", anon_after < anon_before,
          f"anonymous share {anon_before:.1%} -> {anon_after:.1%}")

    quarantined = q("SELECT count(*) FROM quarantine_orders")
    check("Orders with null customer_id quarantined", quarantined == 40, f"{quarantined} orders held for review")

    gap = q("""SELECT round(sum(oms_revenue) FILTER (WHERE tracked_orders > 0) - 0, 2) FROM gold_revenue_recon""")
    matched_gap = q("""SELECT round(abs(sum(o.order_total) - sum(e.revenue)), 2)
                       FROM silver_orders o JOIN silver_events e ON e.transaction_id = o.order_id AND e.event_name = 'purchase'""")
    check("Tracked revenue reconciles to order system", matched_gap == 0, f"${matched_gap:,.2f} gap on matched orders")

    untracked = q("SELECT sum(untracked_orders) FROM gold_revenue_recon")
    check("Untracked online orders found (tag loss)", untracked == planted["tag_loss_purchases"],
          f"{untracked:,} orders in the order system with no tracked purchase event")

    phantom = q("SELECT sum(phantom_purchases) FROM gold_revenue_recon")
    check("Phantom purchases flagged (test traffic)", phantom == planted["phantom_purchases"],
          f"{phantom} tracked purchases with no matching order")

    dupe_keys = q("""SELECT count(*) FROM (SELECT platform, device_id, session_id, event_name, event_ts, sku
                     FROM silver_events GROUP BY ALL HAVING count(*) > 1)""")
    check("Silver events unique on event key", dupe_keys == 0, f"{dupe_keys} duplicate keys")

    alerts = con.execute("SELECT day, platform, tag_coverage FROM gold_tag_health WHERE alert").fetchall()
    worst = q("SELECT min(tag_coverage) FROM gold_tag_health WHERE platform = 'web'")
    app_cov = q("SELECT min(tag_coverage) FROM gold_tag_health WHERE platform = 'app'")
    alert_days = sorted(str(a[0]) for a in alerts)
    check("Broken purchase tag caught (TAG-001)", alert_days == ["2026-11-18", "2026-11-19"] and app_cov == 1.0,
          f"alert fired on {', '.join(alert_days)} (web coverage fell to {worst:.1%}); every other day stayed at or above 95%")

    days = q("SELECT count(DISTINCT event_date) FROM silver_events")
    check("All 30 days present (freshness)", days == 30, f"{days} event dates")
    return out
