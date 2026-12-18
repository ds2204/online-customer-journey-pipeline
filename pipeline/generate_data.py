"""Generate synthetic omnichannel retail data (web + app clickstream, orders, BOPIS pickups, catalog).

All data is synthetic. Defects are planted on purpose so the quality gates have something real to catch:
  - duplicate events from client retries (~1.5%)
  - late-arriving events landed in the next day's file (~0.8%)
  - app schema drift: field `deviceType` renamed to `device_type` from day 21
  - orders with no tracked purchase event (ad blockers ~1.5%, plus a 2-day broken-tag outage on Nov 18-19)
  - purchase events whose transaction_id is not in the order system
  - a few orders with a null customer_id
"""
import json, random, os, csv
from datetime import datetime, timedelta, timezone
import numpy as np

SEED = 7
DAYS = 30
START = datetime(2026, 11, 1, tzinfo=timezone.utc)
N_CUSTOMERS = 40_000
N_SESSIONS = 120_000
OUT = os.path.join(os.path.dirname(__file__), "..", "data", "raw")

DEPTS = {
    "Tools": ["Power Drills", "Saws", "Hand Tools"],
    "Appliances": ["Refrigerators", "Washers", "Microwaves"],
    "Paint": ["Interior Paint", "Exterior Paint", "Brushes"],
    "Garden": ["Mowers", "Plants", "Soil"],
    "Lighting": ["Ceiling Fans", "Bulbs", "Lamps"],
}
PRICE = {"Tools": (25, 400), "Appliances": (150, 2200), "Paint": (12, 70), "Garden": (8, 600), "Lighting": (5, 350)}
TAG_OUTAGE_DAYS = (17, 18)  # a broken web purchase tag release on Nov 18-19
STORES = [f"S{n:04d}" for n in range(101, 141)]
MEDIUMS = ["organic", "cpc", "email", "direct", "referral"]


def main():
    rng = np.random.default_rng(SEED)
    random.seed(SEED)
    os.makedirs(OUT, exist_ok=True)
    for sub in ("web_events", "app_events"):
        os.makedirs(os.path.join(OUT, sub), exist_ok=True)

    # catalog
    products = []
    sku = 100000
    for dept, cats in DEPTS.items():
        for cat in cats:
            for _ in range(40):
                lo, hi = PRICE[dept]
                products.append({"sku": str(sku), "department": dept, "category": cat,
                                 "price": round(float(rng.uniform(lo, hi)), 2)})
                sku += 1
    with open(os.path.join(OUT, "products.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["sku", "department", "category", "price"])
        w.writeheader(); w.writerows(products)

    # customers: each has a web cookie, some also an app install id (cross-device)
    customers = []
    for i in range(N_CUSTOMERS):
        cid = f"C{i:06d}"
        customers.append({
            "customer_id": cid,
            "web_cookie": f"ck.{rng.integers(10**9, 10**10)}",
            "app_id": f"app.{rng.integers(10**9, 10**10)}" if rng.random() < 0.35 else None,
            "home_store": random.choice(STORES),
        })

    events = {"web": {d: [] for d in range(DAYS + 1)}, "app": {d: [] for d in range(DAYS + 1)}}
    orders, pickups = [], []
    order_n = 0

    for s in range(N_SESSIONS):
        c = customers[int(rng.integers(0, N_CUSTOMERS))]
        platform = "app" if (c["app_id"] and rng.random() < 0.45) else "web"
        day = int(rng.integers(0, DAYS))
        t = START + timedelta(days=day, seconds=int(rng.integers(6 * 3600, 23 * 3600)))
        logged_in = rng.random() < (0.85 if platform == "app" else 0.30)
        device = "mobile" if platform == "app" else random.choice(["desktop", "mobile", "tablet"])
        medium = random.choice(MEDIUMS)
        session_id = int(rng.integers(10**8, 10**9))
        p = random.choice(products)

        steps = ["session_start", "search", "view_item"]
        r = rng.random()
        if r < 0.38: steps.append("add_to_cart")
        if r < 0.20: steps.append("begin_checkout")
        if r < 0.11: steps.append("purchase")
        if rng.random() < 0.25: steps.remove("search")  # direct landing on product page

        qty = int(rng.integers(1, 4))
        fulfillment = random.choices(["ship", "bopis"], weights=[0.6, 0.4])[0]
        txn = None
        for step in steps:
            t = t + timedelta(seconds=int(rng.integers(10, 240)))
            ev = {"event_name": step, "ts": t, "session_id": session_id,
                  "logged_in": bool(logged_in or step == "purchase"), "device": device,
                  "medium": medium, "sku": p["sku"], "price": p["price"], "qty": qty}
            if step == "purchase":
                order_n += 1
                txn = f"T{order_n:07d}"
                ev["transaction_id"] = txn
                ev["value"] = round(p["price"] * qty, 2)
                ev["fulfillment"] = fulfillment
            events[platform][day].append((c, platform, ev))

        if txn:
            # order system of record
            store = c["home_store"] if fulfillment == "bopis" else None
            orders.append({"order_id": txn, "customer_id": c["customer_id"], "order_ts": t.isoformat(),
                           "channel": platform, "fulfillment": fulfillment, "store_id": store or "",
                           "order_total": round(p["price"] * qty, 2)})
            if fulfillment == "bopis":
                ready = t + timedelta(minutes=int(rng.gamma(2.0, 45)))
                picked = ready + timedelta(hours=float(rng.gamma(1.4, 14))) if rng.random() < 0.93 else None
                pickups.append({"order_id": txn, "store_id": store, "ready_ts": ready.isoformat(),
                                "picked_up_ts": picked.isoformat() if picked else ""})

    # orders placed in store/phone that never hit tracking: plain OMS-only orders
    for _ in range(1200):
        c = customers[int(rng.integers(0, N_CUSTOMERS))]
        order_n += 1
        p = random.choice(products)
        t = START + timedelta(days=int(rng.integers(0, DAYS)), hours=int(rng.integers(8, 21)))
        orders.append({"order_id": f"T{order_n:07d}", "customer_id": c["customer_id"], "order_ts": t.isoformat(),
                       "channel": "store", "fulfillment": "in_store", "store_id": c["home_store"],
                       "order_total": round(p["price"], 2)})

    # defect: null customer ids on a few orders
    for o in random.sample(orders, 40):
        o["customer_id"] = ""

    planted = {"duplicates": 0, "late": 0, "tag_loss_purchases": 0, "phantom_purchases": 0}
    landed = {"web": {}, "app": {}}
    # write events with defects
    for platform in ("web", "app"):
        for day, rows in events[platform].items():
            if not rows: continue
            out_rows = []
            for c, plat, ev in rows:
                ident = c["web_cookie"] if plat == "web" else c["app_id"]
                if ev["event_name"] == "purchase" and plat == "web" and random.random() < (0.35 if day in TAG_OUTAGE_DAYS else 0.015):
                    planted["tag_loss_purchases"] += 1  # ad blocker: purchase never tracked
                    continue
                rec = to_record(plat, ident, c["customer_id"] if ev["logged_in"] else None, ev, day)
                out_rows.append((day, rec))
                if random.random() < 0.015:
                    out_rows.append((day, rec)); planted["duplicates"] += 1
            for d, rec in out_rows:
                land = d
                if random.random() < 0.008 and d < DAYS - 1:
                    land = d + 1; planted["late"] += 1
                landed[platform].setdefault(land, []).append(rec)
    # phantom purchases: tracked but never reached the order system (test/QA traffic)
    for i in range(25):
        c = customers[i]
        ev = {"event_name": "purchase", "ts": START + timedelta(days=3, hours=i % 20), "session_id": 1, "logged_in": True,
              "device": "desktop", "medium": "direct", "sku": products[0]["sku"], "price": 1.0, "qty": 1,
              "transaction_id": f"TEST{i:04d}", "value": 1.0, "fulfillment": "ship"}
        landed["web"].setdefault(3, []).append(to_record("web", c["web_cookie"], c["customer_id"], ev, 3))
        planted["phantom_purchases"] += 1

    for platform in ("web", "app"):
        for d, recs in landed[platform].items():
            fn = os.path.join(OUT, f"{platform}_events", f"dt={(START + timedelta(days=d)).date()}.jsonl")
            with open(fn, "a") as f:
                for rec in recs:
                    f.write(json.dumps(rec) + "\n")

    with open(os.path.join(OUT, "orders.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(orders[0].keys())); w.writeheader(); w.writerows(orders)
    with open(os.path.join(OUT, "pickups.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(pickups[0].keys())); w.writeheader(); w.writerows(pickups)
    with open(os.path.join(OUT, "planted_defects.json"), "w") as f:
        json.dump(planted, f, indent=2)
    print("generated", sum(1 for _ in orders), "orders;", planted)


def to_record(platform, ident, user_id, ev, day):
    """Web events follow a GA4-style nested schema; app events use a flatter camelCase schema."""
    micros = int(ev["ts"].timestamp() * 1_000_000)
    if platform == "web":
        params = [{"key": "ga_session_id", "value": {"int_value": ev["session_id"]}},
                  {"key": "medium", "value": {"string_value": ev["medium"]}}]
        rec = {"event_name": ev["event_name"], "event_timestamp": micros, "user_pseudo_id": ident,
               "user_id": user_id, "device": {"category": ev["device"]}, "event_params": params,
               "items": [{"item_id": ev["sku"], "price": ev["price"], "quantity": ev["qty"]}]}
        if ev["event_name"] == "purchase":
            rec["ecommerce"] = {"transaction_id": ev["transaction_id"], "purchase_revenue": ev["value"],
                                "fulfillment": ev["fulfillment"]}
        return rec
    rec = {"eventName": ev["event_name"], "eventTimeMs": micros // 1000, "appInstanceId": ident,
           "customerId": user_id, "sessionId": ev["session_id"], "sku": ev["sku"], "unitPrice": ev["price"],
           "quantity": ev["qty"]}
    if day >= 20:
        rec["device_type"] = "mobile"  # schema drift: renamed field from day 21
    else:
        rec["deviceType"] = "mobile"
    if ev["event_name"] == "purchase":
        rec.update({"orderId": ev["transaction_id"], "orderValue": ev["value"], "fulfillment": ev["fulfillment"]})
    return rec


if __name__ == "__main__":
    main()
