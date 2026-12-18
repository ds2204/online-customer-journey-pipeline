import os, sys
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from api.app import app  # noqa: E402

client = TestClient(app)


def test_health():
    r = client.get("/health")
    assert r.status_code == 200 and r.json()["status"] == "ok"


def test_journey_for_known_customer():
    r = client.get("/customers/C000001/journey")
    assert r.status_code == 200
    assert r.json()["customer_id"] == "C000001" and len(r.json()["sessions"]) > 0


def test_unknown_customer_404():
    assert client.get("/customers/NOPE/journey").status_code == 404


def test_funnel_filter():
    rows = client.get("/metrics/funnel", params={"platform": "app"}).json()
    assert rows and all(r["platform"] == "app" for r in rows)


def test_tag_alerts():
    rows = client.get("/metrics/tag-health", params={"alerts_only": True}).json()
    assert {r["day"] for r in rows} == {"2026-11-18", "2026-11-19"}


def test_quality_endpoint():
    checks = client.get("/quality/latest").json()["checks"]
    assert all(c["status"] == "PASS" for c in checks)
