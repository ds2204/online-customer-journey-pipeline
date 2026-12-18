"""Spark and DuckDB must agree. Skipped unless RUN_SPARK=1 (Spark needs Java and takes ~30s)."""
import os, sys
import duckdb, pytest

ROOT = os.path.join(os.path.dirname(__file__), "..")
sys.path.insert(0, ROOT)


@pytest.mark.skipif(os.environ.get("RUN_SPARK") != "1", reason="set RUN_SPARK=1 to run Spark parity")
def test_spark_batch_matches_duckdb():
    from spark import stitch_events_job
    stats = stitch_events_job.main()
    con = duckdb.connect(os.path.join(ROOT, "data", "warehouse.duckdb"), read_only=True)
    rows, stitched = con.execute("SELECT count(*), sum(stitched::INT) FROM silver_events").fetchone()
    assert stats["silver_rows"] == rows and stats["stitched_rows"] == stitched


@pytest.mark.skipif(os.environ.get("RUN_SPARK") != "1", reason="set RUN_SPARK=1 to run Spark parity")
def test_streaming_matches_batch_for_web():
    from spark import stream_events_job
    stats = stream_events_job.main()
    con = duckdb.connect(os.path.join(ROOT, "data", "warehouse.duckdb"), read_only=True)
    web = con.execute("SELECT count(*) FROM silver_events WHERE platform = 'web'").fetchone()[0]
    assert stats["streamed_rows"] == web and stats["micro_batches"] > 1
