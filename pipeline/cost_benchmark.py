"""Cost benchmark: how much data a typical analyst query reads with and without partition pruning
and column selection. BigQuery bills on bytes scanned, so this is the number that drives cost."""
import glob, json, os, time
import duckdb

ROOT = os.path.join(os.path.dirname(__file__), "..")
LAKE = os.path.join(ROOT, "data", "lake", "events")


def size(paths):
    return sum(os.path.getsize(p) for p in paths)


def main():
    files = glob.glob(f"{LAKE}/**/*.parquet", recursive=True)
    total = size(files)
    last7 = [f for f in files if any(f"event_date=2026-11-{d}" in f for d in range(24, 31))]
    con = duckdb.connect()
    # unoptimized: read the whole table, every column
    t0 = time.time()
    full = con.execute(f"""SELECT * FROM read_parquet('{LAKE}/**/*.parquet', hive_partitioning=true)""").df()
    full_rev = full[(full.event_name == 'purchase') & (full.event_date.astype(str) >= '2026-11-24')].revenue.sum()
    t_full = time.time() - t0
    # optimized: partition filter + only the columns needed
    t0 = time.time()
    opt_rev = con.execute(f"""SELECT sum(revenue) FROM read_parquet('{LAKE}/**/*.parquet', hive_partitioning=true)
                             WHERE event_date >= DATE '2026-11-24' AND event_name = 'purchase'""").fetchone()[0]
    t_opt = time.time() - t0
    cols = con.execute(f"SELECT * FROM parquet_metadata('{LAKE}/**/*.parquet')").df()
    cols["date"] = cols.file_name.str.extract(r"event_date=([0-9-]+)")[0]
    needed = cols[(cols.date >= "2026-11-24") & (cols.path_in_schema.isin(["revenue", "event_name"]))]
    opt_bytes = int(needed.total_compressed_size.sum())
    result = {
        "query": "Online purchase revenue, last 7 days",
        "full_scan_bytes": int(total), "partition_pruned_bytes": int(size(last7)), "pruned_and_column_bytes": opt_bytes,
        "bytes_reduction_pct": round(100 * (1 - opt_bytes / total), 1),
        "full_scan_seconds": round(t_full, 3), "optimized_seconds": round(t_opt, 3),
        "same_answer": bool(abs(full_rev - opt_rev) < 0.01), "revenue": round(float(opt_rev), 2),
    }
    os.makedirs(os.path.join(ROOT, "reports"), exist_ok=True)
    json.dump(result, open(os.path.join(ROOT, "reports", "cost_benchmark.json"), "w"), indent=2)
    print(result)
    return result


if __name__ == "__main__":
    main()
