"""PySpark batch job (Dataproc-style): raw web + app events -> deduped, identity-stitched silver Parquet.

Same logic as the DuckDB silver step, written for Spark so it scales on Dataproc.
Run:  spark-submit spark/stitch_events_job.py  (or: python spark/stitch_events_job.py)
"""
import os, sys
from pyspark.sql import SparkSession, functions as F, Window

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
RAW = os.path.join(ROOT, "data", "raw")
OUT = os.path.join(ROOT, "data", "spark_silver")


def build(spark):
    web = (spark.read.json(f"{RAW}/web_events/")
           .withColumn("landed_date", F.to_date(F.regexp_extract(F.input_file_name(), r"dt=([0-9-]+)", 1)))
           .select(F.lit("web").alias("platform"), "event_name",
                   (F.col("event_timestamp") / 1_000_000).cast("timestamp").alias("event_ts"),
                   F.col("user_pseudo_id").alias("device_id"), F.col("user_id").alias("customer_id"),
                   F.expr("filter(event_params, p -> p.key = 'ga_session_id')[0].value.int_value").alias("session_id"),
                   F.col("items")[0]["item_id"].alias("sku"), "landed_date"))
    app = (spark.read.json(f"{RAW}/app_events/")
           .withColumn("landed_date", F.to_date(F.regexp_extract(F.input_file_name(), r"dt=([0-9-]+)", 1)))
           .select(F.lit("app").alias("platform"), F.col("eventName").alias("event_name"),
                   (F.col("eventTimeMs") / 1000).cast("timestamp").alias("event_ts"),
                   F.col("appInstanceId").alias("device_id"), F.col("customerId").alias("customer_id"),
                   F.col("sessionId").alias("session_id"), "sku", "landed_date"))
    events = web.unionByName(app)
    key = ["platform", "device_id", "session_id", "event_name", "event_ts", "sku"]
    deduped = events.dropDuplicates(key)
    identity = (deduped.where(F.col("customer_id").isNotNull())
                .groupBy("device_id", "platform").agg(F.first("customer_id").alias("mapped_customer_id")))
    silver = (deduped.join(identity, ["device_id", "platform"], "left")
              .withColumn("stitched", F.col("customer_id").isNull() & F.col("mapped_customer_id").isNotNull())
              .withColumn("customer_id", F.coalesce("customer_id", "mapped_customer_id")).drop("mapped_customer_id")
              .withColumn("event_date", F.to_date("event_ts")))
    return events, silver


def main():
    spark = (SparkSession.builder.appName("stitch_events").master("local[2]")
             .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    events, silver = build(spark)
    silver.repartition("event_date").write.mode("overwrite").partitionBy("event_date").parquet(OUT)
    stats = {"raw_rows": events.count(), "silver_rows": spark.read.parquet(OUT).count(),
             "stitched_rows": spark.read.parquet(OUT).where("stitched").count()}
    print(stats)
    spark.stop()
    return stats


if __name__ == "__main__":
    main()
