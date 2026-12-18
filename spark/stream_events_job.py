"""PySpark Structured Streaming job: treat the web landing folder as a live stream.

- Watermark of 2 days on event time, so late-arriving events (landed a day late) are still accepted.
- Retry duplicates dropped within the watermark using the event key.
- trigger(availableNow=True) processes everything that has landed, then stops (micro-batch, restartable
  from the checkpoint, so a crash never double-counts).
"""
import os, shutil
from pyspark.sql import SparkSession, functions as F, types as T

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
SRC = os.path.join(ROOT, "data", "raw", "web_events")
OUT = os.path.join(ROOT, "data", "stream_silver_web")
CKPT = os.path.join(ROOT, "data", "_checkpoints", "web")

SCHEMA = T.StructType([
    T.StructField("event_name", T.StringType()), T.StructField("event_timestamp", T.LongType()),
    T.StructField("user_pseudo_id", T.StringType()), T.StructField("user_id", T.StringType()),
    T.StructField("event_params", T.ArrayType(T.StructType([
        T.StructField("key", T.StringType()),
        T.StructField("value", T.StructType([T.StructField("int_value", T.LongType()),
                                             T.StructField("string_value", T.StringType())]))]))),
    T.StructField("items", T.ArrayType(T.StructType([T.StructField("item_id", T.StringType()),
                                                     T.StructField("price", T.DoubleType()),
                                                     T.StructField("quantity", T.IntegerType())]))),
])


def main(reset=True):
    if reset:
        for p in (OUT, CKPT):
            shutil.rmtree(p, ignore_errors=True)
    spark = (SparkSession.builder.appName("stream_web_events").master("local[2]")
             .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    stream = (spark.readStream.schema(SCHEMA).option("maxFilesPerTrigger", 3).json(SRC)
              .select("event_name", (F.col("event_timestamp") / 1_000_000).cast("timestamp").alias("event_ts"),
                      F.col("user_pseudo_id").alias("device_id"), F.col("user_id").alias("customer_id"),
                      F.expr("filter(event_params, p -> p.key = 'ga_session_id')[0].value.int_value").alias("session_id"),
                      F.col("items")[0]["item_id"].alias("sku"))
              .withWatermark("event_ts", "2 days")
              .dropDuplicates(["device_id", "session_id", "event_name", "event_ts", "sku"]))
    q = (stream.writeStream.format("parquet").option("path", OUT).option("checkpointLocation", CKPT)
         .outputMode("append").trigger(availableNow=True).start())
    q.awaitTermination()
    n = spark.read.parquet(OUT).count()
    batches = len(q.recentProgress)
    print({"streamed_rows": n, "micro_batches": batches})
    spark.stop()
    return {"streamed_rows": n, "micro_batches": batches}


if __name__ == "__main__":
    main()
