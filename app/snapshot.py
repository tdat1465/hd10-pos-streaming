import argparse
import os
from datetime import datetime, timezone
from functools import reduce

from pyspark.sql import SparkSession, Window, functions as F

from contracts import ANALYSIS_COLUMNS, MERCHANT_COLUMNS
from stream import filesystem, publish_directory


def daily_merchants(events):
    return (
        events.filter("status = 'success'")
        .withColumn("transaction_date", F.to_date("event_time"))
        .groupBy("transaction_date", "merchant_name")
        .agg(F.count("*").alias("transaction_count"), F.sum("amount_vnd").alias("total_vnd"))
        .withColumn("year", F.year("transaction_date"))
        .withColumn("month", F.month("transaction_date"))
        .withColumn("day", F.dayofmonth("transaction_date"))
        .select(*MERCHANT_COLUMNS)
    )


def diagnostics(events, min_group=20, large_vnd=10_000_000):
    clean = events.withColumn("geo", F.concat_ws(
        ", ", F.col("merchant_city"), F.when(F.length("merchant_state") > 0, F.col("merchant_state")),
    )).withColumn("local_hour", F.date_format("event_time", "HH")).withColumn(
        "day_type",
        F.when(F.dayofweek("event_time").isin(1, 7), "Weekend")
        .when(F.col("event_time").isNotNull(), "Weekday"),
    )
    overall = clean.filter("fraud_known").agg(
        F.avg((F.col("status") == "fraud").cast("double")).alias("baseline")
    ).first().baseline or 0.0

    def summarize(dimension, by):
        group = clean.withColumn("label", F.col(by)).filter(
            F.col("label").isNotNull() & (F.length("label") > 0)
        ).groupBy("label").agg(
            F.count("*").alias("attempts"),
            F.count(F.when(F.col("status") == "success", 1)).alias("successful"),
            F.count(F.when(F.col("status") == "fraud", 1)).alias("fraud"),
            F.count(F.when(F.col("fraud_known"), 1)).alias("labeled"),
            F.count(F.when(F.col("had_error"), 1)).alias("errors"),
            F.coalesce(F.sum("amount_vnd"), F.lit(0)).alias("total_vnd"),
            F.count(F.when(F.col("amount_vnd") >= large_vnd, 1)).alias("large_count"),
        ).withColumn("fraud_rate", F.when(F.col("labeled") > 0, F.col("fraud") / F.col("labeled")))
        if dimension == "Hour":
            # Include hours without activity in the descriptive baseline.
            hours = clean.sparkSession.range(24).select(F.format_string("%02d", "id").alias("label"))
            group = hours.join(group, "label", "left").fillna(
                0, ["attempts", "successful", "labeled", "fraud", "errors", "total_vnd", "large_count"]
            )
            all_hours = Window.partitionBy(F.lit(1))
            flag = F.col("attempts") > (
                F.avg("attempts").over(all_hours) + 2 * F.stddev_pop("attempts").over(all_hours)
            )
        elif dimension == "User":
            all_users = Window.partitionBy(F.lit(1))
            flag = ((F.col("fraud") > F.avg("fraud").over(all_users))
                    | (F.col("errors") > F.avg("errors").over(all_users)))
        else:
            flag = (F.col("labeled") >= min_group) & (F.col("fraud_rate") > overall * 2)
        return group.withColumn("dimension", F.lit(dimension)).withColumn(
            "flag", F.coalesce(flag, F.lit(False))
        ).select(*ANALYSIS_COLUMNS)

    bursts = clean.filter("user_id IS NOT NULL AND user_id <> '' AND event_time IS NOT NULL")
    five_minutes = Window.partitionBy("user_id").orderBy(
        F.unix_timestamp("event_time")
    ).rangeBetween(-300, 0)
    bursts = bursts.withColumn("window_count", F.count("*").over(five_minutes)).groupBy(
        F.col("user_id").alias("label")
    ).agg(F.max("window_count").alias("attempts")).filter("attempts >= 3").select(
        F.lit("User5m").alias("dimension"), "label", "attempts",
        F.lit(None).cast("long").alias("successful"), F.lit(None).cast("long").alias("labeled"),
        F.lit(None).cast("long").alias("fraud"),
        F.lit(None).cast("long").alias("errors"), F.lit(None).cast("decimal(34,0)").alias("total_vnd"),
        F.lit(None).cast("long").alias("large_count"), F.lit(None).cast("double").alias("fraud_rate"),
        F.lit(True).alias("flag"),
    )
    groups = [summarize(label, column) for label, column in (
        ("Hour", "local_hour"), ("City", "geo"), ("Merchant", "merchant_name"),
        ("DayType", "day_type"), ("User", "user_id"),
    )]
    return reduce(lambda left, right: left.unionByName(right), [*groups, bursts])


def read_committed(spark, root):
    fs, path = filesystem(spark, f"{root}/events")
    if not fs.exists(path):
        raise RuntimeError("Wait for the first committed Spark Streaming batch")
    batches = sorted(
        item.getPath().toString() for item in fs.listStatus(path)
        if item.isDirectory() and item.getPath().getName().startswith("batch-")
    )
    if not batches:
        raise RuntimeError("Wait for the first committed Spark Streaming batch")
    events = spark.read.parquet(*batches).withColumn("file", F.input_file_name())
    first = Window.partitionBy("transaction_id").orderBy("file")
    return events.withColumn("occurrence", F.row_number().over(first)).filter(
        "occurrence = 1"
    ).drop("file", "occurrence")


def write_csv(df, target, *order_by):
    (df.coalesce(1).sortWithinPartitions(*order_by).write.option("header", True)
     .option("escape", '"').option("quoteAll", True).csv(target))


def generate(events, destination, *, min_group=20, large_vnd=10_000_000):
    events.persist()
    try:
        write_csv(daily_merchants(events), f"{destination}/merchants", "transaction_date", "merchant_name")
        write_csv(diagnostics(events, min_group, large_vnd), f"{destination}/analysis", "dimension", "label")
    finally:
        events.unpersist()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--min-group", type=int, default=20)
    parser.add_argument("--large-vnd", type=int, default=10_000_000)
    args = parser.parse_args()
    if args.min_group < 1 or args.large_vnd < 1:
        parser.error("thresholds must be positive")
    root = os.getenv("DATA_ROOT", "hdfs://namenode:8020/pos").rstrip("/")
    spark = SparkSession.builder.appName("POS Power BI snapshot").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.sparkContext.setLogLevel("WARN")
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    destination = f"{root}/reports/run-{stamp}"
    try:
        events = read_committed(spark, root)
        publish_directory(spark, destination, lambda staging: generate(
            events, staging, min_group=args.min_group, large_vnd=args.large_vnd,
        ))
        print(f"snapshot={destination}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
