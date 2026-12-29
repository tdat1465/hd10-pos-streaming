import os
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

from pyspark.sql import SparkSession, functions as F, types as T

from contracts import CSV_FIELDS
from fx import daily_rate

SCHEMA = T.StructType([
    T.StructField(field, T.StringType()) for field in (*CSV_FIELDS.values(), "transaction_id")
])


def classify(raw):
    df = raw.select(*(F.trim(F.col(field.name)).alias(field.name) for field in SCHEMA))
    wall_time = F.when(F.length("time") == 5, F.concat(F.col("time"), F.lit(":00"))).otherwise(
        F.col("time")
    )
    stamp = F.concat(
        F.col("year"), F.lit("-"), F.lpad("month", 2, "0"), F.lit("-"),
        F.lpad("day", 2, "0"), F.lit(" "), wall_time,
    )
    fraud = F.lower("is_fraud")
    error = F.coalesce(F.length("errors") > 0, F.lit(False))
    amount = F.regexp_replace("amount", r"[$,]", "")
    df = df.withColumn(
        "event_time",
        F.when(
            F.col("year").rlike(r"^\d{4}$") & F.col("month").rlike(r"^\d{1,2}$")
            & F.col("day").rlike(r"^\d{1,2}$"),
            F.try_to_timestamp(stamp, F.lit("yyyy-MM-dd HH:mm:ss")),
        ),
    ).withColumn(
        "amount_usd",
        F.when(amount.rlike(r"^[+-]?\d{1,14}(\.\d{1,2})?$"), amount.cast("decimal(16,2)")),
    )
    incomplete = (
        F.col("event_time").isNull() | F.col("amount_usd").isNull()
        | F.col("user_id").isNull() | (F.col("user_id") == "")
        | F.col("card").isNull() | (F.col("card") == "")
        | F.col("merchant_name").isNull() | (F.col("merchant_name") == "")
        | F.col("merchant_city").isNull() | (F.col("merchant_city") == "")
        | fraud.isNull() | ~fraud.isin("yes", "no")
    )
    return df.select(
        "transaction_id", "user_id", "card", "event_time", "merchant_name", "merchant_city",
        "merchant_state", "use_chip", "amount_usd",
        error.alias("had_error"),
        F.coalesce(fraud.isin("yes", "no"), F.lit(False)).alias("fraud_known"),
        F.when(fraud == "yes", "fraud").when(incomplete, "invalid")
        .when(error, "error").otherwise("success").alias("status"),
    )


def enrich(df, rate):
    success = F.col("status") == "success"
    fx = F.lit(Decimal(rate.rate)).cast("decimal(10,4)") if rate else F.lit(None)
    return df.select(
        "transaction_id", "user_id",
        F.when(success, F.col("card")).alias("credit_card"),
        "event_time",
        F.date_format("event_time", "dd/MM/yyyy").alias("transaction_date_display"),
        F.date_format("event_time", "HH:mm:ss").alias("transaction_time"),
        "merchant_name", "merchant_city", "merchant_state", "use_chip", "had_error", "fraud_known", "status",
        F.when(success, F.col("amount_usd")).alias("amount_usd"),
        F.when(success, F.round(F.col("amount_usd") * fx).cast("decimal(24,0)")).alias("amount_vnd"),
        F.when(success, fx.cast("decimal(10,4)")).alias("usd_vnd_rate"),
        F.when(success, F.lit(rate.source if rate else None)).cast("string").alias("fx_source"),
        F.when(success, F.lit(rate.retrieved_day if rate else None)).cast("string").alias("fx_day"),
        F.when(success, F.lit(rate.published if rate else None)).cast("string").alias("fx_published"),
    )


def filesystem(spark, location):
    jvm = spark._jvm
    path = jvm.org.apache.hadoop.fs.Path(location)
    return path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()), path


def publish_directory(spark, destination, write):
    fs, final = filesystem(spark, destination)
    if fs.exists(final):
        return
    _, staging = filesystem(spark, f"{destination.rsplit('/', 1)[0]}/._{uuid4().hex}")
    try:
        if write(staging.toString()) is False:
            return
        if fs.exists(final) or not fs.rename(staging, final):
            raise RuntimeError(f"Unable to commit {destination}")
    finally:
        if fs.exists(staging):
            fs.delete(staging, True)


def sync_live(spark, path, batch):
    from live import update
    events = spark.read.parquet(path).withColumn("file", F.input_file_name())
    if batch == "bootstrap":
        events = events.orderBy("file")
    rows = events.select(
        "transaction_id", "status", F.hour("event_time"), "amount_vnd",
        F.concat_ws(", ", "merchant_city", F.when(F.length("merchant_state") > 0, F.col("merchant_state"))),
        "merchant_name", "user_id", F.unix_timestamp("event_time"), "had_error", "fraud_known",
        "fx_source", "usd_vnd_rate", "fx_day", "fx_published")
    update(os.environ["LIVE_DIR"], ((key, status, hour, int(vnd or 0), *fields, str(rate or ""), day, published)
                                   for key, status, hour, vnd, *fields, rate, day, published
                                   in rows.toLocalIterator()), batch)


def batch_writer(spark, root, get_rate):
    def commit(batch, batch_id):
        def write(staging):
            classified = classify(batch).persist()
            try:
                counts = {row.status: row["count"] for row in classified.groupBy("status").count().collect()}
                if not counts:
                    return False
                rate = get_rate() if counts.get("success") else None
                enrich(classified, rate).coalesce(1).write.parquet(staging)
                print(f"batch={batch_id} status={counts} fx={rate}", flush=True)
                return True
            finally:
                classified.unpersist()

        path = f"{root}/events/batch-{batch_id:020}"
        publish_directory(spark, path, write)
        if os.getenv("LIVE_DIR"):
            fs, final = filesystem(spark, path)
            if fs.exists(final):
                sync_live(spark, path, batch_id)

    return commit


def main():
    root = os.getenv("DATA_ROOT", "hdfs://namenode:8020/pos").rstrip("/")
    spark = SparkSession.builder.appName("POS streaming").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.sparkContext.setLogLevel("WARN")
    if os.getenv("LIVE_DIR"):
        fs, folder = filesystem(spark, f"{root}/events")
        if fs.exists(folder) and any(x.getPath().getName().startswith("batch-")
                                     for x in fs.listStatus(folder)):
            sync_live(spark, f"{root}/events/batch-*", "bootstrap")
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"))
        .option("subscribe", os.getenv("KAFKA_TOPIC", "pos-transactions"))
        .option("startingOffsets", "earliest").option("maxOffsetsPerTrigger", 10000).load()
        .select(F.col("key").cast("string").alias("kafka_key"),
                F.col("topic"), F.col("partition"), F.col("offset"),
                F.from_json(F.col("value").cast("string"), SCHEMA).alias("record"))
        .select(
            F.coalesce("record.transaction_id", "kafka_key",
                       F.concat_ws(":", "topic", "partition", "offset")).alias("transaction_id"),
            *(F.col(f"record.{name}").alias(name) for name in CSV_FIELDS.values()),
        )
    )
    cache = Path(os.getenv("FX_CACHE", "/state/fx"))
    (raw.writeStream.option("checkpointLocation", f"{root}/checkpoint")
     .trigger(processingTime="2 seconds").foreachBatch(batch_writer(spark, root, lambda: daily_rate(cache)))
     .start().awaitTermination())


if __name__ == "__main__":
    main()
