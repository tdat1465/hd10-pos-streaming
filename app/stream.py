import os
from decimal import Decimal
from uuid import uuid4

from pyspark.sql import SparkSession, functions as F, types as T

from contracts import CSV_FIELDS
from datetime import datetime
import control
from fx import VN, lookup

SCHEMA = T.StructType([
    T.StructField(field, T.StringType()) for field in (*CSV_FIELDS.values(), "transaction_id")
])


def classify(raw):
    df = raw.select(*(F.trim(F.col(field.name)).alias(field.name) for field in SCHEMA), *[k for k in raw.columns if k.startswith("meta_")])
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
        F.when(F.col("amount").rlike(control.MONEY) & amount.rlike(r"^[+-]?\d{1,14}(\.\d{1,2})?$"), amount.cast("decimal(16,2)")),
    )
    incomplete = (
        F.col("event_time").isNull() | F.col("amount_usd").isNull()
        | F.col("user_id").isNull() | (F.col("user_id") == "")
        | F.col("card").isNull() | ~F.col("card").rlike(r"^card_[a-f0-9]{64}$")
        | F.col("merchant_name").isNull() | (F.col("merchant_name") == "")
        | F.col("merchant_city").isNull() | (F.col("merchant_city") == "")
        | fraud.isNull() | ~fraud.isin("yes", "no")
    )
    return df.select(
        *[k for k in df.columns if k.startswith("meta_")],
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
        *[k for k in df.columns if k.startswith("meta_")],
        "transaction_id", "user_id",
        F.when(success, F.col("card")).alias("credit_card"),
        "event_time",
        F.date_format("event_time", "dd/MM/yyyy").alias("transaction_date_display"),
        F.date_format("event_time", "HH:mm:ss").alias("transaction_time"),
        "merchant_name", "merchant_city", "merchant_state", "use_chip", "had_error", "fraud_known", "status",
        F.col("amount_usd"),
        F.when(success & fx.isNotNull(), F.round(F.col("amount_usd") * fx).cast("decimal(24,0)")).alias("amount_vnd"),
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


def batch_writer(spark, root, get_rate):
    managed = bool(os.getenv("CONTROL"))

    def commit(batch, batch_id):
        path = f"{root}/events/batch-{batch_id:020}"
        fs, final = filesystem(spark, path)
        if batch is None:
            raise ValueError("Batch identity required")
        db = control.connect() if managed else None
        batch = batch.persist()
        try:
            if batch.isEmpty():
                return
            if managed:
                # Persist original Kafka bytes only for exact registered, tokenized payloads.
                for key, digest in batch.select("transaction_id","meta_hash").collect():
                    if db.execute("SELECT hash FROM expected WHERE id=?", (key,)).fetchone() != (digest,):
                        control.incident(db,"UNREGISTERED_PAYLOAD",batch_id)
                        raise ValueError("Unregistered Kafka payload")
            # Bounded by maxOffsetsPerTrigger. Use Spark SQL instead of a Python executor.
            keys = ["meta_partition","meta_offset","meta_hash"] if managed else batch.columns
            fp = batch.select(F.sha2(F.to_json(F.struct(*keys)),256).alias("h")).agg(
                F.sha2(F.concat_ws("",F.sort_array(F.collect_list("h"))),256)).first()[0]
            if fs.exists(final):
                prior = spark.read.parquet(path).select("batch_fingerprint","processing_day").first()
                if prior.batch_fingerprint != fp:
                    if db:
                        control.incident(db,"BATCH_COLLISION",batch_id)
                    raise ValueError("Batch ID reused with different contents")
                day = prior.processing_day
            else:
                day = datetime.now(VN).date().isoformat()
            def write(staging):
                classified = classify(batch).persist()
                try:
                    counts = {r.status:r["count"] for r in classified.groupBy("status").count().collect()}
                    try:
                        rate = get_rate(day) if managed else get_rate()
                    except (OSError, ValueError, RuntimeError):
                        rate = None
                    enriched = enrich(classified, rate).withColumn("processing_day",F.lit(day)).withColumn(
                        "batch_fingerprint",F.lit(fp)).withColumn("batch_no",F.lit(batch_id))
                    enriched.coalesce(1).write.parquet(staging)
                    print(f"batch={batch_id} status={counts} fx={rate}",flush=True)
                finally:
                    classified.unpersist()
            publish_directory(spark,path,write)
            if managed:
                events = spark.read.parquet(path)
                ranges = [(r[0],r[1],r[2]+1,r[3]) for r in events.groupBy("meta_partition").agg(
                    F.min("meta_offset"),F.max("meta_offset"),F.count("*")).collect()]
                out = control.ROOT/"outbox"/f"{batch_id:020}"
                if not out.exists():
                    tmp = out.with_name("."+uuid4().hex)
                    events.select("transaction_id","status","merchant_city","merchant_state",
                                  "merchant_name","user_id","had_error","fraud_known","amount_usd",
                                  "meta_hash",F.unix_timestamp("event_time").alias("stamp")
                                  ).write.json(tmp.as_uri())
                    tmp.rename(out)
                try:
                    control.committed(db,batch_id,fp,ranges,day)
                except ValueError:
                    control.incident(db,"OFFSET_OR_BATCH",batch_id)
                    raise
        finally:
            batch.unpersist()
            if db:
                db.close()
    return commit


def main():
    root = os.getenv("DATA_ROOT", "hdfs://namenode:8020/pos").rstrip("/")
    spark = SparkSession.builder.appName("POS streaming").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.sparkContext.setLogLevel("WARN")
    os.umask(0o007)
    fs, events = filesystem(spark,root+"/events")
    _, metadata = filesystem(spark,root+"/checkpoint/metadata")
    if fs.exists(events) and not fs.exists(metadata):
        raise RuntimeError("Missing checkpoint: restore consistent backup before starting")
    if os.getenv("CONTROL"):
        db = control.connect()
        bound = db.execute("SELECT max(batch) FROM batches").fetchone()[0]
        if bound is not None and not fs.exists(events):
            raise RuntimeError("Missing committed data")
        if bound is None and fs.exists(events) and len(fs.listStatus(events)) > 1:
            raise RuntimeError("Missing control ledger; use new root for v1 migration")
        db.close()
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"))
        .option("subscribe", os.getenv("KAFKA_TOPIC", "pos-transactions"))
        .option("startingOffsets", "earliest").option("maxOffsetsPerTrigger", 10000).load()
        .select(F.col("key").cast("string").alias("kafka_key"),
                F.col("topic"), F.col("partition"), F.col("offset"),
                F.sha2("value",256).alias("meta_hash"), F.col("value").alias("meta_bronze"),
                F.from_json(F.col("value").cast("string"), SCHEMA).alias("record"))
        .select(
            F.col("partition").alias("meta_partition"), F.col("offset").alias("meta_offset"),
            F.col("topic").alias("meta_topic"), "meta_hash",
            "meta_bronze",
            F.coalesce("record.transaction_id", "kafka_key",
                       F.concat_ws(":", "topic", "partition", "offset")).alias("transaction_id"),
            *(F.col(f"record.{name}").alias(name) for name in CSV_FIELDS.values()),
        )
    )
    cache = control.ROOT/"fx"
    (raw.writeStream.option("checkpointLocation", f"{root}/checkpoint")
     .trigger(processingTime=os.getenv("POS_TRIGGER","5 seconds")).foreachBatch(batch_writer(spark, root, lambda day: lookup(cache,day)))
     .start().awaitTermination())


if __name__ == "__main__":
    main()
