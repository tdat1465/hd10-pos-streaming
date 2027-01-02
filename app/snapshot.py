import argparse
import csv
import hashlib
import io
import json
import tempfile
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
import control
from fx import lookup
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
    if events.groupBy("transaction_id").agg(F.countDistinct(F.struct("status","amount_usd","event_time",
            "merchant_name")).alias("versions")).filter("versions>1").take(1):
        raise ValueError("Conflicting transaction ID")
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


def part_bytes(spark, folder):
    fs, path = filesystem(spark,folder)
    files = [f.getPath() for f in fs.listStatus(path) if f.getPath().getName().endswith(".csv")]
    if len(files) != 1:
        raise ValueError("Expected one CSV")
    with tempfile.TemporaryDirectory() as temp:
        local = Path(temp)/"data.csv"
        fs.copyToLocalFile(False,files[0],spark._jvm.org.apache.hadoop.fs.Path(local.as_uri()),True)
        return local.read_bytes()


def silver(spark, root, db, cutoff):
    prior = db.execute("SELECT name,cutoff FROM snapshots ORDER BY rowid DESC LIMIT 1").fetchone()
    low = prior[1] if prior else -1
    paths = [f"{root}/events/batch-{i:020}" for i, in db.execute(
        "SELECT batch FROM batches WHERE batch>? AND batch<=? ORDER BY batch",(low,cutoff))]
    if prior:
        paths.append(f"{root}/reports/{prior[0]}/silver")
    data = spark.read.option("recursiveFileLookup","true").parquet(*paths)
    conflicts = data.groupBy("transaction_id").agg(F.countDistinct("meta_hash").alias("versions")).filter("versions!=1")
    examples = conflicts.take(5)
    if examples:
        for row in examples:
            control.incident(db,"CONFLICT",row.transaction_id)
        raise ValueError("Conflicting IDs detected before deduplication")
    first = Window.partitionBy("transaction_id").orderBy("batch_no","meta_partition","meta_offset")
    data = data.withColumn("rn",F.row_number().over(first)).filter("rn=1").drop("rn","meta_bronze")
    quotes = {day:lookup(control.ROOT/"fx",day) for day, in db.execute(
        "SELECT DISTINCT day FROM batches WHERE batch<=?",(cutoff,))}
    def mapping(attr):
        return F.create_map(*[x for day,q in quotes.items() for x in (F.lit(day),F.lit(getattr(q,attr)))])[F.col("processing_day")]
    ok = F.col("status")=="success"
    fx = mapping("rate").cast("decimal(10,4)")
    # Backfill only previously pending records. Never reprice a committed transaction.
    for col,value in [("usd_vnd_rate",fx),("fx_source",mapping("source")),("fx_day",F.col("processing_day")),
                      ("fx_published",mapping("published")),("amount_vnd",F.round(F.col("amount_usd")*fx).cast("decimal(24,0)"))]:
        data = data.withColumn(col,F.when(ok,F.coalesce(F.col(col),value)))
    return data,quotes


def actual_rows(events, quotes):
    fields = events.select("transaction_id","meta_hash","status","amount_usd","merchant_name",
        F.date_format("event_time","yyyy-MM-dd HH:mm:ss"),"amount_vnd","processing_day","usd_vnd_rate","fx_source")
    # toLocalIterator serializes an entire partition. A compacted year can
    # exceed the driver heap, so bound the rows per transfer independently.
    partitions = max(1, (fields.count() + 24999) // 25000)
    chunks = fields.repartition(partitions) if partitions > 1 else fields
    for key,h,status,usd,merchant,stamp,vnd,day,rate,source in chunks.toLocalIterator():
        if status=="success":
            quote = quotes[day]
            if (rate != Decimal(quote.rate) or source != quote.source or
                    vnd != (usd*rate).quantize(Decimal(1),rounding=ROUND_HALF_UP)):
                raise ValueError("FX conversion mismatch")
        elif vnd is not None:
            raise ValueError("Excluded row in revenue")
        yield key,h,status,None if usd is None else int(usd*100),merchant,stamp,None if vnd is None else int(vnd)


def write_silver(events, destination):
    # Keep bad timestamps visible without inventing a transaction date.
    (events.withColumn("business_day",F.coalesce(F.date_format("event_time","yyyy-MM-dd"),F.lit("invalid")))
     .repartition("business_day").write.option("maxRecordsPerFile",500000)
     .partitionBy("business_day").parquet(destination))


def publish(spark, root, db, name):
    db.execute("CREATE TABLE IF NOT EXISTS snapshots(name TEXT PRIMARY KEY,cutoff INTEGER,proof TEXT)")
    required = list(filter(None,os.getenv("EXPECTED_SOURCES","").split(",")))
    if control.readiness(db,required)!="READY":
        raise ValueError("Source not closed or offsets not committed")
    rev = control.revision(db)
    cutoff = rev[0]
    events,quotes = silver(spark,root,db,cutoff)
    proof = {"snapshot":name,"cutoff":cutoff,"sha256":{}}
    def stage(folder):
        write_silver(events,folder+"/silver")
        from pyspark import StorageLevel
        persisted = spark.read.option("recursiveFileLookup","true").parquet(folder+"/silver").persist(StorageLevel.DISK_ONLY)
        try:
            control.check_ids(db,actual_rows(persisted,quotes))
            fraud = persisted.filter("status='fraud'").groupBy(F.to_date("event_time").alias("day")).agg(
                F.count("*").alias("fraud_count"),F.sum("amount_usd").alias("suspected_usd"),
                F.count("amount_usd").alias("known_amounts"))
            write_csv(fraud,folder+"/fraud","day")
            (persisted.filter("status in ('error','invalid')").select("transaction_id","status","batch_no",
                "meta_partition","meta_offset").coalesce(1).write.parquet(folder+"/quarantine"))
            generate(persisted,folder)
            tables = {}
            for table in ("merchants","analysis","fraud"):
                raw = part_bytes(spark,folder+"/"+table)
                proof["sha256"][table+".csv"] = hashlib.sha256(raw).hexdigest()
                tables[table] = list(csv.DictReader(io.StringIO(raw.decode("utf8"))))
            proof["totals"] = control.validate_gold(db,tables["merchants"],tables["analysis"])
            if sum(int(r["fraud_count"]) for r in tables["fraud"])!=proof["totals"][2]:
                raise ValueError("Fraud count mismatch")
            if sum(Decimal(r["suspected_usd"] or 0) for r in tables["fraud"])*100 != db.execute(
                    "SELECT coalesce(sum(cents),0) FROM actual WHERE status='fraud'").fetchone()[0]:
                raise ValueError("Fraud amount mismatch")
            proof["rows"] = {k:len(v) for k,v in tables.items()}
        finally:
            persisted.unpersist()
        db.execute("BEGIN IMMEDIATE")
        if control.revision(db)!=rev or control.readiness(db,required)!="READY":
            raise ValueError("Inputs advanced during snapshot")
    try:
        publish_directory(spark,f"{root}/reports/{name}",stage)
        if "totals" not in proof:
            raise ValueError("Snapshot collision")
        db.execute("INSERT INTO snapshots VALUES(?,?,?)",(name,cutoff,json.dumps(proof)))
        control.audit(db,"PUBLISHED",**proof)
        db.commit()
        control.atomic(control.ROOT/"published.json",proof)
        print("VERIFIED="+json.dumps(proof),flush=True)
    except Exception as exc:
        db.rollback()
        with db:
            control.audit(db,"PUBLICATION_FAILED",error=type(exc).__name__)
        raise


def main():
    os.umask(0o007)
    root = os.getenv("DATA_ROOT", "hdfs://namenode:8020/pos").rstrip("/")
    spark = SparkSession.builder.appName("POS verified snapshot").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.sparkContext.setLogLevel("WARN")
    name = "run-"+datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    try:
        publish(spark,root,control.connect(),name)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
