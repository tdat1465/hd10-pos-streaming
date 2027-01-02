"""Run the Spark transformations and HDFS-style directory commits on local storage."""
import csv
import json
import shutil
import sys
from pathlib import Path
from uuid import uuid4

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "app"))
import control
from contracts import csv_events
from fx import Rate
from snapshot import generate, read_committed, write_silver
from stream import SCHEMA, batch_writer, classify, enrich, publish_directory


def main():
    work = ROOT / "results" / "local-work" / uuid4().hex
    work.mkdir(parents=True)
    source = work / "input"
    source.mkdir()
    fixture = source / "first.json"
    rows = list(csv_events(ROOT / "data" / "sample.csv", "fixture"))
    rows = [json.loads(control.payload(row,b"fixture-only")) for row in rows]
    fixture.write_text("\n".join(map(json.dumps, rows)), encoding="utf-8")
    root = work.as_uri()
    spark = (SparkSession.builder.appName("HD10 local smoke test").master("local[2]")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        bad = work / "bad.json"
        bad.write_text("\n".join(map(json.dumps,[dict(rows[0],amount="1,2,3"), rows[0]])),encoding="utf8")
        changed = spark.read.schema(SCHEMA).json(bad.as_uri())
        pending = enrich(classify(changed), None).select("status","amount_vnd").collect()
        assert sorted(row.status for row in pending) == ["invalid","success"]
        assert all(row.amount_vnd is None for row in pending)
        raw = spark.readStream.schema(SCHEMA).json(source.as_uri())
        commit = batch_writer(spark, root, lambda: Rate("25000", "demo", "2026-12-09", ""))

        def replay():
            (raw.writeStream.option("checkpointLocation", f"{root}/checkpoint")
             .trigger(availableNow=True).foreachBatch(commit).start().awaitTermination())

        replay()
        events = spark.read.parquet(f"{root}/events/batch-00000000000000000000")
        statuses = {row.status: row["count"] for row in events.groupBy("status").count().collect()}
        assert statuses == {"success": 8, "fraud": 2, "error": 1, "invalid": 1}, statuses
        assert all(row.credit_card is None and row.amount_vnd is None
                   for row in events.filter("status <> 'success'").collect())
        tokens = {r.transaction_id:r.credit_card for r in events.filter("status='success'").collect()}
        assert all(tokens[r["transaction_id"]] == r["card"] for r in rows if r["transaction_id"] in tokens)
        write_silver(events,root+"/silver")
        assert (work/"silver/business_day=invalid").is_dir()
        assert spark.read.parquet(root+"/silver/business_day=2025-12-31").count()==2
        example = events.filter("amount_vnd = 30864000").first()
        assert (example.transaction_date_display, example.transaction_time) == ("03/01/2026", "09:00:00")
        shutil.copyfile(fixture, source / "repeat.json")
        replay()
        commit(spark.read.schema(SCHEMA).json(fixture.as_uri()), 0)
        try:
            commit(changed, 0)
        except ValueError as error:
            assert "reused" in str(error)
        else:
            raise AssertionError("Batch collision accepted")
        assert sum(r.amount_usd for r in events.filter("status = 'fraud'").collect()) == 62.5
        assert len(list((work / "events").glob("batch-*"))) == 2
        deduped = read_committed(spark, root)
        assert deduped.count() == 12
        destination = f"{root}/reports/run-sample"
        publish_directory(spark, destination, lambda staging: generate(deduped, staging))
        report = work / "reports" / "run-sample"
        with next((report / "merchants").glob("*.csv")).open(encoding="utf-8", newline="") as stream:
            merchants = list(csv.DictReader(stream))
        assert sum(int(row["transaction_count"]) for row in merchants) == 8
        assert sum(int(row["total_vnd"]) for row in merchants) == 45_738_750
        with next((report / "analysis").glob("*.csv")).open(encoding="utf-8", newline="") as stream:
            analysis = {(row["dimension"], row["label"]): row for row in csv.DictReader(stream)}
        assert analysis["User5m", "103"]["attempts"] == "4"
        assert analysis["Hour", "09"]["attempts"] == "7"
        assert analysis["City", "Oakland, CA"]["large_count"] == "2"
        for label in ("merchants", "analysis"):
            shutil.copyfile(next((report / label).glob("*.csv")), ROOT / "results" / f"{label}.csv")
        print(f"Spark local OK: {statuses}; totals verified; reports in {ROOT / 'results'}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
