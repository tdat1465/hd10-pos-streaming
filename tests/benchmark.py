"""Local Spark load test. Independent of the Kafka/Docker end-to-end measurement."""
import json
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"app"))
from pyspark.sql import SparkSession, functions as F
from stream import SCHEMA, classify, enrich
from fx import Rate


def run(spark, n, folder):
    data = spark.range(n, numPartitions=4)
    values = dict(transaction_id=F.col("id"), user_id=F.col("id")%500,card=F.lit("card_"+"0"*64),
                  year=F.lit(2020), month=F.col("id")%12+1,day=F.col("id")%28+1,
                  time=F.lit("18:00"),merchant_name=F.col("id")%60,merchant_city=F.lit("Oakland"),
                  amount=F.concat(F.lit("$"),(F.col("id")%100+1).cast("string")),
                  is_fraud=F.when(F.col("id")%100==0,"Yes").otherwise("No"))
    raw = data.select(*[values.get(k.name,F.lit("")).cast("string").alias(k.name) for k in SCHEMA])
    start = time.monotonic()
    events = enrich(classify(raw), Rate("25000","demo","2020-01-01",""))
    events.write.partitionBy("status").parquet(folder)
    result = spark.read.parquet(folder).agg(F.count("*"),F.countDistinct("transaction_id"),
             F.sum("amount_vnd"), F.sum(F.when(F.col("status")=="fraud",F.col("amount_usd")))).first()
    seconds = time.monotonic()-start
    if tuple(result)!=(n,n,(5050-1)*(n//100)*25000,n//100):
        raise AssertionError(result)
    return dict(rows=n, unique=result[1], revenue_vnd=int(result[2]), fraud_usd=int(result[3]),
                seconds=round(seconds,2), records_per_second=round(n/seconds,1))


if __name__ == "__main__":
    spark = (SparkSession.builder.master("local[2]").appName("POS throughput")
             .config("spark.ui.enabled","false").config("spark.sql.shuffle.partitions","4")
             .config("spark.sql.session.timeZone","UTC").getOrCreate())
    try:
        with tempfile.TemporaryDirectory() as folder:
            spark.sparkContext.setLogLevel("ERROR")
            report = dict(scope="Spark local[2], generated USD, classify + FX fixture + Parquet write/read + distinct and sums",
                          spark=spark.version, runs=[run(spark,n,(Path(folder)/str(n)).as_uri()) for n in (100000,1000000)])
            print(report)
            out=ROOT/"results/local-work/benchmark.json"
            out.parent.mkdir(exist_ok=True, parents=True)
            out.write_text(json.dumps(report,indent=2)+"\n")
    finally:
        spark.stop()
