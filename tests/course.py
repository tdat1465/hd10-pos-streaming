"""Offline reconciliation of the course file against its own Spark exports."""
import argparse
import csv
import json
import sys
from collections import Counter
from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"app"))
from contracts import csv_events


def check(source, folder, rate):
    merchants = Counter()
    values = Counter()
    counts = Counter()
    for row in csv_events(source, source.name):
        if row["is_fraud"].strip().lower() == "yes":
            counts["fraud"] += 1
            continue
        if row["errors"].strip():
            counts["error"] += 1
            continue
        if row["is_fraud"].strip().lower() != "no":
            raise ValueError("Unexpected fraud label")
        date = datetime(int(row["year"]), int(row["month"]), int(row["day"])).date()
        key = date.isoformat(), row["merchant_name"].strip()
        amount = Decimal(row["amount"].replace("$", "").replace(",", ""))
        values[key] += int((amount * rate).quantize(Decimal(1), rounding=ROUND_HALF_UP))
        merchants[key] += 1
        counts["success"] += 1

    with (folder/"merchants.csv").open(encoding="utf-8-sig") as f:
        for row in csv.DictReader(f):
            key = row["transaction_date"], row["merchant_name"]
            if (merchants.pop(key), values.pop(key)) != (int(row["transaction_count"]), int(row["total_vnd"])):
                raise ValueError("Merchant-day totals differ")
    if merchants or values:
        raise ValueError("Missing merchant days")
    with (folder/"analysis.csv").open(encoding="utf-8-sig") as f:
        rows = list(csv.DictReader(f))
    for dim in ["City", "Hour", "DayType", "Merchant", "User"]:
        group = [r for r in rows if r["dimension"] == dim]
        got = [sum(int(r[k]) for r in group) for k in ("attempts", "successful", "fraud")]
        if got != [sum(counts.values()), counts["success"], counts["fraud"]]:
            raise ValueError(f"Mismatch for {dim}")
    print(json.dumps(dict(records=sum(counts.values()), counts=counts, matched=True)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("source", type=Path)
    parser.add_argument("folder", type=Path)
    parser.add_argument("rate", type=Decimal)
    args = parser.parse_args()
    check(args.source, args.folder, args.rate)
