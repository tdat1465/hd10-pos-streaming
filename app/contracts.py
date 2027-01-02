import csv
import hashlib
import json
from pathlib import Path

CSV_FIELDS = {
    "User": "user_id",
    "Card": "card",
    "Year": "year",
    "Month": "month",
    "Day": "day",
    "Time": "time",
    "Amount": "amount",
    "Use Chip": "use_chip",
    "Merchant Name": "merchant_name",
    "Merchant City": "merchant_city",
    "Merchant State": "merchant_state",
    "Zip": "zip",
    "MCC": "mcc",
    "Errors?": "errors",
    "Is Fraud?": "is_fraud",
}

MERCHANT_COLUMNS = (
    "transaction_date", "year", "month", "day", "merchant_name",
    "transaction_count", "total_vnd",
)
ANALYSIS_COLUMNS = (
    "dimension", "label", "attempts", "successful", "labeled", "fraud", "errors",
    "total_vnd", "large_count", "fraud_rate", "flag",
)


def csv_events(path: Path, source_id: str):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        if sorted(reader.fieldnames or []) != sorted(CSV_FIELDS):
            raise ValueError(f"Expected CSV columns: {', '.join(CSV_FIELDS)}")
        for index, row in enumerate(reader, start=1):
            if None in row or any(value is None for value in row.values()):
                raise ValueError(f"CSV record {index} has an incorrect number of fields")
            identity = json.dumps([source_id, index], ensure_ascii=False)
            event = {target: row[origin] for origin, target in CSV_FIELDS.items()}
            event["transaction_id"] = hashlib.sha256(identity.encode()).hexdigest()
            event.update(source_id=source_id, source_row=str(index))
            yield event
