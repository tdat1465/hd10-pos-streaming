"""Deterministic synthetic POS input. No private data is read."""
import csv
import json
import random
from datetime import datetime, timedelta
from pathlib import Path
from contracts import CSV_FIELDS


def generate(path, size=25000):
    rng = random.Random(17106)
    cities = list(json.loads(Path(__file__).with_name("population.json").read_text()))
    with path.open("w", newline="", encoding="utf8") as out:
        writer = csv.writer(out, lineterminator="\n")
        writer.writerow(CSV_FIELDS)
        for i in range(size):
            if i % 500 not in (1, 2, 3):
                user = rng.randrange(500)
                stamp = datetime(2020, 1, 1) + timedelta(
                    days=rng.randrange(365), hours=rng.choice([*range(24), 8, 8, 18, 18, 18]),
                    minutes=rng.randrange(60))
            else:
                stamp += timedelta(seconds=60)
            city = rng.choices(cities, [12, 17, 19, 9, 23, 20])[0]
            merchant = rng.randrange(60)
            amount = rng.randrange(100, 18000) * (5 if i % 37 == 0 else 1)
            if i % 71 == 0:
                amount *= -1
            fraud = rng.random() < (.065 if merchant == 3 else .006)
            writer.writerow([user, 0, stamp.year, stamp.month, stamp.day, stamp.strftime("%H:%M:%S"),
                             f"${amount / 100:.2f}", "Chip Transaction", f"Store {merchant:02}",
                             city[:-4], "CA", "", 5411, "Bad PIN" if rng.random() < .023 else "",
                             "Yes" if fraud else "No"])


if __name__ == "__main__":
    generate(Path(__file__).resolve().parents[1] / "data/review.csv")
