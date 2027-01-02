import argparse
import itertools
import control
import fcntl
import os
import random
import time
from pathlib import Path

from confluent_kafka import Producer

from contracts import csv_events


def main():
    parser = argparse.ArgumentParser(description="Replay POS transactions from CSV")
    parser.add_argument("csv", type=Path)
    parser.add_argument("--source-id", help="Stable ID for this immutable dataset")
    parser.add_argument("--limit", type=int)
    parser.add_argument("--fast", action="store_true", help="Disable delay for tests")
    args = parser.parse_args()
    if args.limit is not None and args.limit < 1:
        parser.error("--limit must be positive")

    os.umask(0o007)
    db = control.connect()
    lock = (control.ROOT/"source.lock").open("a")
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    broker = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
    topic = os.getenv("KAFKA_TOPIC", "pos-transactions")
    producer = Producer({
        "bootstrap.servers": broker, "acks": "all", "enable.idempotence": True,
        "message.timeout.ms": 30000,
    })
    source = args.source_id or args.csv.name
    control.prepare(db, args.csv, source, topic, args.limit)
    events = itertools.islice(csv_events(args.csv, source), args.limit)
    key = control.card_key(db)
    offsets = {}
    failure = []
    sent = 0

    def delivered(error, message):
        nonlocal sent
        if error:
            failure.append(error)
        else:
            sent += 1
            part = message.partition()
            offsets[part] = max(offsets.get(part,0), message.offset()+1)
            if not args.fast:
                print(f"offset={message.offset()} partition={message.partition()}", flush=True)

    for seq, event in enumerate(events):
        if seq and not args.fast:
            time.sleep(random.uniform(1, 5))
        payload = control.payload(event, key)
        while True:
            try:
                producer.produce(topic, key=event["transaction_id"], value=payload, on_delivery=delivered)
                break
            except BufferError:
                producer.poll(0.25)
                if failure:
                    raise RuntimeError(f"Kafka delivery failed: {failure[0]}")
        remaining = producer.poll(0) if args.fast else producer.flush(35)
        if failure or (not args.fast and remaining):
            raise RuntimeError(f"Kafka did not confirm record {seq + 1}: {failure[:1]}")
    remaining = producer.flush(35)
    if remaining or failure:
        raise RuntimeError(f"Kafka confirmed {sent} records, {remaining} pending: {failure[:1]}")
    control.close_source(db, source, sent, offsets)
    print(f"Kafka confirmed {sent} records on {topic}", flush=True)


if __name__ == "__main__":
    main()
