"""Single-host control plane. Only use a local POSIX volume, never a network share."""
import hashlib
import hmac
import itertools
import json
import os
import re
import sqlite3
import time
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

from contracts import csv_events

ROOT = Path(os.environ.get("CONTROL", "/control/pos"))
MONEY = r"^(?:\$[+-]?|[+-]?\$?)(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)(?:\.[0-9]{1,2})?$"


def atomic(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix("." + uuid4().hex)
    tmp.write_text(json.dumps(data, sort_keys=True), "utf8")
    tmp.replace(path)


def connect(root=ROOT):
    root.mkdir(parents=True, exist_ok=True)
    # Precreate with a fixed group mode so SQLite WAL/SHM inherit rw for Airflow (gid 0).
    if not (root/"control.db").exists():
        (root/"control.db").touch(mode=0o660, exist_ok=True)
    db = sqlite3.connect(root/"control.db", timeout=120)
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript("""
    CREATE TABLE IF NOT EXISTS sources(name TEXT PRIMARY KEY,digest TEXT,n INTEGER,closed INTEGER,topic TEXT);
    CREATE TABLE IF NOT EXISTS expected(id TEXT PRIMARY KEY, hash TEXT, status TEXT, cents INTEGER,
        merchant TEXT, stamp TEXT, source TEXT);
    CREATE TABLE IF NOT EXISTS target(part INTEGER PRIMARY KEY, end INTEGER);
    CREATE TABLE IF NOT EXISTS progress(part INTEGER PRIMARY KEY, end INTEGER);
    CREATE TABLE IF NOT EXISTS batches(batch INTEGER PRIMARY KEY, fingerprint TEXT, day TEXT,
        n INTEGER, at REAL);
    CREATE TABLE IF NOT EXISTS audit(at REAL, stage TEXT, details TEXT);
    CREATE TABLE IF NOT EXISTS incidents(kind TEXT, ref TEXT, at REAL, PRIMARY KEY(kind,ref));
    """)
    return db


def audit(db, stage, **details):
    db.execute("INSERT INTO audit VALUES(?,?,?)", (time.time(), stage, json.dumps(details)))


def incident(db, kind, ref):
    with db:
        db.execute("INSERT OR IGNORE INTO incidents VALUES (?,?,?)", (kind, str(ref), time.time()))
        audit(db, "BLOCK", reason=kind, ref=str(ref))


def card_key(db):
    # Generated once inside the private control volume under the producer lock.
    with db:
        db.execute("CREATE TABLE IF NOT EXISTS card_secret(id INTEGER PRIMARY KEY, secret BLOB NOT NULL)")
        row = db.execute("SELECT secret FROM card_secret WHERE id=1").fetchone()
        if row:
            return row[0]
        if db.execute("SELECT 1 FROM sources LIMIT 1").fetchone():
            raise RuntimeError("Missing card key or old manifest. Restore backup or use a new project.")
        key = os.urandom(32)
        db.execute("INSERT INTO card_secret VALUES(1,?)",(key,))
        return key


def payload(event, key):
    # The course schema contains a card ordinal only. Reject possible PAN input.
    if event["card"].strip() and not re.fullmatch(r"[0-9]{1,4}", event["card"].strip()):
        raise ValueError("Card must be a non-sensitive card index")
    user, ordinal = event["user_id"].strip(), event["card"].strip()
    identity = json.dumps([user, ordinal], separators=(",", ":")).encode()
    token = "card_" + hmac.digest(key, identity, "sha256").hex() if user and ordinal else ""
    return json.dumps(dict(event, card=token), sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def expected_row(event, source, key):
    r = {k:v.strip() for k,v in event.items()}
    value = r["amount"]
    cents = None
    if re.fullmatch(MONEY, value):
        number = value.replace("$","").replace(",","")
        if len(number.split(".")[0].lstrip("+-")) <= 14:
            cents = int(Decimal(number)*100)
    stamp = None
    try:
        if re.fullmatch(r"\d{4}-\d{1,2}-\d{1,2} \d\d:\d\d(:\d\d)?",
                        f"{r['year']}-{r['month']}-{r['day']} {r['time']}"):
            stamp = datetime(int(r["year"]),int(r["month"]),int(r["day"]),
                             *map(int,r["time"].split(":"))).isoformat(" ")
    except ValueError:
        pass
    label = r["is_fraud"].lower()
    valid = stamp and cents is not None and label == "no" and all(
        r[k] for k in ("user_id","card","merchant_name","merchant_city"))
    status = "fraud" if label == "yes" else "invalid" if not valid else "error" if r["errors"] else "success"
    return (r["transaction_id"],hashlib.sha256(payload(event, key)).hexdigest(),status,cents,
            r["merchant_name"],stamp,source)


def prepare(db, path, source, topic, limit=None):
    key = card_key(db)
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda:f.read(1048576),b""):
            digest.update(block)
    version = digest.hexdigest()+":"+str(limit)
    with db:
        db.execute("BEGIN IMMEDIATE")
        old = db.execute("SELECT digest,topic FROM sources WHERE name=?", (source,)).fetchone()
        if old and old != (version,topic):
            raise ValueError("Immutable source changed. Register a distinct source or rebuild a replacement dataset")
        if not old:
            rows = itertools.islice(csv_events(path,source),limit)
            db.executemany("INSERT INTO expected VALUES (?,?,?,?,?,?,?)",
                           (expected_row(r, source, key) for r in rows))
        n = db.execute("SELECT count(*) FROM expected WHERE source=?", (source,)).fetchone()[0]
        if not n:
            raise ValueError("Empty file requires an explicit no-activity policy")
        db.execute("INSERT OR REPLACE INTO sources VALUES(?,?,?,?,?)",(source,version,n,0,topic))
        audit(db,"OPEN",source=source,n=n,digest=version)
    return n


def close_source(db, source, sent, offsets):
    with db:
        n, = db.execute("SELECT n FROM sources WHERE name=?", (source,)).fetchone()
        if n != sent or not offsets:
            raise ValueError("Incomplete Kafka acknowledgement")
        db.executemany("INSERT INTO target VALUES(?,?) ON CONFLICT(part) DO UPDATE SET end=max(end,excluded.end)",
                       offsets.items())
        db.execute("UPDATE sources SET closed=1 WHERE name=?", (source,))
        audit(db,"CLOSED",source=source,acknowledged=sent,offsets=offsets)


def committed(db, batch, fingerprint, ranges, day):
    with db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT fingerprint FROM batches WHERE batch=?", (batch,)).fetchone()
        if row:
            if row[0] != fingerprint:
                raise ValueError("Reused checkpoint batch ID")
            return
        for part, start, end, n in ranges:
            prior = db.execute("SELECT end FROM progress WHERE part=?", (part,)).fetchone()
            if start != (prior[0] if prior else 0) or end - start != n:
                raise ValueError("Non-contiguous Kafka offsets")
            db.execute("INSERT OR REPLACE INTO progress VALUES(?,?)",(part,end))
        db.execute("INSERT INTO batches VALUES(?,?,?,?,?)",
                   (batch, fingerprint,day,sum(r[-1] for r in ranges),time.time()))
        audit(db,"BRONZE",batch=batch,ranges=ranges)


def readiness(db, required=()):
    sources = list(db.execute("SELECT name,closed,topic FROM sources"))
    if db.execute("SELECT 1 FROM incidents LIMIT 1").fetchone():
        return "BLOCK"
    if not sources or set(required)-{r[0] for r in sources} or not all(r[1] for r in sources):
        return "WAIT"
    if any(r[2] != os.getenv("KAFKA_TOPIC",r[2]) for r in sources):
        return "BLOCK"
    target = dict(db.execute("SELECT * FROM target"))
    actual = dict(db.execute("SELECT * FROM progress"))
    if not target or any(actual.get(p,0)<end for p,end in target.items()):
        return "WAIT"
    return "READY" if actual == target else "BLOCK"


def revision(db):
    return (db.execute("SELECT max(batch) FROM batches").fetchone()[0],
            db.execute("SELECT count(*) FROM sources").fetchone()[0])


def check_ids(db, rows):
    """Disk-backed full reconciliation. Rows are from persisted Silver, one per ID."""
    db.execute("DROP TABLE IF EXISTS temp.actual")
    db.execute("""CREATE TEMP TABLE actual(id TEXT PRIMARY KEY,hash TEXT,status TEXT,cents INTEGER,
        merchant TEXT,stamp TEXT,vnd INTEGER)""")
    db.executemany("INSERT INTO actual VALUES(?,?,?,?,?,?,?)", rows)
    missing = db.execute("SELECT count(*) FROM expected e LEFT JOIN actual a USING(id) WHERE a.id IS NULL").fetchone()[0]
    extra = db.execute("SELECT count(*) FROM actual a LEFT JOIN expected e USING(id) WHERE e.id IS NULL").fetchone()[0]
    changed = db.execute("""SELECT count(*) FROM actual a JOIN expected e USING(id)
        WHERE a.hash IS NOT e.hash OR a.status IS NOT e.status OR a.cents IS NOT e.cents
        OR a.merchant IS NOT e.merchant OR a.stamp IS NOT e.stamp""").fetchone()[0]
    audit(db,"RECONCILE",missing=missing,extra=extra,changed=changed)
    db.commit()
    if missing or extra or changed:
        raise ValueError(f"BLOCK {missing=} {extra=} {changed=}")


def validate_gold(db, merchants, analysis):
    expected = {(d,m):(n,v) for d,m,n,v in db.execute("""SELECT substr(stamp,1,10),merchant,count(*),sum(vnd)
        FROM actual WHERE status='success' GROUP BY 1,2""")}
    for r in merchants:
        if expected.pop((r["transaction_date"],r["merchant_name"]),None) != (
                int(r["transaction_count"]),int(r["total_vnd"])):
            raise ValueError("Gold merchant mismatch")
    if expected:
        raise ValueError("Missing merchant days")
    counts = db.execute("""SELECT count(*),sum(status='success'),sum(status='fraud'),coalesce(sum(vnd),0)
        FROM actual""").fetchone()
    for dim in ("User","Hour","City","Merchant","DayType"):
        group = [r for r in analysis if r["dimension"]==dim]
        totals = tuple(sum(int(r[k]) for r in group) for k in ("attempts","successful","fraud","total_vnd"))
        if dim in ("Hour","DayType"):
            comparable = db.execute("""SELECT count(*),sum(status='success'),sum(status='fraud'),coalesce(sum(vnd),0)
                FROM actual WHERE stamp IS NOT NULL""").fetchone()
        else:
            comparable = counts
        if totals != comparable:
            raise ValueError("Gold totals mismatch: "+dim)
    return counts
