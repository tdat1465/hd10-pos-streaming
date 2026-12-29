"""Local, rebuildable index of committed HDFS events."""
import json
import statistics as stats
import sqlite3
from pathlib import Path
from datetime import datetime, timezone


def update(folder, rows, batch):
    folder = Path(folder)
    folder.mkdir(exist_ok=True, parents=True)
    db = sqlite3.connect(folder / "events.db")
    try:
        with db:
            db.execute("""CREATE TABLE IF NOT EXISTS ledger(
                id TEXT PRIMARY KEY, status TEXT, hour INTEGER, vnd INTEGER,
                city TEXT, merchant TEXT, user TEXT, stamp INTEGER, error INTEGER, known INTEGER,
                source TEXT, rate TEXT, day TEXT, published TEXT)""")
            if batch == "bootstrap":
                db.execute("DELETE FROM ledger")
            db.executemany("INSERT OR IGNORE INTO ledger VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                           (tuple(r) if len(r) == 14 else (*r, None, None, None, None, 0, 1,
                                                         None, None, None, None) for r in rows))
            counts = dict(db.execute("SELECT status,count(*) FROM ledger GROUP BY status"))
            hours = dict(db.execute("SELECT hour,count(*) FROM ledger WHERE hour IS NOT NULL GROUP BY hour"))
            total = db.execute("SELECT coalesce(sum(vnd),0) FROM ledger").fetchone()[0]
            details = analyze(db)
    finally:
        db.close()
    payload = dict(batch=batch, updated=datetime.now(timezone.utc).isoformat(),
                   counts=counts, hours=[hours.get(h, 0) for h in range(24)], vnd=total, **details)
    tmp = folder / "live.tmp"
    tmp.write_text(json.dumps(payload))
    tmp.replace(folder / "live.json")
    return payload

def analyze(db):
    db.row_factory = sqlite3.Row
    census = json.loads(Path(__file__).with_name("population.json").read_text())
    sql = """SELECT {expr} AS label, count(*) attempts, sum(status='success') successful,
             sum(known) labeled, sum(status='fraud') fraud, sum(error) errors,
             sum(vnd) total_vnd, sum(vnd>=10000000) large_count FROM ledger
             GROUP BY 1 ORDER BY total_vnd DESC, label"""
    dimensions = {
        "Hour": "hour", "City": "city", "Merchant": "merchant", "User": "user",
        "DayType": """CASE WHEN stamp IS NOT NULL THEN CASE
            WHEN strftime('%w',stamp,'unixepoch') IN ('0','6') THEN 'Weekend' ELSE 'Weekday' END END""",
        "Month": "strftime('%Y-%m',stamp,'unixepoch')"}
    groups = {}
    baseline = db.execute("SELECT sum(status='fraud')*1.0/sum(known) FROM ledger").fetchone()[0] or 0
    for name, expr in dimensions.items():
        rows = [dict(r) for r in db.execute(sql.format(expr=expr)) if r["label"] not in (None, "")]
        for r in rows:
            r["fraud_rate"] = r["fraud"]/r["labeled"] if r["labeled"] else None
            r["flag"] = r["labeled"] >= 20 and r["fraud_rate"] > 2*baseline
            if name == "City":
                r["population"] = census.get(r["label"], {}).get("population")
                r["mean"] = r["total_vnd"]/r["successful"] if r["successful"] else None
        groups[name] = rows
    users = groups["User"]
    if users:
        limits = {k: stats.mean(r[k] for r in users) for k in ("errors", "fraud")}
        for r in users:
            r["flag"] = any(r[k] > v for k,v in limits.items())
    hours = {r["label"]: r for r in groups["Hour"]}
    values = [hours.get(i, {}).get("attempts", 0) for i in range(24)]
    threshold = stats.mean(values) + 2*stats.pstdev(values)
    for r in hours.values():
        r["flag"] = r["attempts"] > threshold
    groups["User5m"] = [dict(r) for r in db.execute("""
        SELECT user label, max(n) attempts FROM (
            SELECT user, count(*) OVER (PARTITION BY user ORDER BY stamp
              RANGE BETWEEN 300 PRECEDING AND CURRENT ROW) n FROM ledger
            WHERE stamp IS NOT NULL AND user IS NOT NULL AND user!='')
        GROUP BY user HAVING max(n)>=3 ORDER BY attempts DESC, user""")]
    cities = [r for r in groups["City"] if r["population"] and r["successful"]]
    geo = {"matched":len(cities), "year":2020}
    for metric in ("total_vnd", "mean"):
        x = [r["population"] for r in cities]
        y = [r[metric] for r in cities]
        geo[metric] = stats.correlation(x,y) if len(set(x))>1 and len(set(y))>1 else None
    fx = [dict(r) for r in db.execute("""SELECT source,rate,day,published,count(*) n FROM ledger
          WHERE status='success' GROUP BY source,rate,day,published""")]
    return dict(groups=groups, geo=geo, fx=fx)
