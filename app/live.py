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
            db.executescript("""
                CREATE TABLE IF NOT EXISTS totals(dim TEXT,label, attempts INTEGER, successful INTEGER,
                    labeled INTEGER, fraud INTEGER, errors INTEGER, total_vnd INTEGER, large_count INTEGER,
                    PRIMARY KEY(dim,label));
                CREATE TABLE IF NOT EXISTS bursts(user PRIMARY KEY, peak INTEGER);
                CREATE TABLE IF NOT EXISTS dirty(user PRIMARY KEY);
                CREATE TABLE IF NOT EXISTS seen(batch PRIMARY KEY);
                CREATE INDEX IF NOT EXISTS user_time ON ledger(user,stamp);
                CREATE INDEX IF NOT EXISTS fx_lookup ON ledger(status,day,rate,source,published);
            """)
            if batch == "bootstrap":
                for t in ("totals","bursts","dirty","seen"):
                    db.execute("DELETE FROM "+t)
                db.execute("DELETE FROM ledger")
            frontier = db.execute("SELECT coalesce(max(rowid),0) FROM ledger").fetchone()[0]
            db.executemany("INSERT OR IGNORE INTO ledger VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                           (tuple(r) if len(r) == 14 else (*r, None, None, None, None, 0, 1,
                                                         None, None, None, None) for r in rows))
            for dim, expr in DIMS.items():
                db.execute(f"""INSERT INTO totals
                    SELECT ?,{expr},count(*),sum(status='success'),sum(known),sum(status='fraud'),
                    sum(error),sum(vnd),sum(vnd>=10000000) FROM ledger
                    WHERE rowid>? AND ({expr}) IS NOT NULL AND ({expr})!='' GROUP BY 2
                    ON CONFLICT(dim,label) DO UPDATE SET attempts=attempts+excluded.attempts,
                    successful=successful+excluded.successful, labeled=labeled+excluded.labeled,
                    fraud=fraud+excluded.fraud,errors=errors+excluded.errors,
                    total_vnd=total_vnd+excluded.total_vnd,large_count=large_count+excluded.large_count""",
                    (dim,frontier))
            db.execute("INSERT OR IGNORE INTO dirty SELECT user FROM ledger WHERE rowid>? AND user!=''",(frontier,))
            db.execute("""INSERT OR REPLACE INTO bursts SELECT user,max(n) FROM (
                SELECT user,count(*) OVER (PARTITION BY user ORDER BY stamp
                RANGE BETWEEN 300 PRECEDING AND CURRENT ROW) n FROM ledger
                WHERE user IN (SELECT user FROM dirty) AND stamp IS NOT NULL) GROUP BY user""")
            db.execute("DELETE FROM dirty")
            db.execute("INSERT OR IGNORE INTO seen VALUES(?)",(batch,))
            db.execute("CREATE TABLE IF NOT EXISTS statuses(status PRIMARY KEY,n)")
            if batch == "bootstrap":
                db.execute("DELETE FROM statuses")
            db.execute("""INSERT INTO statuses SELECT status,count(*) FROM ledger WHERE rowid>? GROUP BY status
                ON CONFLICT(status) DO UPDATE SET n=n+excluded.n""",(frontier,))
            counts = dict(db.execute("SELECT * FROM statuses"))
            hours = dict(db.execute("SELECT label,attempts FROM totals WHERE dim='Hour'"))
            total = db.execute("SELECT coalesce(sum(total_vnd),0) FROM totals WHERE dim='Hour'").fetchone()[0]
            details = analyze(db)
    finally:
        db.close()
    payload = dict(batch=batch, updated=datetime.now(timezone.utc).isoformat(),
                   counts=counts, hours=[hours.get(h, 0) for h in range(24)], vnd=total, **details)
    tmp = folder / "live.tmp"
    tmp.write_text(json.dumps(payload))
    tmp.replace(folder / "live.json")
    return payload

DIMS = {
        "Hour": "hour", "City": "city", "Merchant": "merchant", "User": "user",
        "DayType": """CASE WHEN stamp IS NOT NULL THEN CASE
            WHEN strftime('%w',stamp,'unixepoch') IN ('0','6') THEN 'Weekend' ELSE 'Weekday' END END""",
        "Month": "strftime('%Y-%m',stamp,'unixepoch')"}

def analyze(db):
    db.row_factory = sqlite3.Row
    census = json.loads(Path(__file__).with_name("population.json").read_text())
    groups = {}
    baseline = db.execute("SELECT sum(fraud)*1.0/sum(labeled) FROM totals WHERE dim='User'").fetchone()[0] or 0
    for name in DIMS:
        rows = [dict(r) for r in db.execute("SELECT * FROM totals WHERE dim=? ORDER BY total_vnd DESC,label",(name,))]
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
    groups["User5m"] = [dict(r) for r in db.execute(
        "SELECT user label,peak attempts FROM bursts WHERE peak>=3 ORDER BY peak DESC,user")]
    cities = [r for r in groups["City"] if r["population"] and r["successful"]]
    geo = {"matched":len(cities), "year":2020}
    for metric in ("total_vnd", "mean"):
        x = [r["population"] for r in cities]
        y = [r[metric] for r in cities]
        geo[metric] = stats.correlation(x,y) if len(set(x))>1 and len(set(y))>1 else None
    fx = [dict(r) for r in db.execute("""SELECT source,rate,day,published,count(*) n FROM ledger
          WHERE status='success' GROUP BY source,rate,day,published""")]
    return dict(groups=groups, geo=geo, fx=fx)
