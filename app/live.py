"""Local, rebuildable index of committed HDFS events."""
import json
import sqlite3
from pathlib import Path
from datetime import datetime, timezone


def update(folder, rows, batch):
    folder = Path(folder)
    folder.mkdir(exist_ok=True, parents=True)
    db = sqlite3.connect(folder / "events.db")
    try:
        with db:
            db.execute("CREATE TABLE IF NOT EXISTS events(id TEXT PRIMARY KEY, status TEXT, hour INTEGER, vnd INTEGER)")
            if batch == "bootstrap":
                db.execute("DELETE FROM events")
            db.executemany("INSERT OR IGNORE INTO events VALUES (?,?,?,?)", rows)
            counts = dict(db.execute("SELECT status,count(*) FROM events GROUP BY status"))
            hours = dict(db.execute("SELECT hour,count(*) FROM events WHERE hour IS NOT NULL GROUP BY hour"))
            total = db.execute("SELECT coalesce(sum(vnd),0) FROM events").fetchone()[0]
    finally:
        db.close()
    payload = dict(batch=batch, updated=datetime.now(timezone.utc).isoformat(),
                   counts=counts, hours=[hours.get(h, 0) for h in range(24)], vnd=total)
    tmp = folder / "live.tmp"
    tmp.write_text(json.dumps(payload))
    tmp.replace(folder / "live.json")
    return payload
