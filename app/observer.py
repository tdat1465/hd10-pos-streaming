"""Consume committed outbox files independently from the Spark checkpoint."""
import json
import logging
import os
import time
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

import control
from fx import lookup
from live import update

LIVE = Path(os.environ.get("LIVE_DIR","/live"))


def rows(folder, quote, db):
    for path in sorted(folder.glob("part-*.json")):
        with path.open(encoding="utf8") as f:
            for line in f:
                r = json.loads(line, parse_float=Decimal)
                key = r["transaction_id"]
                expected = db.execute("SELECT hash FROM expected WHERE id=?", (key,)).fetchone()
                if expected != (r.get("meta_hash"),):
                    control.incident(db,"UNKNOWN_OR_CONFLICT",key)
                    raise ValueError("Unknown or conflicting ID")
                stamp = r.get("stamp")
                city = ", ".join(x for x in (r.get("merchant_city"), r.get("merchant_state")) if x)
                vnd = 0
                if r["status"] == "success":
                    vnd = int((Decimal(r["amount_usd"])*Decimal(quote.rate)).quantize(Decimal(1),rounding=ROUND_HALF_UP))
                yield (key,r["status"],None if stamp is None else stamp//3600%24,vnd,city,
                       r.get("merchant_name"),r.get("user_id"),stamp,r["had_error"],r["fraud_known"],
                       quote.source,quote.rate,quote.retrieved_day,quote.published)


def required_sources():
    from datetime import timedelta
    from fx import VN
    day = (datetime.now(VN).date()-timedelta(days=1)).isoformat()
    return [s.strip().replace("{date}",day) for s in os.getenv("EXPECTED_SOURCES","").split(",") if s.strip()]


def tick(db):
    cursor = LIVE/"cursor.json"
    last = json.loads(cursor.read_text())["batch"] if cursor.exists() and (LIVE/"events.db").exists() else -1
    pending = list(db.execute("SELECT batch,day FROM batches WHERE batch>? ORDER BY batch",(last,)))
    metrics = dict(last_batch=last, backlog=len(pending), at=time.time(),
                   received=db.execute("SELECT coalesce(sum(n),0) FROM batches").fetchone()[0],
                   blocked=db.execute("SELECT count(*) FROM incidents").fetchone()[0],
                   pending_fx=0, ready=int(control.readiness(db, required_sources())=="READY"))
    try:
        for batch,day in pending:
            try:
                quote = lookup(control.ROOT/"fx",day)
            except (ValueError,OSError):
                metrics.update(pending_fx=1,ready=0)
                return
            folder = control.ROOT/"outbox"/f"{batch:020}"
            if not (folder/"_SUCCESS").exists():
                raise RuntimeError("Outbox missing")
            update(LIVE, rows(folder,quote,db),batch)
            control.atomic(cursor,{"batch":batch})
            metrics["last_batch"] = batch
            metrics["backlog"] -= 1
    except Exception:
        metrics["ready"] = 0
        raise
    finally:
        control.atomic(LIVE/"metrics.json",metrics)


if __name__ == "__main__":
    os.umask(0o007)
    LIVE.mkdir(parents=True,exist_ok=True)
    db = control.connect()
    while True:
        try:
            tick(db)
        except Exception:
            logging.exception("Observer delayed; replaying committed outbox")
            time.sleep(10)
        time.sleep(2)
