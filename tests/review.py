"""Review on a fresh, isolated Compose project."""
import ast
import csv
import io
import json
import os
import subprocess
import sys
import time
from collections import Counter
from decimal import Decimal, ROUND_HALF_UP
from urllib.request import urlopen
from uuid import uuid4
from compose_smoke import ROOT, BASE, compose, wait_until, download


def live():
    try:
        with urlopen(BASE + "/live.json", timeout=10) as response:
            return json.load(response)
    except OSError:
        return None


def send(target):
    print(compose("run", "--rm", "--no-deps", "producer", "/data/review.csv", "--fast"), flush=True)

    def complete():
        try:
            with urlopen(BASE + "/metrics",timeout=10) as response:
                m = dict(line.split() for line in response.read().decode().splitlines())
        except OSError:
            return None
        d = live()
        if (d and int(m["pos_received"]) == target and m["pos_ready"] == "1"
                and m["pos_backlog"] == "0" and d["batch"] == int(m["pos_last_batch"])):
            return d

    return wait_until(complete, 600, "Waiting for committed events")


def verify(data):
    analysis, merchants = [list(csv.DictReader(io.StringIO(download(k)))) for k in ("analysis", "merchants")]
    index = {}
    for dim, rows in data["groups"].items():
        if dim != "Month":
            for r in rows:
                label = str(r["label"]).zfill(2) if dim == "Hour" else str(r["label"])
                index[dim, label] = r
    for row in analysis:
        key = row["dimension"], row["label"]
        r = index.pop(key)
        for field in ("attempts", "successful", "labeled", "fraud", "errors", "large_count", "total_vnd"):
            if field in r:
                assert r[field] == int(row[field]), (key, field)
        assert r.get("flag", True) == (row["flag"] == "true"), key
        if row["fraud_rate"]:
            assert abs(float(row["fraud_rate"]) - r["fraud_rate"]) < 1e-10
    assert not index
    assert sum(int(r["total_vnd"]) for r in merchants) == data["vnd"]
    assert sum(int(r["transaction_count"]) for r in merchants) == data["counts"]["success"]
    return len(analysis), len(merchants)


def airflow(*cmd):
    return compose("exec", "-T", "airflow", "airflow", *cmd)


def ready():
    try:
        return "pos_daily" in airflow("dags", "list", "-o", "json")
    except subprocess.CalledProcessError:
        return False


def main():
    if not __debug__ or sys.argv[1:] not in ([], ["--local"]):
        raise SystemExit("Use python tests/review.py [--local] without -O")
    local = "--local" in sys.argv
    if not local:
        assert os.getenv("HD10_MODEL") and os.getenv("HD10_WORKSPACE"), "Supply dedicated review model IDs"
    tag = "review" + uuid4().hex[:8]
    os.environ.update(COMPOSE_PROJECT_NAME=tag, POWERBI_REFRESH="disabled" if local else "desktop",
                      EXPECTED_SOURCES="review.csv", FX_DEMO_RATE="", POS_TOPIC="review", POS_HDFS_PATH="/review")
    print("Project:", tag, "Stop with: docker compose -p", tag, "down", flush=True)
    assert not list((ROOT/"results/local-work/bridge").glob("*.request")), "Pending job in bridge"
    assert live() is None, "Another stack is using port 8090"
    subprocess.run([sys.executable, "app/generate.py"], cwd=ROOT, check=True)
    subprocess.run(["docker", "compose", "build", "producer", "airflow"], cwd=ROOT, check=True)
    compose("up", "-d", "spark", "gateway")
    wait_until(lambda: "ResolveWriteToStream" in compose("logs", "spark"), 900, "Spark startup")
    start = time.monotonic()
    data = send(25000)
    elapsed = time.monotonic() - start
    assert len(data["fx"]) == 1 and data["fx"][0]["source"] in ("vcb_xml", "vcb_html")
    rate = Decimal(data["fx"][0]["rate"])
    statuses, total = Counter(), 0
    with (ROOT / "data/review.csv").open(encoding="utf8") as f:
        for r in csv.DictReader(f):
            status = "fraud" if r["Is Fraud?"] == "Yes" else "error" if r["Errors?"] else "success"
            statuses[status] += 1
            if status == "success":
                total += int((Decimal(r["Amount"][1:]) * rate).quantize(Decimal(1), rounding=ROUND_HALF_UP))
    assert data["counts"] == statuses and data["vnd"] == total
    assert data["geo"]["matched"] == 6
    replay = send(50000)
    for key in ("groups", "geo", "counts", "vnd"):
        assert data[key] == replay[key], key
    print("Replay verified", flush=True)
    compose("stop", "spark", "kafka")
    compose("up", "-d", "airflow")
    wait_until(ready, 300, "DAG not loaded")
    # Fresh Airflow creates a scheduled run itself. Do not race it with a manual trigger.
    def scheduled():
        try:
            runs = json.loads(airflow("dags", "list-runs", "-d", "pos_daily", "-o", "json"))
        except (subprocess.CalledProcessError, json.JSONDecodeError):
            return None
        return next((r["run_id"] for r in runs if r["run_id"].startswith("scheduled__")), None)

    run_id = wait_until(scheduled, 300, "No scheduled run")
    print("Monitoring", run_id, flush=True)
    proof = version = None
    if not local:
        proc = subprocess.run([sys.executable, "-u", str(ROOT/"app/pbi_worker.py"),
                               os.environ["HD10_WORKSPACE"], os.environ["HD10_MODEL"], "--once"],
                              cwd=ROOT, timeout=1500, stdout=subprocess.PIPE, text=True)
        print(proc.stdout, flush=True)
        proc.check_returncode()
        result = ast.literal_eval(proc.stdout.splitlines()[-1])
        assert result["status"] == "Completed"
        proof = result["verified"]
        version = result["snapshot"]

    def finished():
        runs = json.loads(airflow("dags", "list-runs", "-d", "pos_daily", "-o", "json"))
        state = next(r["state"] for r in runs if r["run_id"] == run_id)
        assert state != "failed"
        return state == "success"

    wait_until(finished, 480, "DAG incomplete")
    tasks = json.loads(airflow("tasks", "states-for-dag-run", "pos_daily", run_id, "-o", "json"))
    states = {r["task_id"]: r["state"] for r in tasks}
    assert states == {"wait_for_source":"success", "publish_hdfs_csv": "success", "refresh_power_bi": "skipped" if local else "success"}
    analysis, merchants = verify(data)
    report = dict(project=tag, run_id=run_id, tasks=states, powerbi="Completed" if proof else "not tested", dax=proof, snapshot=version,
                  inputs=25000, replayed=25000, unique=sum(statuses.values()), counts=statuses,
                  vnd=total, fx=data["fx"], geo=data["geo"], seconds=round(elapsed, 2),
                  records_per_second=round(25000/elapsed, 1), analysis_rows=analysis,
                  merchant_days=merchants, months=len(data["groups"]["Month"]))
    print(report)
    (ROOT/"results/local-work/review.json").write_text(json.dumps(report, indent=2)+"\n")


if __name__ == "__main__":
    main()
