"""Verify the complete sample on a running Compose stack in demo FX mode."""
import ast
import csv
import io
import json
import re
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[1]
BASE = "http://127.0.0.1:8090"


def compose(*args):
    return subprocess.run(
        ["docker", "compose", *args], cwd=ROOT, check=True,
        encoding="utf-8", stdout=subprocess.PIPE, timeout=180,
    ).stdout.strip()


def download(report):
    try:
        with urlopen(f"{BASE}/{report}.csv", timeout=75) as response:
            return response.read().decode("utf-8")
    except HTTPError as error:
        if error.code != 503:
            raise
        return None
    except (URLError, TimeoutError):
        return None


def wait_until(action, seconds, description):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        value = action()
        if value:
            return value
        time.sleep(5)
    raise TimeoutError(description)


def main():
    run_id = datetime.now(timezone.utc).strftime("hd10-smoke-%Y%m%dT%H%M%SZ")
    print(compose("run", "--rm", "producer", "/data/sample.csv", "--source-id", "sample.csv", "--fast"))

    def spark_processed_fixture():
        output = compose("logs", "--tail", "200", "spark")
        counts = (ast.literal_eval(group) for group in re.findall(r"status=(\{[^}]*\})", output))
        return sum(sum(batch.values()) for batch in counts) >= 12

    wait_until(
        spark_processed_fixture, 240, "Spark has not processed the 12 Kafka records",
    )

    def airflow_loaded_dag():
        try:
            output = compose("exec", "-T", "airflow", "airflow", "dags", "list", "-o", "json")
            return any(row["dag_id"] == "pos_daily" for row in json.loads(output))
        except (subprocess.CalledProcessError, json.JSONDecodeError):
            return False

    wait_until(airflow_loaded_dag, 180, "Airflow has not loaded pos_daily")
    print(compose("exec", "-T", "airflow", "airflow", "dags", "trigger", "pos_daily", "-r", run_id))

    def dag_completed():
        output = compose("exec", "-T", "airflow", "airflow", "dags", "list-runs",
                         "-d", "pos_daily", "-o", "json")
        runs = json.loads(output)
        state = next((row["state"] for row in runs if row["run_id"] == run_id), "")
        if state == "failed":
            raise RuntimeError(f"Airflow run {run_id} failed")
        return state == "success"

    wait_until(dag_completed, 420, f"Airflow run {run_id} has not finished successfully")
    for report in ("merchants", "analysis"):
        expected = list(csv.DictReader(io.StringIO((ROOT / "results" / f"{report}.csv").read_text("utf-8"))))
        body = wait_until(lambda: download(report), 180, f"Gateway did not deliver {report}.csv")
        actual = list(csv.DictReader(io.StringIO(body)))
        if actual != expected:
            raise AssertionError(f"{report}.csv differs from Spark fixture; use a demo-only HDFS dataset")
        print(f"{report}.csv: {len(actual)} rows matched", flush=True)
    print(f"Kafka -> Spark -> HDFS -> Airflow -> CSV endpoint verified ({run_id})", flush=True)


if __name__ == "__main__":
    main()
