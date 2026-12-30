import json
from pathlib import Path
import control
from fx import lookup
from airflow.sensors.python import PythonSensor
from airflow.exceptions import AirflowFailException
from airflow.exceptions import AirflowSkipException
import os
import subprocess
import time
from datetime import timedelta
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import pendulum
from airflow.decorators import dag, task


def request(url, *, token=None, data=None, content_type=None):
    headers = {}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if content_type:
        headers["Content-Type"] = content_type
    return urlopen(Request(url, data=data, headers=headers), timeout=40)


def access_token():
    tenant = os.environ["PBI_TENANT_ID"]
    data = urlencode({
        "client_id": os.environ["PBI_CLIENT_ID"],
        "client_secret": os.environ["PBI_CLIENT_SECRET"],
        "grant_type": "client_credentials",
        "scope": "https://analysis.windows.net/powerbi/api/.default",
    }).encode()
    with request(f"https://login.microsoftonline.com/{tenant}/oauth2/v2.0/token",
                 data=data, content_type="application/x-www-form-urlencoded") as response:
        return json.load(response)["access_token"]


def expected_sources():
    from airflow.operators.python import get_current_context
    end = get_current_context()["data_interval_end"].in_timezone("Asia/Ho_Chi_Minh")
    day = end.subtract(days=1).to_date_string()
    return [s.strip().replace("{date}", day) for s in os.getenv("EXPECTED_SOURCES", "").split(",") if s.strip()]


def source_ready():
    db = control.connect()
    try:
        state = control.readiness(db, expected_sources())
        if state == "BLOCK":
            raise AirflowFailException("Conflicting data, offsets or topic. Inspect audit before retry.")
        if state != "READY":
            return False
        for day, in db.execute("SELECT DISTINCT day FROM batches"):
            try:
                lookup(control.ROOT/"fx",day)
            except (OSError,ValueError):
                return False
        return True
    finally:
        db.close()


@dag(
    dag_id="pos_daily",
    description="Publish the HDFS snapshot and refresh Power BI",
    start_date=pendulum.datetime(2025, 1, 1, tz="Asia/Ho_Chi_Minh"),
    schedule="10 0 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["hd10", "pos"],
)
def pos_daily():
    gate = PythonSensor(task_id="wait_for_source", python_callable=source_ready,
                        mode="reschedule", poke_interval=30, timeout=1800)

    @task(retries=2, retry_delay=timedelta(minutes=5), execution_timeout=timedelta(minutes=45))
    def publish_hdfs_csv():
        subprocess.run([
            "/opt/spark/bin/spark-submit", "--master", "local[2]", "--conf",
            "spark.sql.shuffle.partitions=4", "--conf", "spark.hadoop.dfs.replication=" + os.getenv("POS_REPLICAS","1"),
            "/app/snapshot.py",
        ], check=True, timeout=2400, env={**os.environ, "EXPECTED_SOURCES": ",".join(expected_sources())})
        return json.loads((control.ROOT/"published.json").read_text())

    @task(execution_timeout=timedelta(minutes=33))
    def refresh_power_bi(proof):
        mode = os.getenv("POWERBI_REFRESH", "disabled")
        if mode == "disabled":
            raise AirflowSkipException("Power BI disabled")
        if mode == "desktop":
            job = Path("/bridge") / proof["snapshot"]
            if not job.with_suffix(".json").exists():
                control.atomic(job.with_suffix(".request"),proof)
            for _ in range(360):
                result = job.with_suffix(".json")
                if result.exists():
                    receipt = json.loads(result.read_text())
                    if receipt.get("snapshot") != proof["snapshot"]:
                        raise RuntimeError("Stale snapshot receipt")
                    proof = receipt
                    if proof.get("status") != "Completed":
                        raise RuntimeError("Check host worker logs")
                    print(proof)
                    return proof
                time.sleep(5)
            raise TimeoutError("Power BI worker did not respond")
        if mode != "enabled":
            raise ValueError("POWERBI_REFRESH must be enabled, desktop or disabled")
        for setting in ("TENANT_ID", "CLIENT_ID", "CLIENT_SECRET", "WORKSPACE_ID", "DATASET_ID"):
            if not os.environ.get(f"PBI_{setting}"):
                raise ValueError(f"PBI_{setting} is required for Power BI refresh")
        group, dataset = os.environ["PBI_WORKSPACE_ID"], os.environ["PBI_DATASET_ID"]
        url = f"https://api.powerbi.com/v1.0/myorg/groups/{group}/datasets/{dataset}/refreshes"
        token = access_token()
        journal = control.ROOT/(proof["snapshot"]+".post")
        with journal.open("x") as handle:
            handle.write("Pending. Inspect history before retry.")
        with request(url, token=token, data=b'{}',
                     content_type="application/json") as response:
            location = response.headers.get("Location")
            refresh_id = (location.rstrip("/").rsplit("/", 1)[-1] if location
                          else response.headers.get("x-ms-request-id") or response.headers.get("RequestId"))
            if response.status != 202 or not refresh_id:
                raise RuntimeError("Power BI did not return a refresh ID")
        journal.write_text(refresh_id)
        deadline = time.monotonic() + 30 * 60
        while time.monotonic() < deadline:
            with request(f"{url}?$top=20", token=token) as response:
                history = json.load(response)["value"]
            run = next((item for item in history if item.get("requestId") == refresh_id), {})
            status = run.get("status")
            if status == "Completed":
                current = json.loads((control.ROOT/"published.json").read_text())
                if current != proof:
                    raise RuntimeError("Snapshot advanced during refresh")
                query = 'EVALUATE ROW("n",[Số giao dịch],"v",[Tổng VND],"m",COUNTROWS(Merchants),"d",COUNTROWS(Diagnostics))'
                with request(url.rsplit("/",1)[0]+"/executeQueries",token=access_token(),
                             data=json.dumps({"queries":[{"query":query}]}).encode(),
                             content_type="application/json") as result:
                    row=json.load(result)["results"][0]["tables"][0]["rows"][0]
                if [row[k] for k in ("[n]","[v]","[m]","[d]")] != [
                        proof["totals"][1], proof["totals"][3], proof["rows"]["merchants"], proof["rows"]["analysis"]]:
                    raise RuntimeError("DAX verification failed")
                print(f"Power BI refresh completed: {refresh_id}")
                return
            if status in {"Failed", "Cancelled", "Disabled"}:
                raise RuntimeError(f"Power BI refresh {refresh_id}: {status}")
            time.sleep(15)
        raise TimeoutError(f"Timed out waiting for Power BI refresh {refresh_id}")

    snapshot = publish_hdfs_csv()
    gate >> snapshot
    refresh_power_bi(snapshot)


dag = pos_daily()
