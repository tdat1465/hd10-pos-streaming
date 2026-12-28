import json
from pathlib import Path
from uuid import uuid4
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
    @task(retries=2, retry_delay=timedelta(minutes=5), execution_timeout=timedelta(minutes=45))
    def publish_hdfs_csv():
        subprocess.run([
            "/opt/spark/bin/spark-submit", "--master", "local[2]", "--conf",
            "spark.sql.shuffle.partitions=4", "--conf", "spark.hadoop.dfs.replication=1",
            "/app/snapshot.py",
        ], check=True, timeout=2400)

    @task(execution_timeout=timedelta(minutes=33))
    def refresh_power_bi():
        mode = os.getenv("POWERBI_REFRESH", "disabled")
        if mode == "disabled":
            raise AirflowSkipException("Power BI disabled")
        if mode == "desktop":
            job = Path("/bridge") / uuid4().hex
            job.with_suffix(".request").touch()
            for _ in range(360):
                result = job.with_suffix(".json")
                if result.exists():
                    proof = json.loads(result.read_text())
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
        with request(url, token=token, data=b'{}',
                     content_type="application/json") as response:
            location = response.headers.get("Location")
            refresh_id = (location.rstrip("/").rsplit("/", 1)[-1] if location
                          else response.headers.get("x-ms-request-id") or response.headers.get("RequestId"))
            if response.status != 202 or not refresh_id:
                raise RuntimeError("Power BI did not return a refresh ID")
        deadline = time.monotonic() + 30 * 60
        while time.monotonic() < deadline:
            with request(f"{url}?$top=20", token=token) as response:
                history = json.load(response)["value"]
            run = next((item for item in history if item.get("requestId") == refresh_id), {})
            status = run.get("status")
            if status == "Completed":
                print(f"Power BI refresh completed: {refresh_id}")
                return
            if status in {"Failed", "Cancelled", "Disabled"}:
                raise RuntimeError(f"Power BI refresh {refresh_id}: {status}")
            time.sleep(15)
        raise TimeoutError(f"Timed out waiting for Power BI refresh {refresh_id}")

    publish_hdfs_csv() >> refresh_power_bi()


dag = pos_daily()
