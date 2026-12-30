import json
from pathlib import Path
import os
import shutil
import re
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import quote
from urllib.request import urlopen

WEBHDFS = os.environ.get("WEBHDFS", "http://namenode:9870/webhdfs/v1").rstrip("/")
REPORT_ROOT = os.environ.get("WEBHDFS_REPORT_ROOT", "/pos/reports").rstrip("/")
WEBHDFS_TIMEOUT = float(os.getenv("WEBHDFS_TIMEOUT", "45"))
REPORTS = {"merchants.csv": "merchants", "analysis.csv": "analysis", "fraud.csv":"fraud"}


def request(path, operation):
    return urlopen(
        f"{WEBHDFS}{quote(path, safe='/')}?op={operation}&user.name=pos",
        timeout=WEBHDFS_TIMEOUT,
    )


def entries(path):
    with request(path, "LISTSTATUS") as response:
        return json.load(response)["FileStatuses"]["FileStatus"]


def report_path(report,version=None):
    if not version and os.getenv("CONTROL"):
        version = json.loads((Path(os.environ["CONTROL"])/"published.json").read_text())["snapshot"]
    latest = version or max(
        item["pathSuffix"] for item in entries(REPORT_ROOT)
        if item["type"] == "DIRECTORY" and item["pathSuffix"].startswith("run-")
    )
    folder = f"{REPORT_ROOT}/{latest}/{report}"
    files = [item["pathSuffix"] for item in entries(folder)
             if item["type"] == "FILE" and item["pathSuffix"].endswith(".csv")]
    if len(files) != 1:
        raise ValueError("Expected one CSV in the committed report")
    return f"{folder}/{files[0]}"


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path in ("/live", "/live.json"):
            html = self.path == "/live"
            path = (Path(__file__).with_name("live.html") if html else
                    Path(os.environ.get("LIVE_DIR", "/live")) / "live.json")
            try:
                body = path.read_bytes()
            except OSError:
                self.send_error(503, "Waiting for Spark")
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8" if html else "application/json")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if self.path == "/":
            body = b"HD10 POS reports\n/merchants.csv\n/analysis.csv\n/fraud.csv\n/metrics\n/health\n"
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if self.path in ("/metrics","/health"):
            try:
                live = Path(os.environ["LIVE_DIR"])
                metrics = json.loads((live/"metrics.json").read_text())
                metrics["heartbeat_age"] = int(time.time()-metrics.pop("at"))
                metrics["data_age"] = int(time.time()-(live/"live.json").stat().st_mtime)
                ok = not (not metrics["ready"] or metrics["backlog"] or metrics["blocked"] or metrics["pending_fx"] or metrics["heartbeat_age"]>60
                          or metrics["data_age"]>int(os.getenv("STALE_SECONDS","120")))
                body = "".join(f"pos_{k} {v}\n" for k,v in metrics.items()).encode()
                self.send_response(200 if ok or self.path=="/metrics" else 503)
                self.send_header("Content-Type","text/plain; version=0.0.4")
                self.end_headers()
                self.wfile.write(body)
            except (OSError,ValueError):
                self.send_error(503,"No observer heartbeat")
            return
        match = re.fullmatch(r"/(?:(run-[0-9]{8}T[0-9]{12}Z)/)?([a-z]+[.]csv)",self.path)
        report = REPORTS.get(match[2]) if match else None
        if report is None:
            self.send_error(404)
            return
        try:
            source = request(report_path(report,match[1]), "OPEN")
        except (OSError, KeyError, ValueError) as error:
            self.log_error("%s", error)
            self.send_error(503, "No readable HDFS report. Generate the snapshot first.")
            return
        with source:
            self.send_response(200)
            self.send_header("Content-Type", "text/csv; charset=utf-8")
            if source.headers.get("Content-Length"):
                self.send_header("Content-Length", source.headers["Content-Length"])
            self.end_headers()
            shutil.copyfileobj(source, self.wfile)


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8090), Handler).serve_forever()
