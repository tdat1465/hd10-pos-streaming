"""Host-side Fabric CLI worker. Use a dedicated HD10 import model only."""
import base64
import hashlib
import re
from control import atomic
import csv
import io
import json
import os
import subprocess
import tempfile
import time
import zlib
from pathlib import Path
from urllib.request import urlopen
from uuid import UUID

ROOT = Path(__file__).resolve().parents[1]
BRIDGE = ROOT / "results/local-work/bridge"
FAB = os.getenv("FAB", "fab")


def api(path, body=None, audience="powerbi"):
    cmd = [FAB, "api", path, "-A", audience, "--json", "--show_headers"]
    with tempfile.TemporaryDirectory() as tmp:
        if body is not None:
            file = Path(tmp) / "input.json"
            file.write_text(json.dumps(body))
            cmd.extend(["-X", "post", "-i", str(file)])
        result = subprocess.run(cmd, capture_output=True, timeout=150)
        data = json.loads(result.stdout)["result"]["data"][0]
    print(path.split("/")[-1], data["status_code"], flush=True)
    if data["status_code"] not in (200, 202):
        raise RuntimeError(str(data.get("text", {}))[:250])
    return {k.lower(): v for k, v in data.get("headers", {}).items()}, data.get("text")


def definition(files, snapshot=None):
    model = ROOT / "powerbi/POS.SemanticModel"
    parts = []
    for file in [model / "definition.pbism", *model.glob("definition/**/*.tmdl")]:
        text = file.read_text("utf8")
        if snapshot and file.name == "Merchants.tmdl":
            text = text.replace("table Merchants",f'table Merchants\n\n\tmeasure SnapshotVersion = "{snapshot}"\n\t\tisHidden',1)
        for name, raw in files.items():
            target = f'Web.Contents(CsvBaseUrl, [RelativePath="{name}"])'
            if target in text:
                encoded = base64.b64encode(zlib.compress(raw)[2:-4]).decode()
                chunks = ",".join('"' + encoded[i:i+24000] + '"' for i in range(0, len(encoded), 24000))
                text = text.replace(target, "Binary.Decompress(Binary.FromText(Text.Combine({" +
                                    chunks + "}), BinaryEncoding.Base64), Compression.Deflate)")
        if "Web.Contents" in text:
            raise ValueError("Unexpected data source")
        parts.append(dict(path=file.relative_to(model).as_posix(), payloadType="InlineBase64",
                          payload=base64.b64encode(text.encode()).decode()))
    return {"definition": {"parts": parts}}


def refresh(workspace, model, proof=None):
    snapshot = proof["snapshot"] if proof else None
    if snapshot and not re.fullmatch(r"run-[0-9]{8}T[0-9]{12}Z",snapshot):
        raise ValueError("Invalid snapshot")
    prefix = snapshot + "/" if snapshot else ""
    journal = BRIDGE/(snapshot+".post") if snapshot else None
    files = {}
    for name in ("merchants.csv", "analysis.csv"):
        with urlopen("http://127.0.0.1:8090/" + prefix + name, timeout=60) as response:
            files[name] = response.read()
            if proof and hashlib.sha256(files[name]).hexdigest() != proof["sha256"][name]:
                raise ValueError("Snapshot checksum mismatch")
    merchants, diagnostics = [list(csv.DictReader(io.StringIO(b.decode("utf-8-sig")))) for b in files.values()]
    expected = [sum(int(row[k]) for row in merchants) for k in ("transaction_count", "total_vnd")]
    expected.extend([len(merchants), len(diagnostics)])
    base = f"datasets/{model}/"
    if journal and journal.exists():
        previous = json.loads(journal.read_text())
        rid = previous["requestId"]
        if not rid or previous["model"] != str(model):
            raise RuntimeError("Check refresh history before resubmission")
    else:
        headers, _ = api(f"workspaces/{workspace}/semanticModels/{model}/updateDefinition",
                         definition(files,snapshot), "fabric")
        if "x-ms-operation-id" in headers:
            for _ in range(35):
                time.sleep(5)
                _, operation = api("operations/" + headers["x-ms-operation-id"], audience="fabric")
                if operation["status"] == "Succeeded":
                    break
                if operation["status"] in ("Failed", "Cancelled"):
                    raise RuntimeError(operation["status"])
            else:
                raise TimeoutError("Fabric update")
        if journal:
            # A crash without a receipt is ambiguous. Never automatically repeat this POST.
            with journal.open("x") as f:
                json.dump({"model":str(model),"requestId":None}, f)
        headers, _ = api(base + "refreshes", {})
        rid = headers.get("location", "").rstrip("/").split("/")[-1] or headers.get("x-ms-request-id") or headers.get("requestid")
        if not rid:
            raise RuntimeError("Missing request ID, headers: " + str(list(headers)))
        if journal:
            atomic(journal,{"model":str(model),"requestId":rid})
    for _ in range(55):
        time.sleep(8)
        _, history = api(base + "refreshes?$top=20")
        status = next((r["status"] for r in history["value"] if r["requestId"] == rid), None)
        if status == "Completed":
            break
        if status in ("Failed", "Cancelled", "Disabled"):
            raise RuntimeError(status)
    else:
        raise TimeoutError("Power BI refresh")
    query = """EVALUATE ROW("n", [Số giao dịch], "v", [Tổng VND],
                            "m", COUNTROWS(Merchants), "d", COUNTROWS(Diagnostics))"""
    if snapshot:
        query = query[:-1] + ', "snapshot", [SnapshotVersion])'
    _, data = api(base + "executeQueries", {"queries": [{"query": query}]})
    row = data["results"][0]["tables"][0]["rows"][0]
    if [row[k] for k in ("[n]", "[v]", "[m]", "[d]")] != expected:
        raise ValueError("DAX and HDFS differ")
    if snapshot and row.pop("[snapshot]",None) != snapshot:
        raise ValueError("DAX snapshot mismatch")
    return dict(status=status, requestId=rid, verified=row, snapshot=snapshot)


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("workspace", type=UUID)
    parser.add_argument("model", type=UUID)
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    BRIDGE.mkdir(exist_ok=True, parents=True)
    while True:
        for job in BRIDGE.glob("*.request"):
            if time.time() - job.stat().st_mtime > 1700:
                continue
            try:
                proof = json.loads(job.read_text())
                if proof["snapshot"] != job.stem:
                    raise ValueError("Job mismatch")
                result = refresh(args.workspace, args.model, proof)
            except Exception as exc:
                print(type(exc).__name__, str(exc)[:250], flush=True)
                result = dict(status="Failed",snapshot=job.stem)
            tmp = job.with_suffix(".tmp")
            tmp.write_text(json.dumps(result))
            tmp.replace(job.with_suffix(".json"))
            job.unlink()
            print(result, flush=True)
            if args.once:
                raise SystemExit(0 if result["status"] == "Completed" else 1)
        time.sleep(3)
