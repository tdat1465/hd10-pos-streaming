"""Offline, local Docker volume backup. Restore only trusted archives to a NEW project."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess

CORE = {"kafka-data","namenode-data","datanode-data","control"}
ALLOWED = CORE | {"airflow-state","live","kafka2-data","kafka3-data","datanode2-data","datanode3-data"}


def docker(*args):
    return subprocess.check_output(["docker",*args],text=True).strip()


def sha(path):
    h=hashlib.sha256()
    with path.open("rb") as src:
        for chunk in iter(lambda:src.read(1048576),b""):
            h.update(chunk)
    return h.hexdigest()


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("mode",choices=["save","restore"])
    parser.add_argument("project")
    parser.add_argument("folder",type=Path)
    args=parser.parse_args()
    project=args.project
    if not re.fullmatch("[a-z0-9][a-z0-9_-]*",project):
        raise ValueError("Invalid project")
    folder=args.folder.resolve()
    if docker("ps","--filter","label=com.docker.compose.project="+project,"-q"):
        raise RuntimeError("Stop all project containers first")
    existing=set(docker("volume","ls","-q").splitlines())
    manifest=folder/"volumes.json"
    saving=args.mode=="save"
    if saving:
        folder.mkdir(exist_ok=False,parents=True)
        names={n:None for n in sorted(ALLOWED) if project+"_"+n in existing}
    else:
        names=json.loads(manifest.read_text())
        if any(v.startswith(project+"_") for v in existing):
            raise RuntimeError("Restore requires a new project")
        for n,h in names.items():
            if n not in ALLOWED or sha(folder/(n+".tar"))!=h:
                raise ValueError("Unrecognized or corrupt backup")
    if not CORE.issubset(names):
        raise ValueError("Incomplete backup")
    for n in names:
        volume=project+"_"+n
        if docker("ps","--filter","volume="+volume,"-q"):
            raise RuntimeError("Volume still mounted by a running container")
        if not saving:
            docker("volume","create","--label","com.docker.compose.project="+project,
                   "--label","com.docker.compose.volume="+n,volume)
        target="/archive/"+n+".tar"
        docker("run","--rm","--network","none","-v",volume+":/vol"+(":ro" if saving else ""),
               "-v",str(folder)+":/archive"+("" if saving else ":ro"),
               "python:3.11-slim","tar","-cf" if saving else "-xf",target,"-C","/vol",
               *(["."] if saving else []))
        if saving:
            names[n]=sha(folder/(n+".tar"))
        print(args.mode,n,flush=True)
    if saving:
        manifest.write_text(json.dumps(names,indent=2))


if __name__=="__main__":
    main()
