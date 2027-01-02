"""Run only on an empty Compose project. See ops/RUNBOOK.md."""
import csv
import os
import tempfile
from urllib.request import urlopen

from compose_smoke import ROOT, BASE, compose, wait_until


def metrics():
    try:
        with urlopen(BASE+"/metrics",timeout=5) as r:
            return dict(line.split() for line in r.read().decode().splitlines())
    except OSError:
        return {}


def main():
    sources = ["part0.csv","part1.csv","part2.csv"]
    assert os.environ.get("EXPECTED_SOURCES") == ",".join(sources)
    assert not metrics().get("pos_received"), "Start with empty volumes"
    with (ROOT/"data/sample.csv").open(encoding="utf8",newline="") as f:
        header,*rows = csv.reader(f)
    assert len(rows)==12
    for i,source in enumerate(sources):
        with tempfile.NamedTemporaryFile(mode="w",suffix=".csv",dir=ROOT/"data",
                                         newline="",encoding="utf8",delete=False) as f:
            csv.writer(f).writerows([header,*rows[i*4:i*4+4]])
        try:
            print(compose("run","--rm","--no-deps","producer","/data/"+os.path.basename(f.name),
                          "--source-id",source,"--fast"))
        finally:
            os.unlink(f.name)
        target = str(4*(i+1))
        wait_until(lambda:metrics().get("pos_received")==target,300,"Observer failed to catch up")
        m = metrics()
        assert m["pos_ready"] == str(int(i==2)), m
        print(target,"ready",m["pos_ready"])
    root = os.getenv("POS_HDFS_PATH","/pos")
    files = compose("exec","-T","namenode","hdfs","--config","/hadoop-conf",
                    "dfs","-ls","-R",root+"/events").splitlines()
    parts = [line.split()[-1] for line in files if line.endswith(".parquet")]
    assert len(parts)==len({p.rsplit("/",1)[0] for p in parts})==3,parts
    print("12 transactions, 3 batches, 3 Parquet files",parts)


if __name__ == "__main__":
    main()
