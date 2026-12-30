"""Independent reference-data refresher. One immutable USD quote per processing date."""
import logging
import os
import time
from dataclasses import asdict

from control import ROOT, atomic
from fx import daily_rate


if __name__ == "__main__":
    os.umask(0o007)
    ROOT.mkdir(parents=True, exist_ok=True)
    while True:
        try:
            rate = daily_rate(ROOT/"fx")
            atomic(ROOT/"rates.json",dict(currency="USD", **asdict(rate)))
            time.sleep(60)
        except Exception as exc:
            logging.error("FX unavailable: %s",type(exc).__name__)
            time.sleep(30)
