import base64
import re
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from live import update
from pbi_worker import definition, refresh


class StreamingTests(unittest.TestCase):
    def test_replay_and_restart(self):
        with tempfile.TemporaryDirectory() as folder:
            first = ("a", "success", 6, 100)
            update(folder, [first], 1)
            data = update(folder, [("a", "success", 6, 150), ("b", "fraud", 6, 0),
                                   ("c", "success", 7, -5)], 2)
            self.assertEqual(data["vnd"], 95)
            self.assertEqual(data["hours"][6:8], [2, 1])
            data = update(folder, [first, first], "bootstrap")
            self.assertEqual(data["counts"], {"success": 1})

    def test_embedded_sources(self):
        parts = definition({"analysis.csv": b"x", "merchants.csv": b"y"})["definition"]["parts"]
        model = b"".join(base64.b64decode(p["payload"]) for p in parts)
        self.assertEqual(model.count(b"Binary.Decompress"), 2)
        self.assertNotIn(b"Web.Contents", model)

    @patch("pbi_worker.time.sleep")
    @patch("pbi_worker.urlopen")
    @patch("pbi_worker.api")
    def test_reject_stale_dax(self, api, opened, sleep):
        opened.return_value.__enter__.return_value.read.side_effect = [
            b"transaction_count,total_vnd\n2,100\n", b"dimension\nHour\n"]
        api.side_effect = [({}, None), ({"requestid": "new"}, None),
                           ({}, {"value": [{"requestId": "old", "status": "Completed"}]}),
                           ({}, {"value": [{"requestId": "new", "status": "Completed"}]}),
                           ({}, {"results": [{"tables": [{"rows": [
                               {"[n]": 2, "[v]": 99, "[m]": 1, "[d]": 1}]}]}]})]
        with self.assertRaisesRegex(ValueError, "DAX"):
            refresh("workspace", "model")
        self.assertEqual(sleep.call_count, 2)
        query = api.call_args.args[1]["queries"][0]["query"]
        model = Path(__file__).resolve().parents[1] / "powerbi/POS.SemanticModel/definition/tables/Merchants.tmdl"
        measures = re.findall("measure '([^']+)'", model.read_text("utf8"))
        self.assertEqual(re.findall(r"\[([^\]]+)\]", query), measures)
