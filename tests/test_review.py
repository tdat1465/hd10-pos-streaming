import json
import tempfile
import unittest
from pathlib import Path
from live import update

ROOT = Path(__file__).resolve().parents[1]


def event(key, seconds, city, value):
    return (key, "success", 0, value, city, "A", "U", seconds, 0, 1,
            "demo", "25000", "2020-01-01", "")


class ReviewTests(unittest.TestCase):
    def test_late_events_and_population_coverage(self):
        with tempfile.TemporaryDirectory() as tmp:
            update(tmp, [event("a", 300, "San Jose, CA", 10000000),
                         event("b", 0, "Oakland, CA", 1)], 0)
            d = update(tmp, [event("c", 200, "ONLINE", 9),
                             event("d", 301, "San Jose, CA", 2)], 1)
            self.assertEqual(d["groups"]["User5m"], [{"label": "U", "attempts": 3}])
            self.assertEqual(d["geo"]["matched"], 2)
            self.assertAlmostEqual(d["geo"]["total_vnd"], 1)
            self.assertEqual(d["groups"]["City"][0]["large_count"], 1)
            self.assertEqual(d["groups"]["Month"][0]["attempts"], 4)

    def test_unknown_city_and_single_match(self):
        with tempfile.TemporaryDirectory() as tmp:
            d = update(tmp, [event("a", 0, "Oakland, CA", 1),
                             event("b", 1, "Oakland, OR", 4)], 1)
            self.assertEqual(d["geo"]["matched"], 1)
            self.assertIsNone(d["geo"]["mean"])

    def test_risk_charts_bind_to_model(self):
        model = (ROOT / "powerbi/POS.SemanticModel/definition/tables/Diagnostics.tmdl").read_text("utf8")
        page = ROOT / "powerbi/POS.Report/definition/pages/diagnostics"
        measures = set()
        for file in page.glob("visuals/*/visual.json"):
            visual = json.loads(file.read_text("utf8"))["visual"]
            if not visual["visualType"].endswith("Chart"):
                continue
            field = visual["query"]["queryState"]["Y"]["projections"][0]["field"]["Measure"]
            self.assertEqual(field["Expression"]["SourceRef"]["Entity"], "Diagnostics")
            self.assertIn("measure '" + field["Property"] + "'", model)
            measures.add(field["Property"])
        self.assertEqual(len(measures), 4)
