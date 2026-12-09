import os
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import patch

from contracts import csv_events
from fx import daily_rate, from_html, from_xml
from gateway import report_path

ROOT = Path(__file__).resolve().parents[1]
XML = b'''<ExrateList><DateTime>12/09/2026 9:00 AM</DateTime>
<Exrate CurrencyCode="EUR" Transfer="29,000.00"/>
<Exrate CurrencyCode="USD" Buy="25,000.00" Transfer="25,123.50" Sell="26,000.00"/>
</ExrateList>'''
HTML = b'''<html><body>Updated at 9:00 on 09/12/2026<table>
<tr><td><img alt="flag"/> USD</td><td>US DOLLAR</td><td>25000</td>
<td><span>25,123.50</span></td><td>26000</td></tr></table></body></html>'''


class ContractsTest(unittest.TestCase):
    def test_csv_source_id_and_quoted_fields(self):
        source = ROOT / "data" / "sample.csv"
        first = list(csv_events(source, "fixture"))
        self.assertEqual(len(first), 12)
        self.assertEqual(len({row["transaction_id"] for row in first}), 12)
        self.assertEqual(first, list(csv_events(source, "fixture")))
        self.assertNotEqual(first[0]["transaction_id"], next(csv_events(source, "other"))["transaction_id"])
        self.assertEqual(first[0]["merchant_name"], "Metro, Market")
        self.assertEqual(first[6]["amount"], "$1,234.56")

    def test_xml_and_html_parse_transfer(self):
        self.assertEqual(from_xml(XML), ("25123.50", "12/09/2026 9:00 AM"))
        self.assertEqual(from_html(HTML), ("25123.50", "9:00 on 09/12/2026"))
        embedded = b'''<input type="hidden" value="{&quot;UpdatedDate&quot;:&quot;2026-12-09T15:27:59+07:00&quot;,&quot;Data&quot;:[{&quot;currencyCode&quot;:&quot;USD&quot;,&quot;transfer&quot;:&quot;25760.00&quot;}]}">'''
        self.assertEqual(from_html(embedded), ("25760.00", "2026-12-09T15:27:59+07:00"))

    @patch.dict(os.environ, {"FX_DEMO_RATE": ""})
    def test_html_fallback_cached_only_for_current_day(self):
        with tempfile.TemporaryDirectory() as directory:
            cache = Path(directory)
            day = date(2026, 12, 9)
            def fetch(url):
                if "pXML" in url:
                    raise OSError("offline")
                return HTML
            result = daily_rate(cache, today=day, fetch=fetch)
            self.assertEqual(result.source, "vcb_html")
            def unavailable(url):
                raise OSError("offline")
            self.assertEqual(result, daily_rate(cache, today=day, fetch=unavailable))
            with self.assertRaisesRegex(RuntimeError, "Both Vietcombank sources"):
                daily_rate(cache, today=date(2026, 12, 10), fetch=unavailable)

    def test_gateway_ignores_uncommitted_directories(self):
        with patch("gateway.entries", side_effect=[
            [{"type": "DIRECTORY", "pathSuffix": suffix} for suffix in ("._pending", "run-1", "run-2")],
            [{"type": "FILE", "pathSuffix": "part-000.csv"}],
        ]):
            self.assertEqual(report_path("merchants"), "/pos/reports/run-2/merchants/part-000.csv")


if __name__ == "__main__":
    unittest.main()
