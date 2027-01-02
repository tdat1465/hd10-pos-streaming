import json
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from datetime import date

import control
import fx
import gateway
import pbi_worker
from contracts import csv_events


class Gate(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.db = control.connect(self.root)
        self.addCleanup(self.db.close)
        self.path = Path(__file__).resolve().parents[1]/"data/sample.csv"
        self.topic = os.getenv("KAFKA_TOPIC","pos")
        control.prepare(self.db,self.path,"sample",self.topic)

    def test_wait_for_every_partition_and_file(self):
        self.assertEqual(control.readiness(self.db),"WAIT")
        control.close_source(self.db,"sample",12,{0:7,1:5})
        control.committed(self.db,0,"one",[(0,0,7,7),(1,0,4,4)],"today")
        self.assertEqual(control.readiness(self.db),"WAIT")
        control.committed(self.db,1,"two",[(1,4,5,1)],"today")
        self.assertEqual(control.readiness(self.db,["sample","missing"]),"WAIT")
        self.assertEqual(control.readiness(self.db),"READY")
        control.incident(self.db,"conflict","id")
        self.assertEqual(control.readiness(self.db),"BLOCK")

    def test_offset_gap_and_batch_reuse(self):
        with self.assertRaises(ValueError):
            control.committed(self.db,0,"first",[(0,1,3,2)],"today")
        for i in range(2):
            control.committed(self.db,0,"first",[(0,0,3,3)],"today")
        with self.assertRaises(ValueError):
            control.committed(self.db,0,"changed",[(0,3,4,1)],"today")

    def test_missing_extra_swapped_and_duplicates(self):
        rows=list(self.db.execute("SELECT id,hash,status,cents,merchant,stamp,0 FROM expected ORDER BY cents"))
        control.check_ids(self.db,rows)
        for bad in (rows[1:], rows+[("extra",*rows[0][1:])], [("swapped",*rows[0][1:])]+rows[1:],
                    [(*rows[0][:3],rows[1][3],*rows[0][4:]),(*rows[1][:3],rows[0][3],*rows[1][4:])]+rows[2:]):
            with self.assertRaises(ValueError):
                control.check_ids(self.db,bad)
        with self.assertRaises(sqlite3.IntegrityError):
            control.check_ids(self.db,rows+rows)

    def test_schema_and_replacement(self):
        other = self.root/"other.csv"
        other.write_bytes(self.path.read_bytes().replace(b"$10.00",b"$99.00"))
        with self.assertRaises(ValueError):
            control.prepare(self.db,other,"sample",self.topic)
        other.write_text("amount,wrong\n1,2")
        with self.assertRaises(ValueError):
            control.prepare(self.db,other,"new",self.topic)

    def test_money_and_sensitive_input(self):
        row=next(csv_events(self.path,"sample"))
        for bad in ["1,2,3","$$12","1.234","10,00","1$2"]:
            self.assertEqual(control.expected_row(dict(row,amount=bad),"sample",control.card_key(self.db))[2],"invalid")
        with self.assertRaises(ValueError):
            control.payload(dict(row,card="1234567890123456"),control.card_key(self.db))

    def test_token_and_lineage(self):
        row = next(csv_events(self.path,"sample"))
        key = control.card_key(self.db)
        def encoded(**changes):
            return json.loads(control.payload(dict(row,**changes),key))
        first = encoded()
        self.assertEqual((first["source_id"], first["source_row"]),("sample","1"))
        self.assertRegex(first["card"],r"^card_[0-9a-f]{64}$")
        self.assertEqual(first["card"],encoded(amount="$99")["card"])
        self.assertNotEqual(first["card"],encoded(user_id="another")["card"])
        self.assertNotEqual(first["card"],encoded(card="3")["card"])
        self.assertEqual(key,control.card_key(self.db))

    def test_old_fx_is_rejected(self):
        with patch.dict(os.environ,{"FX_DEMO_RATE":""}):
            body=b'<ExrateList><DateTime>01/01/2020 9:00:00 AM</DateTime><Exrate CurrencyCode="USD" Transfer="25000"/></ExrateList>'
            with self.assertRaises(RuntimeError):
                fx.daily_rate(self.root,today=date(2025,1,2),fetch=lambda _:body)
            self.assertFalse((self.root/"2025-01-02.json").exists())

    def test_pinned_snapshot(self):
        with patch("gateway.entries",return_value=[dict(type="FILE",pathSuffix="part.csv")]):
            self.assertIn("/run-1/",gateway.report_path("analysis","run-1"))
        with patch("pbi_worker.urlopen") as opened, patch("pbi_worker.api") as api:
            opened.return_value.__enter__.return_value.read.return_value=b"corrupt"
            with self.assertRaisesRegex(ValueError,"checksum"):
                pbi_worker.refresh("w","m",dict(snapshot="run-20261230T010101000000Z",sha256={"merchants.csv":"bad"}))
            api.assert_not_called()
