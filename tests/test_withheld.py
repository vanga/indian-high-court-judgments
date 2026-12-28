import io
import json
import tempfile
import unittest
from pathlib import Path

from pydantic import ValidationError

from scripts import withheld_registry as cli
from src.utils.withheld import (
    RegistryError,
    RegistryStore,
    WithheldRecord,
    WithheldRegistry,
    find_restriction,
    public_row,
)

CNR = "HCXX010000012024"


def record(**kw):
    base = dict(
        court_code="27_1", bench="newos", year=2024, cnr=CNR, decision_date="2024-01-02",
        files=[f"{CNR}_1_2024-01-02.pdf"], reason="court_restriction",
        evidence="Privacy warning", source="ticket-1", reviewed_by="AB",
    )
    return WithheldRecord(**{**base, **kw})


class FakeS3:
    def __init__(self, private=True, body=None):
        self.private, self.body, self.puts = private, body, []

    def get_public_access_block(self, Bucket):
        names = ("BlockPublicAcls", "IgnorePublicAcls", "BlockPublicPolicy", "RestrictPublicBuckets")
        return {"PublicAccessBlockConfiguration": {n: self.private for n in names}}

    def get_object(self, Bucket, Key):
        if self.body is None:
            raise RuntimeError("AccessDenied")
        return {"ETag": '"v1"', "Body": io.BytesIO(self.body)}

    def put_object(self, **kw):
        self.puts.append(kw)
        return {"ETag": '"v2"'}


class DetectorTest(unittest.TestCase):
    def test_finds_known_wording(self):
        for text in (
            "Privacy warning : No part of this Order shall be uploaded on any\npublic domain or portal",
            "Privacy Warning : Digitally signed by X Date: 2025 No part of this order shall be uploaded",
            "No part of this Order shall be up-\nloaded. PRIVACY  WARNING",
            "No part of this judgment shall be published without leave.",
            "This order shall not be uploaded on the website.",
        ):
            self.assertIsNotNone(find_restriction(text), text)

    def test_ignores_ordinary_wording(self):
        for text in (
            "", None,
            "This order be uploaded forthwith.",
            "The Petitioner shall upload the amended Petition. The notice was not published.",
            "All parties shall act on a copy of this order.",
            "The order of the Collector was not published in the gazette.",
        ):
            self.assertIsNone(find_restriction(text), text)


class RegistryTest(unittest.TestCase):
    def test_match_by_file_and_identity(self):
        reg = WithheldRegistry([record()])
        self.assertTrue(reg.match(filename=f"court/orders/{CNR}_1_2024-01-02.pdf#page=1"))
        self.assertTrue(reg.match(filename=f"{CNR}_1_2024-01-02.json"))
        self.assertTrue(reg.match(cnr=CNR, decision_date="2024-01-02", filename="orders_2024_9_7.pdf"))
        self.assertIsNone(reg.match(cnr=CNR, decision_date="2024-05-05"))
        self.assertIsNone(reg.match(cnr=CNR))
        self.assertIsNone(reg.match())

    def test_case_scope_and_release(self):
        reg = WithheldRegistry([record(scope="case")])
        self.assertTrue(reg.match(cnr=CNR, decision_date="2024-05-05"))
        rec = reg.set_status(reg.records[0].withheld_id, "released", "AB")
        self.assertEqual(rec.status, "released")
        self.assertIsNone(reg.match(cnr=CNR, decision_date="2024-01-02"))
        self.assertEqual(reg.public_rows(), [])

    def test_proposed_is_blocked(self):
        self.assertEqual(record().status, "proposed")
        self.assertTrue(WithheldRegistry([record()]).match(cnr=CNR, decision_date="2024-01-02"))

    def test_add_merges_files_and_keeps_decision(self):
        reg = WithheldRegistry([record(status="released")])
        reg.add(record(files=["orders_2024_9_1.pdf"]))
        self.assertEqual(len(reg.records), 1)
        self.assertEqual(len(reg.records[0].files), 2)
        self.assertEqual(reg.records[0].status, "released")

    def test_invalid_records_rejected(self):
        for bad in ({"reason": "because"}, {"court_code": "27~1"}, {"cnr": " "}, {"decision_date": "02-01-2024"}):
            with self.assertRaises(ValidationError):
                record(**bad)
        with self.assertRaises(ValueError):
            WithheldRegistry([record(withheld_id="a")]).set_status("a", "confirmed", " ")


class PublicViewTest(unittest.TestCase):
    def test_public_row_identifies_the_order_only_by_cnr(self):
        row = public_row(record())
        self.assertEqual(
            set(row),
            {"withheld", "cnr", "withheld_id", "withheld_reason", "court_code", "bench", "year",
             "withheld_on", "pdf_sha256"},
        )
        self.assertEqual(row["cnr"], CNR)
        text = json.dumps(row)
        for secret in ("2024-01-02", "ticket-1", "Privacy", "AB"):
            self.assertNotIn(secret, text)


class StoreTest(unittest.TestCase):
    def test_missing_or_corrupt_register_raises(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "r.json"
            with self.assertRaises(RegistryError):
                RegistryStore(str(path)).load()
            path.write_text("{}")
            with self.assertRaises(RegistryError):
                RegistryStore(str(path)).load()
        with self.assertRaises(RegistryError):
            RegistryStore("s3://b/r.json", FakeS3(body=None)).load()

    def test_public_bucket_refused(self):
        s3 = FakeS3(private=False)
        with self.assertRaises(RegistryError):
            RegistryStore("s3://b/r.json", s3).save(WithheldRegistry(), create=True)
        self.assertEqual(s3.puts, [])

    def test_s3_writes_are_conditional(self):
        s3 = FakeS3(body=WithheldRegistry([record()]).dumps().encode())
        store = RegistryStore("s3://b/r.json", s3)
        with self.assertRaises(RegistryError):
            store.save(WithheldRegistry())
        store.save(store.load())
        self.assertEqual(s3.puts[0]["IfMatch"], '"v1"')

    def test_cli_round_trip(self):
        with tempfile.TemporaryDirectory() as d:
            reg, src, out = (str(Path(d) / n) for n in ("r.json", "n.csv", "public.json"))
            Path(src).write_text(
                "year,bench,cnr,date,caseno,file\n"
                f"2024,newos,{CNR},2024-01-02,X/1/2024,a_1.pdf\n"
                f"2024,newos,{CNR},2024-01-02,X/1/2024,b_1.pdf\n"
            )
            run = lambda *a: cli.main(["--registry", reg, *a])
            run("init")
            with self.assertRaises(RegistryError):
                run("init")
            run("import", src, "--court", "27_1", "--reason", "court_restriction", "--source", "t")
            run("export-public", "--output", out)
            loaded = RegistryStore(reg).load()
            self.assertEqual([r.files for r in loaded.records], [["a_1.pdf", "b_1.pdf"]])
            self.assertEqual(Path(reg).stat().st_mode & 0o077, 0)
            self.assertNotIn(CNR, Path(out).read_text())


if __name__ == "__main__":
    unittest.main()
