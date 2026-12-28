import io
import json
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

import download
from scripts.remove_withheld import Remover, partitions
from src.utils import withheld_gate
from src.utils.withheld import RegistryError, RegistryStore, WithheldRecord, WithheldRegistry
from src.utils import s3_utils
from src.utils.withheld_gate import WithheldGate, flag_rows, public_list, public_summary, publish_withheld

CNR, OTHER = "HCBM020000012024", "HCBM020000022024"
NAME, KEEP = f"{CNR}_1_2024-01-02", f"{OTHER}_1_2024-01-02"
NOTICE = "Privacy warning : No part of this Order shall be uploaded on any public domain"
P = "year=2024/court=27_1/bench=newos/"


def record(**kw):
    return WithheldRecord(**{**dict(
        court_code="27_1", bench="newos", year=2024, cnr=CNR, decision_date="2024-01-02",
        files=[f"{NAME}.pdf"], reason="court_restriction"), **kw})


class VersionedS3:
    """In-memory versioned bucket with the calls the remover uses."""

    def __init__(self):
        self.log, self.n = {}, 0  # key -> [(version, body or None)]

    def put_object(self, Bucket, Key, Body, IfMatch=None, **_):
        if IfMatch and IfMatch != self.log[Key][-1][0]:
            raise RuntimeError("PreconditionFailed")
        self.n += 1
        body = Body if isinstance(Body, bytes) else Body.read()
        self.log.setdefault(Key, []).append((f"v{self.n}", body))

    def list_objects_v2(self, Bucket, Prefix):
        return {"KeyCount": sum(k.startswith(Prefix) for k in self.log)}

    def get_object(self, Bucket, Key):
        version, body = self.log[Key][-1]
        return {"ETag": version, "Body": io.BytesIO(body), "ContentLength": len(body)}

    def upload_fileobj(self, f, bucket, key, ExtraArgs=None):
        self.put_object(bucket, key, f.read())

    def delete_objects(self, Bucket, Delete):
        for o in Delete["Objects"]:
            self.log[o["Key"]] = [v for v in self.log[o["Key"]] if v[0] != o["VersionId"]]
        self.log = {k: v for k, v in self.log.items() if v}
        return {}

    def get_paginator(self, _):
        return self

    def paginate(self, Bucket, Prefix):
        yield {"Versions": [
            {"Key": k, "VersionId": v, "IsLatest": i == len(vs) - 1, "Size": len(b)}
            for k, vs in self.log.items() if k.startswith(Prefix)
            for i, (v, b) in enumerate(vs)
        ]}


def make_tar(names, mode="w"):
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode=mode) as t:
        for n in names:
            info = tarfile.TarInfo(n)
            info.size = len(n)
            t.addfile(info, io.BytesIO(n.encode()))
    return buffer.getvalue()


def table(rows):
    buffer = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(rows), buffer)
    return buffer.getvalue()


class TempRegistry(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        self.store = RegistryStore(str(self.dir / "private" / "registry.json"))

    def gate(self, *records, publish=None):
        self.store.save(WithheldRegistry(records), create=True)
        return WithheldGate(self.store, publish)

    def local(self, name, ext=".pdf"):
        path = self.dir / "local" / (name + ext)
        path.parent.mkdir(exist_ok=True)
        path.write_bytes(name.encode())
        return path


class GateTest(TempRegistry):
    def test_new_notice_is_withheld_recorded_and_announced(self):
        published = []
        gate = self.gate(publish=lambda r, parts: published.append([r.public_rows(), sorted(parts)]))
        files = [self.local(NAME), self.local(NAME, ".json"), self.local(KEEP)]
        with patch.object(withheld_gate, "pdf_text", lambda p: NOTICE if CNR in p.name else "ok"):
            self.assertEqual(gate.withhold_local_files(files, "27_1", "newos"), [NAME])
        self.assertEqual([f.exists() for f in files], [False, False, True])
        saved = self.store.load().records[0]
        self.assertEqual((saved.cnr, saved.status, saved.source), (CNR, "proposed", "pipeline"))
        for ext in (".pdf", ".json"):
            self.assertEqual(self.store.get_file(f"files/{saved.withheld_id}/{NAME}{ext}"), NAME.encode())
        self.assertEqual((len(published[0][0]), published[0][1]), (1, [("27_1", 2024, "newos")]))
        self.assertEqual(published[0][0][0]["cnr"], CNR)
        self.assertNotIn(NAME, json.dumps(published))

    def test_registered_order_is_withheld_without_reading_the_pdf(self):
        gate = self.gate(record())
        path = self.local(NAME)
        with patch.object(withheld_gate, "pdf_text", side_effect=AssertionError):
            gate.withhold_local_files([path], "27_1", "newos")
        self.assertFalse(path.exists())

    def test_released_order_is_published(self):
        gate = self.gate(record(status="released"))
        path = self.local(NAME)
        with patch.object(withheld_gate, "pdf_text", lambda p: NOTICE):
            self.assertEqual(gate.withhold_local_files([path], "27_1", "newos"), [])
        self.assertTrue(path.exists())

    def test_failure_keeps_the_file_and_raises(self):
        gate = self.gate()
        path = self.local(NAME)
        with patch.object(withheld_gate, "pdf_text", lambda p: NOTICE), \
             patch.object(self.store, "put_file", side_effect=OSError("no access")):
            with self.assertRaises(OSError):
                gate.withhold_local_files([path], "27_1", "newos")
        self.assertTrue(path.exists())

    def test_missing_pdftotext_fails(self):
        with patch.object(withheld_gate.shutil, "which", return_value=None):
            with self.assertRaises(RegistryError):
                self.gate().withhold_local_files([self.local(NAME)], "27_1", "newos")

    def test_upload_without_a_register_fails(self):
        with patch.object(download, "WITHHELD_GATE", None), patch.dict("os.environ", clear=False) as env:
            env.pop("WITHHELD_REGISTRY", None)
            with self.assertRaises(RegistryError):
                download._upload_court_to_s3("27~1", None)

    def test_public_list_is_empty_until_removed(self):
        reg = WithheldRegistry([record(), record(cnr=OTHER, withheld_on="2026-12-28", published_sha256=["ab"])])
        rows = pq.read_table(io.BytesIO(public_list(reg))).to_pylist()
        self.assertEqual([(r["cnr"], r["court_code"], r["pdf_sha256"]) for r in rows], [(OTHER, "27~1", ["ab"])])
        summary = public_summary(reg)
        self.assertEqual(json.loads(summary)["total"], 1)
        self.assertNotIn(OTHER.encode(), summary)
        empty = pq.read_table(io.BytesIO(public_list(WithheldRegistry())))
        self.assertEqual((empty.num_rows, "cnr" in empty.column_names), (0, True))


class FlaggedRowsTest(unittest.TestCase):
    KEY = f"metadata/parquet/{P}metadata.parquet"

    def setUp(self):
        self.s3 = VersionedS3()
        self.records = [record(withheld_on="2026-12-28", published_sha256=["ab"]),
                        record(cnr=OTHER, withheld_on="2026-12-28")]
        self.partition = [("27_1", 2024, "newos")]

    def rows(self):
        return pq.read_table(io.BytesIO(self.s3.log[self.KEY][-1][1])).to_pylist()

    def publish(self, records):
        publish_withheld(WithheldRegistry(records), self.s3, "b", self.partition)

    def test_rows_are_added_replaced_and_released(self):
        self.s3.put_object("b", self.KEY, table([{"court_code": "27~1", "cnr": "C", "title": "T", "pdf_link": "x_1.pdf"}]))
        self.publish(self.records)
        self.publish(self.records)  # repeating must not duplicate
        rows = self.rows()
        self.assertEqual([r["withheld"] for r in rows], [False, True, True])
        self.assertEqual({r["court_code"] for r in rows}, {"27~1"})
        self.assertEqual([r["cnr"] for r in rows], ["C", *(r.cnr for r in sorted(self.records, key=lambda r: r.withheld_id))])
        for r in rows[1:]:
            self.assertEqual((r["title"], r["pdf_link"]), (None, None))
        self.publish([self.records[0], self.records[1].model_copy(update={"status": "released"})])
        self.assertEqual([r["withheld"] for r in self.rows()], [False, True])

    def test_partition_without_a_file_gets_the_usual_columns(self):
        self.publish(self.records)
        self.assertEqual(len(self.rows()), 2)
        self.assertLessEqual({"title", "cnr", "decision_date", "pdf_link", "withheld"}, set(self.rows()[0]))

    def test_daily_merge_keeps_rows_and_lookup_ignores_them(self):
        import pandas as pd

        real = {"court_code": "27~1", "cnr": "C", "decision_date": pd.Timestamp("2024-01-02"), "pdf_link": "x_1.pdf"}
        self.s3.put_object("b", self.KEY, table([real]))
        self.publish(self.records)

        class NoSuchKey(Exception):
            pass

        self.s3.exceptions = type("E", (), {"NoSuchKey": NoSuchKey})

        class Processor:
            def __init__(self, _, output_path):
                self.path = output_path

            def process(self):
                pd.DataFrame([{**real, "cnr": "D", "pdf_link": "y_1.pdf"}]).to_parquet(self.path)

        with tempfile.TemporaryDirectory() as d, patch.object(s3_utils, "s3_client", self.s3), \
             patch.object(s3_utils, "MetadataProcessor", Processor):
            f = Path(d) / "y_1.json"
            f.write_text("{}")
            self.assertTrue(s3_utils.create_and_upload_parquet_files(2024, "27_1", "newos", {"metadata": [f]}))
            identities = s3_utils.get_existing_judgment_identities_from_parquet(2024, "27_1", "newos")
        rows = self.rows()
        self.assertEqual(sorted((str(r["cnr"]), r["withheld"]) for r in rows),
                         sorted([("C", False), ("D", False), (CNR, True), (OTHER, True)]))
        self.assertEqual(sorted(r["pdf_sha256"] or [] for r in rows if r["withheld"]), [[], ["ab"]])
        self.assertEqual({i[0] for i in identities}, {"C", "D"})


class RemoverTest(TempRegistry):
    def setUp(self):
        super().setUp()
        self.s3 = s3 = VersionedS3()
        put = lambda k, b: s3.put_object("b", k, b)
        mobile = "orders_2024_9_1.pdf"
        for name in (NAME, KEEP):
            put(f"data/pdf/{P}{name}.pdf", name.encode())
            put(f"metadata/json/{P}{name}.json", b"{}")
        put(f"data/pdf/{P}{NAME}.pdf", b"second version")
        put(f"data/pdf/{P}{mobile}", b"mobile copy")
        data = {"part-1.tar": [f"{NAME}.pdf", f"{KEEP}.pdf"], "part-2.tar": [mobile, "x_1.pdf"]}
        meta = {"part-1.tar.gz": [f"{NAME}.json", f"{KEEP}.json"], "part-mobile.tar": [f"{CNR}_7_2024-01-02.json", "y.json"]}
        for kind, parts in (("data", data), ("metadata", meta)):
            index = {"file_count": 4, "tar_size": 0, "tar_size_human": "", "updated_at": "", "parts": [],
                     "scraped_through_date": "2024-02-01"}
            for n, files in parts.items():
                body = make_tar(files, "w:gz" if n.endswith("gz") else "w")
                put(f"{kind}/tar/{P}{n}", body)
                put(f"{kind}/tar/{P}{n}", body)  # leaves an old version behind
                index["parts"].append({"name": n, "files": files, "file_count": 2, "size": len(body), "size_human": "", "created_at": ""})
            put(f"{kind}/tar/{P}{kind}.index.json", json.dumps(index).encode())
        put(f"data/tar/{P}orphan.tar", make_tar([f"{NAME}.pdf"]))
        rows = [{"cnr": CNR, "decision_date": "2024-01-02", "pdf_link": f"a/{NAME}.pdf"},
                {"cnr": CNR, "decision_date": "2024-03-03", "pdf_link": "other-order.pdf"},
                {"cnr": OTHER, "decision_date": "2024-01-02", "pdf_link": f"a/{KEEP}.pdf"}]
        put(f"metadata/parquet/{P}metadata.parquet", table(rows))
        put("metadata/parquet_case_details/court=27_1/bench=newos/case_details-mobile.parquet",
            table([{"cnr": CNR}, {"cnr": OTHER}]))
        self.store.save(WithheldRegistry([record(files=[f"{NAME}.pdf", mobile])]), create=True)
        self.registry = self.store.load()
        self.remover = Remover(s3, "b", self.store, log=lambda *_: None)
        self.part = partitions(self.registry)[0]

    def names(self, key):
        with tarfile.open(fileobj=io.BytesIO(self.s3.log[key][-1][1]), mode="r:*") as t:
            return t.getnames()

    def test_plan_changes_nothing(self):
        before = {k: list(v) for k, v in self.s3.log.items()}
        plan = self.remover.plan(self.part)
        self.assertEqual(self.s3.log, before)
        self.assertEqual((len(plan["loose"]), len(plan["tars"]), len(plan["tables"])), (4, 4, 2))

    def test_apply_needs_a_private_copy(self):
        before = {k: list(v) for k, v in self.s3.log.items()}
        with self.assertRaises(Exception):
            self.remover.apply(self.part)
        self.assertEqual(self.s3.log, before)

    def test_truncated_download_changes_nothing(self):
        self.remover.copy_private(self.part.records[0], self.part)
        before = {k: list(v) for k, v in self.s3.log.items()}
        get = self.s3.get_object
        short = lambda **kw: {**get(**kw), "ContentLength": 10**6}
        with patch.object(self.s3, "get_object", short), self.assertRaises(RuntimeError):
            self.remover.apply(self.part)
        self.assertEqual(self.s3.log, before)

    def test_individual_leaves_archives_for_apply(self):
        self.remover.copy_private(self.part.records[0], self.part)
        tars = {k: list(v) for k, v in self.s3.log.items() if "/tar/" in k}
        self.remover.remove_individual(self.part)
        self.assertEqual({k: v for k, v in self.s3.log.items() if "/tar/" in k}, tars)
        plan = self.remover.plan(self.part)
        self.assertEqual((plan["loose"], plan["tables"], len(plan["tars"])), ([], [], 4))
        self.assertIsNotNone(self.part.records[0].withheld_on)
        self.assertEqual(len(partitions(self.registry)), 1)  # apply still has work
        self.remover.apply(self.part)
        self.assertEqual(partitions(self.registry), [])

    def test_apply_removes_every_copy_and_version(self):
        self.remover.copy_private(self.part.records[0], self.part)
        self.remover.apply(self.part)
        log = self.s3.log
        self.assertTrue(all(len(v) == 1 for v in log.values()), "old versions remain")
        self.assertNotIn(f"data/pdf/{P}{NAME}.pdf", log)
        self.assertIn(f"data/pdf/{P}{KEEP}.pdf", log)
        self.assertEqual(self.names(f"data/tar/{P}part-1.tar"), [f"{KEEP}.pdf"])
        self.assertEqual(self.names(f"data/tar/{P}part-2.tar"), ["x_1.pdf"])
        self.assertEqual(self.names(f"data/tar/{P}orphan.tar"), [])
        self.assertEqual(self.names(f"metadata/tar/{P}part-mobile.tar"), ["y.json"])
        index = json.loads(log[f"data/tar/{P}data.index.json"][-1][1])
        self.assertEqual((index["file_count"], index["scraped_through_date"]), (2, "2024-02-01"))
        self.assertEqual(index["parts"][0]["size"], len(log[f"data/tar/{P}part-1.tar"][-1][1]))
        left = pq.read_table(io.BytesIO(log[f"metadata/parquet/{P}metadata.parquet"][-1][1])).to_pylist()
        self.assertEqual([r["pdf_link"] for r in left], ["other-order.pdf", f"a/{KEEP}.pdf"])
        self.assertIsNotNone(self.part.records[0].withheld_on)
        self.assertEqual(len(self.part.records[0].published_sha256), 2)


if __name__ == "__main__":
    unittest.main()
