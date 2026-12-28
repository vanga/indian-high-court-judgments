#!/usr/bin/env python3
"""Remove withheld judgments from the public bucket.

    python scripts/remove_withheld.py copy             # private copies + hashes
    python scripts/remove_withheld.py plan             # list what would change
    python scripts/remove_withheld.py individual --yes # loose files + metadata rows
    python scripts/remove_withheld.py apply --yes      # everything, incl. archives

``plan`` changes nothing. ``individual`` is quick and leaves the tar archives,
which still contain the orders until ``apply`` has run. ``apply`` works one court/year/bench at a time and can
be repeated after a failure:

1. check that every PDF has a verified private copy
2. rewrite the tar parts that contain withheld files, UNDER THE SAME NAME, so
   that ``aws s3 sync`` replaces the copy in existing mirrors
3. drop the names from the indexes and the rows from the parquet files
4. delete the loose PDF and JSON objects
5. permanently delete old versions of everything above. The bucket is versioned
   and old versions are public, so a normal delete would leave them readable
6. mark the orders as withheld and add their flagged rows to the metadata

Objects changed in steps 2-3 are first copied to the private bucket under
``backup/``. Do not run while the daily sync is running: both rewrite indexes.
"""

import argparse
import io
import json
import re
import sys
import tarfile
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.utils.shared_utils import format_size, utc_now_iso  # noqa: E402
from src.utils.withheld import RegistryStore, _stem  # noqa: E402
from src.utils.withheld_gate import (  # noqa: E402
    private_file_key,
    publish_withheld,
    sha256,
    today,
)

PUBLIC_BUCKET = "indian-high-court-judgments"


class _Counted:
    """Reader that counts bytes, to detect a truncated download."""

    def __init__(self, body):
        self.body, self.count, self.head = body, 0, b""

    def peek(self, n):
        self.head = self.body.read(n)
        return self.head

    def read(self, n=-1):
        head, self.head = self.head, b""
        data = head + self.body.read(n - len(head) if n >= 0 else -1)
        self.count += len(data)
        return data


class Partition:
    """Withheld records of one court/year/bench."""

    def __init__(self, key, records):
        self.court, self.year, self.bench = key
        self.records = records
        self.path = f"year={self.year}/court={self.court}/bench={self.bench}/"
        self.stems = {_stem(f) for r in records for f in r.files}
        self.orders = {(r.cnr, r.decision_date) for r in records}
        self.cnrs = {r.cnr for r in records}

    def covers(self, name) -> bool:
        """Is this file one of the withheld orders, under any known name?"""
        stem = _stem(name)
        if stem in self.stems:
            return True
        match = re.match(r"^([A-Z]{4}\d{12})_.*?(\d{4}-\d{2}-\d{2})$", stem)
        return bool(match) and (match.group(1), match.group(2)) in self.orders


def partitions(registry):
    groups = defaultdict(list)
    for r in registry.active():
        if not r.archives_cleaned_on:
            if r.scope != "order":
                raise SystemExit(f"{r.withheld_id}: scope=case removal is not supported yet")
            groups[(r.court_code, r.year, r.bench)].append(r)
    return [Partition(k, v) for k, v in sorted(groups.items())]


class Remover:
    def __init__(self, s3, bucket, store, log=print):
        self.s3, self.bucket, self.store, self.log = s3, bucket, store, log

    # -- reading ---------------------------------------------------------
    def versions(self, prefix):
        """(key, version id, is latest, size, is delete marker) under prefix."""
        out = []
        for page in self.s3.get_paginator("list_object_versions").paginate(
            Bucket=self.bucket, Prefix=prefix
        ):
            for v in page.get("Versions", []):
                out.append((v["Key"], v["VersionId"], v["IsLatest"], v["Size"], False))
            for m in page.get("DeleteMarkers", []):
                out.append((m["Key"], m["VersionId"], m["IsLatest"], 0, True))
        return out

    def loose_versions(self, part):
        from concurrent.futures import ThreadPoolExecutor

        found = {}
        prefixes = [
            f"{base}{part.path}{name}"
            for base in ("data/pdf/", "metadata/json/")
            for name in sorted(part.cnrs | part.stems)
        ]
        with ThreadPoolExecutor(16) as pool:
            for versions in pool.map(self.versions, prefixes):
                for v in versions:
                    if part.covers(v[0]):
                        found[(v[0], v[1])] = v
        return sorted(found.values())

    def shared_prefixes(self, part):
        """Archives, indexes and tables of the partition: rewritten, and all
        their old versions deleted."""
        return [
            f"data/tar/{part.path}",
            f"metadata/tar/{part.path}",
            f"metadata/parquet/{part.path}",
            f"metadata/parquet_case_details/court={part.court}/bench={part.bench}/",
        ]

    def index(self, part, kind):
        key = f"{kind}/tar/{part.path}{kind}.index.json"
        response = self.s3.get_object(Bucket=self.bucket, Key=key)
        return key, response["ETag"], json.loads(response["Body"].read())

    def _table(self, key):
        import pyarrow.parquet as pq

        body = self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()
        return pq.ParquetFile(io.BytesIO(body)).read()

    def _keep_mask(self, part, key, table):
        cnr = table.column("cnr").to_pylist()
        if "parquet_case_details" in key:
            return [c not in part.cnrs for c in cnr]
        dates = [str(d)[:10] for d in table.column("decision_date").to_pylist()]
        links = table.column("pdf_link").to_pylist()
        return [
            (c, d) not in part.orders and _stem(link) not in part.stems
            for c, d, link in zip(cnr, dates, links)
        ]

    def plan(self, part):
        shared = [v for p in self.shared_prefixes(part) for v in self.versions(p)]
        tars = []
        for kind in ("data", "metadata"):
            _, _, index = self.index(part, kind)
            for p in index["parts"]:
                n = sum(map(part.covers, [*p["files"], *p.get("superseded_files", [])]))
                if n:
                    tars.append((f"{kind}/tar/{part.path}{p['name']}", n, p["size"]))
        tables = []
        for key, _, latest, _, marker in shared:
            if latest and not marker and key.endswith(".parquet"):
                dropped = self._keep_mask(part, key, self._table(key)).count(False)
                if dropped:
                    tables.append((key, dropped))
        return {
            "orders": len(part.records),
            "loose": self.loose_versions(part),
            "tars": tars,
            "tables": tables,
            "old_versions": [v for v in shared if not v[2] or v[4]],
        }

    # -- writing ---------------------------------------------------------
    def copy_private(self, record, part):
        """Copy the record's PDFs to private storage and record their hashes."""
        for name in record.files:
            key = private_file_key(record, name)
            data = self.s3.get_object(
                Bucket=self.bucket, Key=f"data/pdf/{part.path}{name}"
            )["Body"].read()
            self.store.put_file(key, data)
            if sha256(self.store.get_file(key)) != sha256(data):
                raise RuntimeError(f"private copy of {record.withheld_id} does not match")
            if sha256(data) not in record.published_sha256:
                record.published_sha256.append(sha256(data))

    def check_private(self, part):
        for record in part.records:
            for name in record.files:
                digest = sha256(self.store.get_file(private_file_key(record, name)))
                if digest not in record.published_sha256:
                    raise RuntimeError(f"no verified private copy for {record.withheld_id}; run copy")

    def _backup(self, key):
        """Copy the current object to private storage before it is changed."""
        name = f"backup/{today()}/{key}"
        if self.store.is_s3:
            self.s3.copy({"Bucket": self.bucket, "Key": key}, self.store.bucket, name)
        else:
            body = self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()
            self.store.put_file(name, body)

    def rewrite_tar(self, part, key):
        """Drop withheld members from one tar. Returns (removed, new size).

        Streams from S3 into memory: parts are at most 1 GB and need no disk.
        """
        response = self.s3.get_object(Bucket=self.bucket, Key=key)
        source = _Counted(response["Body"])
        # part-mobile.tar is not always compressed as its name suggests.
        gz = source.peek(2) == b"\x1f\x8b"
        buffer = io.BytesIO()
        removed = kept = 0
        with tarfile.open(fileobj=source, mode="r|gz" if gz else "r|") as src, \
             tarfile.open(fileobj=buffer, mode="w:gz" if gz else "w") as dst:
            for m in src:
                if part.covers(m.name):
                    removed += 1
                    continue
                dst.addfile(m, src.extractfile(m) if m.isfile() else None)
                kept += 1
        while source.read(1 << 20):
            pass
        if source.count != response["ContentLength"]:
            raise RuntimeError(f"{key} was not read completely")
        if not removed:
            return 0, source.count
        buffer.seek(0)
        with tarfile.open(fileobj=buffer, mode="r:*") as t:
            names = t.getnames()
        if len(names) != kept or any(map(part.covers, names)):
            raise RuntimeError(f"rewritten {key} failed its check")
        size = buffer.seek(0, io.SEEK_END)
        buffer.seek(0)
        self._backup(key)
        self.s3.upload_fileobj(
            buffer, self.bucket, key,
            ExtraArgs={"ContentType": "application/x-tar.gz" if key.endswith(".gz") else "application/x-tar"},
        )
        return removed, size

    def _delete_versions(self, versions):
        items = [{"Key": v[0], "VersionId": v[1]} for v in versions]
        for i in range(0, len(items), 1000):
            result = self.s3.delete_objects(
                Bucket=self.bucket, Delete={"Objects": items[i : i + 1000], "Quiet": True}
            )
            if result.get("Errors"):
                raise RuntimeError(f"delete failed: {result['Errors'][:3]}")

    def clean_tables(self, part):
        """Drop the rows from the parquet files, and the files' old versions."""
        import pyarrow as pa
        import pyarrow.parquet as pq

        for prefix in self.shared_prefixes(part)[2:]:
            for key, _, latest, _, marker in self.versions(prefix):
                if not latest or marker or not key.endswith(".parquet"):
                    continue
                table = self._table(key)
                mask = self._keep_mask(part, key, table)
                if all(mask):
                    continue
                self._backup(key)
                buffer = io.BytesIO()
                pq.write_table(table.filter(pa.array(mask)), buffer, compression="snappy")
                self.s3.put_object(
                    Bucket=self.bucket, Key=key, Body=buffer.getvalue(),
                    ContentType="application/octet-stream",
                )
                self.log(f"  {key}: removed {mask.count(False)} row(s)")
        self._delete_old(self.shared_prefixes(part)[2:])

    def _delete_old(self, prefixes):
        self._delete_versions(
            [v for p in prefixes for v in self.versions(p) if not v[2] or v[4]]
        )

    def remove_individual(self, part):
        """Remove loose files and metadata rows; leave the tar archives."""
        self.check_private(part)
        self._delete_versions(self.loose_versions(part))
        self.clean_tables(part)
        for record in part.records:
            record.withheld_on = record.withheld_on or today()

    def apply(self, part):
        self.check_private(part)
        for kind in ("data", "metadata"):
            index_key, etag, index = self.index(part, kind)
            sizes = {}
            # Every current tar is opened, not only those the index names, so
            # orphaned parts and stale members are cleaned as well.
            for key, _, latest, _, marker in self.versions(f"{kind}/tar/{part.path}"):
                if latest and not marker and ".tar" in key:
                    removed, sizes[key.rsplit("/", 1)[-1]] = self.rewrite_tar(part, key)
                    if removed:
                        self.log(f"  {key}: removed {removed}")
            before = json.dumps(index)
            for p in index["parts"]:
                p["files"] = [f for f in p["files"] if not part.covers(f)]
                p["file_count"] = len(p["files"])
                stale = [f for f in p.get("superseded_files", []) if not part.covers(f)]
                p.pop("superseded_files", None)
                if stale:
                    p["superseded_files"] = stale
                if p["name"] in sizes and sizes[p["name"]] != p["size"]:
                    p["size"] = sizes[p["name"]]
                    p["size_human"] = format_size(p["size"])
            if json.dumps(index) != before:
                self._backup(index_key)
                index["file_count"] = sum(p["file_count"] for p in index["parts"])
                index["tar_size"] = sum(p["size"] for p in index["parts"])
                index["tar_size_human"] = format_size(index["tar_size"])
                index["updated_at"] = utc_now_iso()
                self.s3.put_object(
                    Bucket=self.bucket, Key=index_key, Body=json.dumps(index, indent=2).encode(),
                    ContentType="application/json", IfMatch=etag,
                )
        self.clean_tables(part)
        self._delete_versions(self.loose_versions(part))
        self._delete_old(self.shared_prefixes(part))
        left = self.plan(part)
        if left["loose"] or left["tars"] or left["tables"] or left["old_versions"]:
            raise RuntimeError(f"{part.path}: withheld data is still present after removal")
        for record in part.records:
            record.withheld_on = record.withheld_on or today()
            record.archives_cleaned_on = today()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=["copy", "plan", "individual", "apply"])
    parser.add_argument("--registry")
    parser.add_argument("--bucket", default=PUBLIC_BUCKET)
    parser.add_argument("--output", help="plan: also write every affected object version to this CSV")
    parser.add_argument("--yes", action="store_true", help="required by individual and apply")
    args = parser.parse_args(argv)
    if args.command in ("individual", "apply") and not args.yes:
        parser.error("this permanently deletes public objects; pass --yes")

    import boto3

    s3 = boto3.client("s3")
    store = RegistryStore(args.registry)
    registry = store.load()
    remover = Remover(s3, args.bucket, store)
    rows = []
    for part in partitions(registry):
        print(f"{part.path} {len(part.records)} order(s)")
        if args.command == "copy":
            from concurrent.futures import ThreadPoolExecutor

            with ThreadPoolExecutor(12) as pool:
                list(pool.map(lambda r: remover.copy_private(r, part), part.records))
            store.save(registry)
        elif args.command == "plan":
            plan = remover.plan(part)
            print(f"  loose object versions to delete: {len(plan['loose'])}")
            for key, n, size in plan["tars"]:
                print(f"  rewrite {key}: {n} file(s), {format_size(size)}")
            for key, n in plan["tables"]:
                print(f"  rewrite {key}: {n} row(s)")
            old = plan["old_versions"]
            print(f"  old versions to delete: {len(old)} ({format_size(sum(v[3] for v in old))})")
            rows += [("loose", *v) for v in plan["loose"]] + [("old", *v) for v in old]
            rows += [("rewrite", k, "", True, s, False) for k, _, s in plan["tars"]]
            rows += [("rewrite", k, "", True, "", False) for k, _ in plan["tables"]]
        else:
            (remover.apply if args.command == "apply" else remover.remove_individual)(part)
            store.save(registry)
            publish_withheld(registry, s3, args.bucket, [(part.court, part.year, part.bench)])
    if args.output and args.command == "plan":
        import csv

        with open(args.output, "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(["action", "key", "version_id", "is_latest", "size", "delete_marker"])
            writer.writerows(rows)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
