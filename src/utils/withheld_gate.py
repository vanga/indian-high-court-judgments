"""Keeps withheld judgments out of the public bucket.

Every file the pipeline publishes passes through ``withhold_local_files`` first.
A file is withheld if the register lists it or its text contains a publication
restriction. It is then copied to private storage, recorded, removed locally and
flagged in the public metadata, so nothing later in the upload can see it.
"""

import hashlib
import io
import json
import logging
import re
import shutil
import subprocess
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Tuple

from src.utils.court_utils import from_s3_format
from src.utils.withheld import (
    REASONS,
    RegistryError,
    RegistryStore,
    WithheldRecord,
    WithheldRegistry,
    _stem,
    find_restriction,
    public_row,
)

logger = logging.getLogger(__name__)

PUBLIC_LIST_KEY = "metadata/withheld/withheld.parquet"
PUBLIC_SUMMARY_KEY = "metadata/withheld/withheld.json"
_WEB_NAME_RE = re.compile(r"^([A-Z]{4}\d{12})_[^_]+_(\d{4}-\d{2}-\d{2})$")


def today() -> str:
    return datetime.now(timezone.utc).date().isoformat()


def pdf_text(path: Path) -> str:
    """Text of a PDF, or "" when it has none (a scan) or cannot be parsed."""
    if shutil.which("pdftotext") is None:
        raise RegistryError("pdftotext (poppler) is required to check PDFs before upload")
    result = subprocess.run(
        ["pdftotext", str(path), "-"], capture_output=True, timeout=120
    )
    return result.stdout.decode("utf-8", "replace") if result.returncode == 0 else ""


def identity_from_name(name) -> Tuple[Optional[str], Optional[str]]:
    """(cnr, decision date) from a website filename, else (None, None)."""
    match = _WEB_NAME_RE.match(_stem(name))
    return (match.group(1), match.group(2)) if match else (None, None)


def private_file_key(record: WithheldRecord, filename: str) -> str:
    return f"files/{record.withheld_id}/{Path(filename).name}"


def public_list(registry: WithheldRegistry) -> bytes:
    """All withheld orders in one parquet file.

    A convenience copy, so that nobody has to scan every partition: the same
    orders are flagged rows in the metadata parquet files.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq

    schema = pa.schema(
        [
            ("cnr", pa.string()),
            ("court_code", pa.string()),
            ("year", pa.int32()),
            ("bench", pa.string()),
            ("withheld_reason", pa.string()),
            ("withheld_on", pa.string()),
            ("withheld_id", pa.string()),
            ("pdf_sha256", pa.list_(pa.string())),
        ]
    )
    rows = sorted(
        registry.public_rows(),
        key=lambda r: (r["court_code"], r["year"], r["bench"], r["withheld_id"]),
    )
    # 27~1, as in the metadata files.
    rows = [
        {**{n: r[n] for n in schema.names}, "court_code": from_s3_format(r["court_code"])}
        for r in rows
    ]
    buffer = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), buffer, compression="snappy")
    return buffer.getvalue()


def public_summary(registry: WithheldRegistry) -> bytes:
    """Totals and the meaning of each reason, without the orders themselves."""
    document = {
        "updated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "about": "Judgments deliberately left out of this dataset. See the README.",
        "list": PUBLIC_LIST_KEY,
        "total": len(registry.announced()),
        "reasons": REASONS,
        "summary": registry.public_summary(),
    }
    return (json.dumps(document, indent=2) + "\n").encode("utf-8")


def flag_rows(table, records: Iterable[WithheldRecord]):
    """Return a metadata table whose withheld rows are exactly ``records``.

    ``table`` is the partition's current parquet table, or None. Existing
    withheld rows are replaced, so a released order loses its row.
    """
    import pyarrow as pa
    import pyarrow.compute as pc

    schema = pa.schema(
        [
            ("court_code", pa.large_string()),
            ("cnr", pa.large_string()),
            ("withheld", pa.bool_()),
            ("withheld_id", pa.large_string()),
            ("withheld_reason", pa.large_string()),
            ("withheld_on", pa.large_string()),
            ("pdf_sha256", pa.list_(pa.string())),
        ]
    )
    rows = []
    for record in sorted(records, key=lambda r: r.withheld_id):
        row = public_row(record)
        # The table uses 27~1; bench and year come from the partition path.
        row["court_code"] = from_s3_format(record.court_code)
        rows.append({name: row[name] for name in schema.names})
    flagged = pa.Table.from_pylist(rows, schema=schema)
    if table is None:
        # Same columns as a normal web partition, so readers can select them.
        table = pa.schema(
            [(n, pa.large_string()) for n in (
                "court_code", "title", "description", "judge", "pdf_link", "cnr",
                "date_of_registration")]
            + [("decision_date", pa.timestamp("ns"))]
            + [(n, pa.large_string()) for n in ("disposal_nature", "court", "raw_html")]
            + [("pdf_exists", pa.bool_())]
        ).empty_table()
    if "withheld" in table.column_names:
        table = table.filter(pc.invert(pc.fill_null(table.column("withheld"), False)))
        table = table.drop_columns([n for n in schema.names if n not in ("court_code", "cnr") and n in table.column_names])
    table = table.append_column("withheld", pa.array([False] * table.num_rows, pa.bool_()))
    return pa.concat_tables([table, flagged], promote_options="permissive")


def publish_withheld(
    registry: WithheldRegistry, s3_client, bucket: str, partitions: Iterable[tuple]
) -> None:
    """Write the flagged rows of ``partitions`` and refresh the public list.

    ``partitions`` holds (court_code, year, bench). A read error other than
    "no such file" raises: writing after one would drop the partition's rows.
    """
    import pyarrow.parquet as pq

    for court, year, bench in sorted(set(partitions)):
        key = f"metadata/parquet/year={year}/court={court}/bench={bench}/metadata.parquet"
        condition, table = {"IfNoneMatch": "*"}, None
        if s3_client.list_objects_v2(Bucket=bucket, Prefix=key).get("KeyCount"):
            response = s3_client.get_object(Bucket=bucket, Key=key)
            condition = {"IfMatch": response["ETag"]}
            table = pq.ParquetFile(io.BytesIO(response["Body"].read())).read()
        records = [
            r for r in registry.announced()
            if (r.court_code, r.year, r.bench) == (court, year, bench)
        ]
        buffer = io.BytesIO()
        pq.write_table(flag_rows(table, records), buffer, compression="snappy")
        s3_client.put_object(
            Bucket=bucket, Key=key, Body=buffer.getvalue(),
            ContentType="application/octet-stream", **condition,
        )
    s3_client.put_object(
        Bucket=bucket, Key=PUBLIC_LIST_KEY, Body=public_list(registry),
        ContentType="application/octet-stream",
    )
    s3_client.put_object(
        Bucket=bucket, Key=PUBLIC_SUMMARY_KEY, Body=public_summary(registry),
        ContentType="application/json",
    )


class WithheldGate:
    def __init__(self, store: RegistryStore, publish=None):
        self.store = store
        self.registry = store.load()
        self._publish = publish

    @classmethod
    def from_env(cls) -> "WithheldGate":
        from src.utils import s3_utils

        return cls(
            RegistryStore(),
            publish=lambda registry, partitions: publish_withheld(
                registry, s3_utils.s3_client, s3_utils.S3_BUCKET, partitions
            ),
        )

    def _inspect(self, stem: str, paths: List[Path]):
        """Return (matching record, notice text, cnr, date) for one order."""
        pdf = next((p for p in paths if p.suffix.lower() == ".pdf"), None)
        cnr, date = identity_from_name(stem)
        if cnr is None:
            sidecar = next((p for p in paths if p.suffix.lower() == ".json"), None)
            if sidecar is not None:
                from src.utils.s3_utils import get_metadata_identity_from_file

                identity = get_metadata_identity_from_file(sidecar)
                if identity:
                    cnr, date = identity[0], identity[1]
        record = self.registry.match(cnr=cnr, decision_date=date, filename=stem)
        if record is not None or pdf is None:
            return record, None, cnr, date
        text = pdf_text(pdf)
        if not text.strip():
            logger.info("No text in %s; publication restriction not checked", pdf.name)
        return None, find_restriction(text), cnr, date

    def withhold_local_files(
        self, files: Iterable[Path], court_code: str, bench: str
    ) -> List[str]:
        """Take withheld orders out of ``files``; return their names.

        Raises if anything about a withheld file could not be completed. The
        file is only removed locally once its private copy and the register
        entry are saved, so a failed run can simply be repeated.
        """
        orders: Dict[str, List[Path]] = {}
        for path in map(Path, files):
            if path.exists():
                orders.setdefault(_stem(path.name), []).append(path)
        if not orders:
            return []

        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(lambda item: self._inspect(*item), orders.items()))

        added: List[WithheldRecord] = []
        withheld: Dict[str, WithheldRecord] = {}
        for (stem, paths), (record, notice, cnr, date) in zip(orders.items(), results):
            if record is None and notice is None:
                continue
            if record is None:
                if not cnr or not date:
                    raise RegistryError(
                        f"{stem} forbids publication but its CNR or date is unknown; "
                        "add it to the register by hand"
                    )
                released = [
                    r for r in self.registry.records
                    if r.status == "released" and (r.cnr, r.decision_date) == (cnr, date)
                ]
                if released:
                    continue  # reviewed and cleared for publication
                record = WithheldRecord(
                    court_code=court_code,
                    bench=bench,
                    year=int(date[:4]),
                    cnr=cnr,
                    decision_date=date,
                    files=[f"{stem}.pdf"],
                    reason="court_restriction",
                    evidence=notice,
                    source="pipeline",
                    withheld_on=today(),
                )
                record = self.registry.add(record)
                added.append(record)
            withheld[stem] = record

        for stem, record in withheld.items():
            for path in orders[stem]:
                self.store.put_file(private_file_key(record, path.name), path.read_bytes())
        if added:
            self._save(added)
        for stem in withheld:
            for path in orders[stem]:
                path.unlink(missing_ok=True)
        if withheld:
            # Counts only: CI logs of this repository are public.
            logger.warning(
                "Withheld %d order(s) from %s/%s (%d new)",
                len(withheld), court_code, bench, len(added),
            )
        if added and self._publish:
            self._publish(self.registry, {(r.court_code, r.year, r.bench) for r in added})
        return sorted(withheld)

    def _save(self, added: List[WithheldRecord]) -> None:
        """Save, re-applying our additions if someone edited the register."""
        for attempt in range(3):
            try:
                self.store.save(self.registry)
                return
            except Exception:
                if attempt == 2:
                    raise
                self.registry = self.store.load()
                for record in added:
                    self.registry.add(record)


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()
