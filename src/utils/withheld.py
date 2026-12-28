"""Register of judgments withheld from the public dataset.

Some orders forbid publication ("No part of this order shall be uploaded on any
public domain or portal..."). Deleting such a file is not enough: every skip
check is by what is already in S3, so the next sync would fetch it again, and
users could not tell a withheld order from a gap in coverage.

Two views of the same fact are kept apart:

* the private register says exactly which order is withheld, why, and on whose
  decision, with the evidence. It must never reach the public bucket;
* the public row (``public_row``) gives the CNR and the reason, so that people
  who hold a copy can find and remove the order. Nothing else about the case.

withheld_gate.py applies the register in the pipeline. See
docs/withheld-judgments.md.
"""

import json
import os
import re
import uuid
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterable, List, Literal, Optional

from pydantic import BaseModel, Field, field_validator

REGISTRY_ENV = "WITHHELD_REGISTRY"

# Published with the dataset, so the wording must not hint at a specific case.
REASONS = {
    "court_restriction": "The order itself forbids publication without the court's permission.",
    "court_direction": "A separate court or registry direction requires removal.",
    "protected_identity": "The order identifies a person whose identity is protected by law.",
    "removal_request": "Withheld following a removal request that was reviewed.",
}

# proposed: found but not reviewed. confirmed: reviewed. Both are blocked, so an
# unreviewed match is never published in the meantime. released: published again.
Status = Literal["proposed", "confirmed", "released"]

_RESTRICTION_PATTERNS = [
    re.compile(
        r"no part of (?:this|the) (?:order|judge?ment)\b.{0,160}?"
        r"\b(?:upload|publish|reproduc|circulat)\w*",
        re.IGNORECASE,
    ),
    re.compile(
        r"\b(?:this|the|present) (?:order|judge?ment)\b[^.]{0,60}"
        r"\b(?:shall|should|must|may|be|is|to)\s+not\s+(?:to\s+)?be\s+(?:uploaded|published|hosted)\b",
        re.IGNORECASE,
    ),
    re.compile(r"\bprivacy warning\b", re.IGNORECASE),
]


class RegistryError(RuntimeError):
    """The register is missing, unreadable or somewhere it must not be."""


def find_restriction(text: str) -> Optional[str]:
    """Return the publication restriction found in an order's text, or None.

    None means "no known wording found", not "safe to publish": a scanned PDF
    has no text, and other courts may word the restriction differently.
    """
    flat = re.sub(r"\s+", " ", text or "")
    for pattern in _RESTRICTION_PATTERNS:
        match = pattern.search(flat)
        if match:
            return match.group(0)
    return None


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _stem(name) -> str:
    """Filename without folder, ``#`` suffix or .pdf/.json, for comparison."""
    base = str(name or "").split("#")[0].rsplit("/", 1)[-1]
    return re.sub(r"\.(pdf|json)$", "", base, flags=re.IGNORECASE)


class WithheldRecord(BaseModel):
    """One withheld order. Private: identifies the case."""

    withheld_id: str = Field(default_factory=lambda: uuid.uuid4().hex)
    court_code: str  # S3 format, e.g. 27_1
    bench: str
    year: int
    cnr: str
    decision_date: str  # YYYY-MM-DD
    files: List[str] = Field(default_factory=list)
    # "order" withholds this decision; "case" withholds every order of the CNR.
    scope: Literal["order", "case"] = "order"
    reason: str
    evidence: str = ""  # restriction wording, or a reference to the direction
    source: str = ""  # e.g. "scan-2026-12" or a ticket id; never a person's name
    status: Status = "proposed"
    # Date the order was gone from (or kept out of) the public bucket. Until it
    # is set the order is blocked but not announced as withheld.
    withheld_on: Optional[str] = None
    # Date the order was also gone from the tar archives. Rewriting those moves
    # a lot of data, so it can happen later than the individual files.
    archives_cleaned_on: Optional[str] = None
    # SHA-256 of PDFs that were public before, so that people holding a copy
    # can recognise it. The hash means nothing to anyone without the file.
    published_sha256: List[str] = Field(default_factory=list)
    reviewed_by: str = ""
    created_at: str = Field(default_factory=_now)
    updated_at: str = Field(default_factory=_now)

    @field_validator("reason")
    @classmethod
    def _known_reason(cls, value):
        if value not in REASONS:
            raise ValueError(f"unknown reason {value!r}; use one of {sorted(REASONS)}")
        return value

    @field_validator("court_code")
    @classmethod
    def _s3_court_code(cls, value):
        if not re.fullmatch(r"\d+_\d+", value):
            raise ValueError(f"court_code must be in S3 format (27_1), got {value!r}")
        return value

    @field_validator("cnr")
    @classmethod
    def _has_cnr(cls, value):
        if not value.strip():
            raise ValueError("cnr is required")
        return value.strip()

    @field_validator("decision_date")
    @classmethod
    def _iso_date(cls, value):
        datetime.strptime(value, "%Y-%m-%d")
        return value


def public_row(record: WithheldRecord) -> Dict:
    """The only form of a record that may be published.

    Built from an explicit list of fields, so a field added to WithheldRecord
    later stays private unless someone adds it here. The CNR is published so
    that holders of a copy can match it. Date, title, filename and evidence are
    not: a title can name a child or another protected person.
    """
    return {
        "withheld": True,
        "cnr": record.cnr,
        "withheld_id": record.withheld_id,
        "withheld_reason": record.reason,
        "court_code": record.court_code,
        "bench": record.bench,
        "year": record.year,
        "withheld_on": record.withheld_on,
        "pdf_sha256": sorted(record.published_sha256),
    }


class WithheldRegistry:
    def __init__(self, records: Iterable[WithheldRecord] = ()):
        self.records: List[WithheldRecord] = list(records)

    def active(self) -> List[WithheldRecord]:
        return [r for r in self.records if r.status != "released"]

    def match(self, *, cnr=None, decision_date=None, filename=None) -> Optional[WithheldRecord]:
        """Return the active record that covers this order, or None.

        Matches by filename, or by CNR + decision date. The order number is
        ignored on purpose: web and mobile name the same order differently, and
        withholding a second order of the same case and day is the safer error.
        """
        stem = _stem(filename)
        cnr = str(cnr or "").strip()
        date = str(decision_date or "")[:10]
        for record in self.active():
            if stem and stem in {_stem(f) for f in record.files}:
                return record
            if cnr and cnr == record.cnr:
                if record.scope == "case" or date == record.decision_date:
                    return record
        return None

    def add(self, record: WithheldRecord) -> WithheldRecord:
        """Add a record, merging files into an existing one for the same order.

        A merge never changes a review decision, including a release.
        """
        for existing in self.records:
            if (existing.cnr, existing.decision_date) == (record.cnr, record.decision_date):
                new = [f for f in record.files if f not in existing.files]
                if new:
                    existing.files.extend(new)
                    existing.updated_at = _now()
                return existing
        self.records.append(record)
        return record

    def set_status(self, withheld_id: str, status: Status, reviewed_by: str) -> WithheldRecord:
        if not reviewed_by.strip():
            raise ValueError("reviewed_by is required to change a status")
        for i, record in enumerate(self.records):
            if record.withheld_id == withheld_id:
                data = record.model_dump()
                data.update(status=status, reviewed_by=reviewed_by, updated_at=_now())
                self.records[i] = WithheldRecord(**data)
                return self.records[i]
        raise KeyError(withheld_id)

    def public_rows(self) -> List[Dict]:
        return [public_row(r) for r in self.announced()]

    def announced(self) -> List[WithheldRecord]:
        """Active records whose public copies are gone."""
        return [r for r in self.active() if r.withheld_on]

    def public_summary(self) -> List[Dict]:
        """Counts per court, year and reason, for STATS.md or the docs."""
        counts = Counter((r.court_code, r.year, r.reason) for r in self.announced())
        return [
            {"court_code": c, "year": y, "reason": reason, "count": n}
            for (c, y, reason), n in sorted(counts.items())
        ]

    def dumps(self) -> str:
        return json.dumps(
            {"version": 1, "records": [r.model_dump() for r in self.records]},
            indent=2,
            ensure_ascii=False,
        )

    @classmethod
    def loads(cls, text: str) -> "WithheldRegistry":
        data = json.loads(text)
        if data.get("version") != 1:
            raise RegistryError(f"unsupported register version {data.get('version')!r}")
        return cls(WithheldRecord(**r) for r in data["records"])


class RegistryStore:
    """Loads and saves the register at a local path or a private s3:// URI.

    A missing register raises instead of reading as empty: a pipeline that
    treats "could not read the blocklist" as "nothing is blocked" would publish
    exactly the orders this exists to withhold.
    """

    def __init__(self, location: Optional[str] = None, s3_client=None):
        self.location = location or os.environ.get(REGISTRY_ENV, "")
        if not self.location:
            raise RegistryError(f"set {REGISTRY_ENV} to a local path or private s3:// URI")
        self._s3 = s3_client
        self._etag = None
        self.is_s3 = self.location.startswith("s3://")
        if self.is_s3:
            self.bucket, _, self.key = self.location[5:].partition("/")
            if not self.key:
                raise RegistryError("the s3:// URI needs a key")
            if self._s3 is None:
                import boto3

                self._s3 = boto3.client("s3")

    def _require_private_bucket(self):
        try:
            config = self._s3.get_public_access_block(Bucket=self.bucket)[
                "PublicAccessBlockConfiguration"
            ]
        except Exception as e:
            raise RegistryError(f"cannot confirm that {self.bucket} is private: {e}") from e
        flags = ("BlockPublicAcls", "IgnorePublicAcls", "BlockPublicPolicy", "RestrictPublicBuckets")
        if not all(config.get(flag) for flag in flags):
            raise RegistryError(f"{self.bucket} does not block all public access")

    def load(self) -> WithheldRegistry:
        try:
            if self.is_s3:
                response = self._s3.get_object(Bucket=self.bucket, Key=self.key)
                self._etag = response["ETag"]
                text = response["Body"].read().decode("utf-8")
            else:
                text = Path(self.location).read_text(encoding="utf-8")
            return WithheldRegistry.loads(text)
        except RegistryError:
            raise
        except Exception as e:
            raise RegistryError(f"cannot read the register at {self.location}: {e}") from e

    def save(self, registry: WithheldRegistry, create: bool = False) -> None:
        """Write the register. ``create`` starts a new one and never overwrites."""
        text = registry.dumps()
        if self.is_s3:
            self._require_private_bucket()
            if not create and self._etag is None:
                raise RegistryError("load the register before saving it")
            # Refuse the write if someone else changed the register meanwhile.
            condition = {"IfNoneMatch": "*"} if create else {"IfMatch": self._etag}
            response = self._s3.put_object(
                Bucket=self.bucket,
                Key=self.key,
                Body=text.encode("utf-8"),
                ContentType="application/json",
                **condition,
            )
            self._etag = response["ETag"]
            return
        path = Path(self.location)
        if create and path.exists():
            raise RegistryError(f"{path} already exists")
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(path.name + ".tmp")
        tmp.touch(mode=0o600)
        tmp.write_text(text, encoding="utf-8")
        tmp.replace(path)

    def put_file(self, name: str, data: bytes) -> None:
        """Keep a private copy of a withheld file next to the register."""
        if self.is_s3:
            self._require_private_bucket()
            self._s3.put_object(Bucket=self.bucket, Key=name, Body=data)
            return
        path = Path(self.location).parent / "withheld-files" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)

    def get_file(self, name: str) -> bytes:
        if self.is_s3:
            return self._s3.get_object(Bucket=self.bucket, Key=name)["Body"].read()
        return (Path(self.location).parent / "withheld-files" / name).read_bytes()

    def list_files(self, prefix: str):
        """Yield (name, bytes) of private files under a prefix. S3 only."""
        for page in self._s3.get_paginator("list_objects_v2").paginate(
            Bucket=self.bucket, Prefix=prefix
        ):
            for item in page.get("Contents", []):
                yield item["Key"], self.get_file(item["Key"])
