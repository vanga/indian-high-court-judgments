#!/usr/bin/env python3
"""Manage the private register of withheld judgments.

Works on the register only (WITHHELD_REGISTRY or --registry), except for
``publish``, which rewrites the flagged rows and the public list in the dataset.
Run it after ``inbox`` or after releasing an order.

    python scripts/withheld_registry.py init
    python scripts/withheld_registry.py import notices.csv --court 27_1 \
        --reason court_restriction --source scan-2026-12
    python scripts/withheld_registry.py check --cnr HCBM... --date 2026-01-31
    python scripts/withheld_registry.py review WITHHELD_ID --status confirmed --by INITIALS
    python scripts/withheld_registry.py export-public --output withheld.json

The import CSV needs the columns year, bench, cnr, date and file; evidence is
optional.
"""

import argparse
import csv
import json
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.utils.withheld import (  # noqa: E402
    REASONS,
    RegistryStore,
    WithheldRecord,
    WithheldRegistry,
)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--registry", help="local path or private s3:// URI")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("init")
    p = sub.add_parser("import")
    p.add_argument("csv")
    p.add_argument("--court", required=True, help="S3 format, e.g. 27_1")
    p.add_argument("--reason", required=True, choices=sorted(REASONS))
    p.add_argument("--source", required=True)
    p = sub.add_parser("check")
    p.add_argument("--cnr")
    p.add_argument("--date")
    p.add_argument("--file")
    p = sub.add_parser("review")
    p.add_argument("withheld_id")
    p.add_argument("--status", required=True, choices=["confirmed", "released"])
    p.add_argument("--by", required=True)
    sub.add_parser("summary")
    sub.add_parser("publish", help="rewrite flagged rows in the public metadata")
    sub.add_parser("inbox", help="add orders the mobile importer withheld")
    p = sub.add_parser("export-public")
    p.add_argument("--output", required=True)
    args = parser.parse_args(argv)

    store = RegistryStore(args.registry)
    if args.command == "init":
        store.save(WithheldRegistry(), create=True)
        print(f"created {store.location}")
        return 0

    registry = store.load()
    if args.command == "import":
        before = len(registry.records)
        with open(args.csv, newline="", encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
        for row in rows:
            registry.add(
                WithheldRecord(
                    court_code=args.court,
                    bench=row["bench"],
                    year=row["year"],
                    cnr=row["cnr"],
                    decision_date=row["date"][:10],
                    files=[row["file"]],
                    reason=args.reason,
                    evidence=row.get("evidence") or "",
                    source=args.source,
                )
            )
        store.save(registry)
        print(f"{len(rows)} files read, {len(registry.records) - before} orders added")
    elif args.command == "check":
        record = registry.match(cnr=args.cnr, decision_date=args.date, filename=args.file)
        print(f"withheld: {record.withheld_id} ({record.reason}, {record.status})" if record else "not withheld")
    elif args.command == "review":
        record = registry.set_status(args.withheld_id, args.status, args.by)
        store.save(registry)
        print(f"{record.withheld_id}: {record.status}")
    elif args.command == "inbox":
        before = len(registry.records)
        for name, data in store.list_files("inbox/"):
            if name.endswith("/record.json"):
                registry.add(WithheldRecord(**json.loads(data)))
        store.save(registry)
        print(f"{len(registry.records) - before} orders added")
    elif args.command == "publish":
        from src.utils import s3_utils
        from src.utils.withheld_gate import publish_withheld

        # Every order ever announced, so that released ones lose their row.
        parts = {(r.court_code, r.year, r.bench) for r in registry.records if r.withheld_on}
        publish_withheld(registry, s3_utils.s3_client, s3_utils.S3_BUCKET, parts)
        print(f"{len(registry.announced())} withheld orders published in {len(parts)} partitions")
    elif args.command == "summary":
        print("status:", dict(Counter(r.status for r in registry.records)))
        for row in registry.public_summary():
            print(f"{row['court_code']}  {row['year']}  {row['reason']}  {row['count']}")
    elif args.command == "export-public":
        payload = {"reasons": REASONS, "summary": registry.public_summary(), "withheld": registry.public_rows()}
        Path(args.output).write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
        print(f"{len(payload['withheld'])} redacted rows written to {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
