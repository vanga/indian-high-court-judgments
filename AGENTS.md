# AGENTS.md

This file provides guidance to AI coding agents when working with code in this repository.

@README.md

## Commands

```bash
# Setup
python3.13 -m venv venv && source venv/bin/activate
pip install -r requirements.txt

# Download judgments for a specific court
python download.py --court_code "33~10" --start_date 2023-01-01 --end_date 2023-12-31 --max_workers 4

# Download and sync to S3
python download.py --sync-s3 --max_workers 4

# Process metadata into Parquet
python process_metadata.py

# Generate statistics
python stats.py --year 2024
```

No test framework is configured. Python 3.13 is the target runtime.

## Gotchas

### Court code formats

Two formats coexist — always use `to_s3_format()` / `from_s3_format()` from `src/utils/court_utils.py`:
- **eCourts/CLI format**: tilde separator (`27~1`)
- **S3 path format**: underscore separator (`27_1`)

Mixing these up will silently produce wrong S3 paths or fail to match eCourts API expectations.

### Data partitioning

Files are partitioned by **decision date year** (extracted from case HTML), not download date. This means a download run in 2025 may write files into `year=2018/` partitions.

### Session refresh

`ECourtSession` in `download.py` auto-refreshes every 25 downloads. If you change download logic, preserve this cadence or the eCourts server will reject requests.

### TAR archive limits

S3 tar archives split at 1 GB per part. `s3_utils.py` handles this automatically — don't create tars manually.

### Replaced tar members

`download.py --refetch-list` replaces placeholder PDFs by adding a `part-*-refetch.tar` and moving the names in `data.index.json`; the older part keeps the stale member and lists it in `superseded_files`. A name's authoritative copy is the part whose `files` lists it (without the index: last part wins). See `docs/placeholder-pdf-refetch.md`.

### Withheld judgments

Orders that forbid publication must never reach the public bucket. `--sync-s3` needs `WITHHELD_REGISTRY` (private S3 URI) and `pdftotext` on PATH, and fails without them; do not make either optional. Everything uploaded must first pass `WithheldGate.withhold_local_files`. Never print CNRs or filenames of withheld orders (CI logs are public) and never commit the register. The bucket is versioned and old versions are public, so removal means deleting by version ID: use `scripts/remove_withheld.py`. See `docs/withheld-judgments.md`.

### Individual files need signed requests

The bucket policy refuses unsigned reads of `data/pdf/*` and `metadata/json/*` (statement `DenyUnsignedReadsOfIndividualFiles`). Tars, indexes, Parquet and listing stay anonymous. Use a normal `boto3.client("s3")` for individual files, not `UNSIGNED`. `robots.txt` must keep allowing those two folders, so that search engines see the 403 and drop old results.

### Ghostscript dependency

PDF compression requires `gs` (Ghostscript) on PATH. The `--compress` flag silently skips compression if `gs` is not found.

## Architecture

The pipeline flows: **download.py** (orchestrator) → **src/captcha_solver/** (ONNX model for eCourts CAPTCHA) → **src/utils/s3_utils.py** (tar + upload) → S3 bucket `indian-high-court-judgments`.

`download.py` generates `CourtDateTask` objects (court × date chunk), runs them in parallel via `ThreadPoolExecutor`, each using `ECourtSession` for HTTP + CAPTCHA handling.

Index files (`metadata.index.json`, `data.index.json`) track tar contents and `updated_at` per bench, enabling incremental/resumable downloads.

S3 path convention: `{metadata|data}/{json|pdf|tar}/year=YYYY/court=XX_YY/bench=name/`

## CI/CD

GitHub Actions (`.github/workflows/court-data-pipeline.yml`): manual dispatch only (cron commented out), Python 3.13, AWS OIDC auth (no stored credentials).
