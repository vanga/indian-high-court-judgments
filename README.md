# Indian High Court Judgments

[![Daily Sync](https://github.com/vanga/indian-high-court-judgments/actions/workflows/court-data-pipeline.yml/badge.svg)](https://github.com/vanga/indian-high-court-judgments/actions/workflows/court-data-pipeline.yml)

An open dataset of judgments from 25 Indian High Courts, scraped from the [eCourts judgments portal](https://judgments.ecourts.gov.in). The dataset is synced daily via GitHub Actions.

> [!IMPORTANT]
> ## Direct links to individual PDF and JSON files no longer work
>
> **Since 28 December 2026, files under `data/pdf/` and `metadata/json/` can only be read with AWS credentials.** Opening one in a browser, or with `--no-sign-request`, returns `403 Forbidden`.
>
> **Still open to everyone, with no AWS account:** the tar archives (`data/tar/`, `metadata/tar/`), their index files, and the Parquet metadata.
>
> **What to do**
> - **Bulk users:** nothing changes if you use the tar or Parquet files.
> - **Apps and websites that link to our PDFs:** those links are now broken. Host your own copy from the tar archives, and [leave out withheld judgments](#withheld-judgments).
> - **If you need single files:** use any AWS account whose user or role is allowed `s3:GetObject`, and drop `--no-sign-request`. See [Individual files](#individual-files).
>
> **Why:** these orders contain names, home addresses and other personal details, and direct links were putting them in search engine results.

- **Download the dataset**: [AWS Open Data Registry](https://registry.opendata.aws/indian-high-court-judgments/)
- **License**: [CC-BY-4.0](https://creativecommons.org/licenses/by/4.0/) — free to use, share, and adapt with attribution
- **Storage & transfer**: sponsored by AWS
- **Size**: 19.4M judgments, ~1.43 TiB of S3 tar archives across all years. See [STATS.md](STATS.md) for a breakdown by court and year.
- **Some orders are withheld**: courts have forbidden publication of certain orders, so we remove and list them. **If you have a copy of this dataset, please remove them from it too.** See [Withheld judgments](#withheld-judgments).
- **Collaborate / ask questions**: [Discord](https://discord.gg/mQhghxCRJU)

> **Please scrape responsibly.** The eCourts portal is a public service — avoid high-concurrency scraping and be considerate of the maintainers. If you just want the data, use the AWS Open Data link above instead of running the scraper.
>
> **Please prefer tar archives over individual files.** The bucket contains millions of PDFs and JSON files. Downloading each object individually is slow and creates a very large number of S3 requests. For bulk use, sync the `data/tar/`, `metadata/tar/`, or `metadata/parquet/` prefixes and re-run the same `aws s3 sync` command periodically to fetch only changed objects.

## Downloading from S3

The tar archives, index files and Parquet metadata can be read without AWS credentials by passing `--no-sign-request` to the AWS CLI. Individual PDF and JSON files [need credentials](#individual-files).

Prefer these paths:

- `data/tar/` for judgment PDFs packaged as tar archives.
- `metadata/tar/` for raw metadata JSON packaged as tar archives.
- `metadata/parquet/` for structured metadata that can be queried with Athena, DuckDB, Spark, or pandas.

Examples:

```bash
# Download all PDF tar archives for one court
aws s3 sync s3://indian-high-court-judgments/data/tar/ ./data/tar/ \
  --exclude "*" \
  --include "*/court=27_1/*" \
  --no-sign-request

# Download all structured metadata parquet files
aws s3 sync s3://indian-high-court-judgments/metadata/parquet/ ./metadata/parquet/ \
  --no-sign-request

# Refresh a local mirror later; sync only transfers new or changed objects
aws s3 sync s3://indian-high-court-judgments/data/tar/ ./data/tar/ \
  --exclude "*" \
  --include "*/court=27_1/*" \
  --no-sign-request
```

### Individual files

Files under `data/pdf/` and `metadata/json/` need a request signed with AWS credentials. Any AWS account works, as long as your user or role is allowed `s3:GetObject`:

```bash
aws s3 cp s3://indian-high-court-judgments/data/pdf/year=2024/court=27_1/bench=<bench>/<file>.pdf .
```

Avoid syncing these two folders for bulk use. The tar and parquet layouts are the intended bulk-download interfaces, and they need no account.

## Withheld judgments

This dataset does not contain every judgment on the portal **on purpose**. Some
orders forbid publication, for example adoption orders that end with: "No part
of this Order shall be uploaded on any public domain or portal without this
Court's express permission." We withhold those orders, and publish a list so
that a deliberate omission can be told apart from missing data.

**What is left out:** the PDF, its raw metadata JSON, its details in the metadata
(title, date, judge, link and so on), and the case's row in
`parquet_case_details`. Being about a minor or another sensitive subject is not
enough on its own to withhold an order.

**How to see what is withheld:** each withheld order keeps a row in the normal
`metadata/parquet/` files, in the court, year and bench it belongs to:

| Column | In a withheld row |
|---|---|
| `withheld` | `true`. It is `false` or null for every other row |
| `cnr` | The case the order belongs to |
| `withheld_reason` | Reason code, e.g. `court_restriction`: the order itself forbids publication |
| `withheld_on` | Date it was removed, or kept out |
| `withheld_id` | Random ID; quote it when asking about an entry |
| `pdf_sha256` | SHA-256 of PDFs that used to be public; empty if never published |
| `title`, `decision_date`, `pdf_link` and the rest | null |

The same orders are together in one file, `metadata/withheld/withheld.parquet`.
Totals and the meaning of each reason are in `metadata/withheld/withheld.json`.
The CNRs are there so that you can remove these orders. Please do not use them to
find or republish the orders.

```sql
-- DuckDB. union_by_name is needed: older files do not have these columns yet.
CREATE VIEW judgments AS SELECT * FROM read_parquet(
  's3://indian-high-court-judgments/metadata/parquet/year=2024/court=27_1/*/*.parquet',
  union_by_name = true, hive_partitioning = true);

-- Only judgments you can open
SELECT * FROM judgments WHERE withheld IS NOT TRUE;

-- Everything that is withheld
SELECT * FROM 's3://indian-high-court-judgments/metadata/withheld/withheld.parquet';
```

**If your code expects every row to have a `pdf_link` or `decision_date`,** add
the `withheld IS NOT TRUE` filter.

**If you keep a copy of this dataset, or publish anything built from it, please
remove these orders too:**

1. Find the cases you hold that have a withheld order:

   ```sql
   SELECT mine.* FROM my_judgments AS mine
   SEMI JOIN 's3://indian-high-court-judgments/metadata/withheld/withheld.parquet' USING (cnr);
   ```

   A case can also have orders that are not withheld. Those still have a normal
   row in `metadata/parquet/`. If you cannot tell which order is meant, remove all
   orders of that case.
2. Delete the PDF and everything derived from it: public pages, search index
   entries, embeddings and summaries. Return 404 or 410 for removed pages.
3. If you mirror the bucket, re-run your `aws s3 sync` for `data/tar/`,
   `metadata/tar/` and `metadata/parquet/`. Affected archives are rewritten under
   the same name, so the sync replaces your old copy. Then remove archives that
   are no longer in the bucket, because older daily archives were merged and
   deleted and may still contain withheld orders. `aws s3 sync --delete` does
   this, but it deletes everything in that folder that is not in the bucket, so
   use it only on a folder that holds nothing else.
4. PDFs stored without a CNR can be matched by their SHA-256 in `pdf_sha256`.
5. Repeat this whenever you refresh your copy, and replace your copy of the list
   each time: orders are added as we find them, and released ones are dropped.
   Archives are cleaned in batches, sometimes later than the individual files.

If you publish these judgments in an app, search engine or model, please also
check for this kind of notice yourself before showing an order.

**Limits:** new PDFs are checked automatically for known wording. Scanned PDFs
without text and unusual wording can be missed. Of the data published before
December 2026, only Bombay High Court adoption and guardianship cases, and cases
with "minor" in the title, have been checked so far. An order that is not on the list is not certified as safe
to republish.

**To report an order that should not be public,** contact the maintainers
privately with the court, case number and reason. Please do not open a public
issue or post it on Discord, because that would publicise the case. We cannot
remove copies held by others or on the court's own portal.

The bucket's `robots.txt` asks search engines not to crawl it, except `data/pdf/` and
`metadata/json/`. Those refuse requests without AWS credentials, and search engines
need to see that refusal to drop old results.
Maintainers: see [docs/withheld-judgments.md](docs/withheld-judgments.md).

## Court codes

Court codes use the format `STATE~COURT` (e.g. `27~1` for Bombay). The canonical list lives in [`court-codes.json`](court-codes.json); this table is a human-readable mirror.

| Code  | Court |
|-------|-------|
| 9~13  | Allahabad High Court |
| 27~1  | Bombay High Court |
| 19~16 | Calcutta High Court |
| 18~6  | Gauhati High Court |
| 36~29 | High Court for State of Telangana |
| 28~2  | High Court of Andhra Pradesh |
| 22~18 | High Court of Chhattisgarh |
| 7~26  | High Court of Delhi |
| 24~17 | High Court of Gujarat |
| 2~5   | High Court of Himachal Pradesh |
| 1~12  | High Court of Jammu and Kashmir |
| 20~7  | High Court of Jharkhand |
| 29~3  | High Court of Karnataka |
| 32~4  | High Court of Kerala |
| 23~23 | High Court of Madhya Pradesh |
| 14~25 | High Court of Manipur |
| 17~21 | High Court of Meghalaya |
| 21~11 | High Court of Orissa |
| 3~22  | High Court of Punjab and Haryana |
| 8~9   | High Court of Rajasthan |
| 11~24 | High Court of Sikkim |
| 16~20 | High Court of Tripura |
| 5~15  | High Court of Uttarakhand |
| 33~10 | Madras High Court |
| 10~8  | Patna High Court |

## Running the scraper

The scraper is intended for contributors who maintain the dataset. End users should download from the AWS Open Data Registry link above.

### Install

```bash
python3.13 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

PDF compression (optional) requires [Ghostscript](https://www.ghostscript.com/) on `PATH`; on macOS: `brew install ghostscript`.

### Usage

```bash
# Resume all courts from the last downloaded date per court
python download.py

# Specific court
python download.py --court_code "9~13"

# Specific date range across all courts
python download.py --start_date 2023-01-01 --end_date 2023-01-31

# Specific court + date range, chunked for parallelism
python download.py --court_code "9~13" --start_date 2023-01-01 --end_date 2023-12-31 --day_step 7
```

Features:
- Resumes from the last downloaded date per court when no range is given.
- Solves the eCourts arithmetic CAPTCHA automatically with an ONNX model.
- Compresses PDFs with Ghostscript (~50% average reduction) when `gs` is available.
- Parallelises across court × date chunks via a thread pool.

## Data sources: web vs mobile API

Most of the corpus is scraped from the eCourts **website** using the scraper in
this repository. A growing portion is backfilled from the eCourts **mobile API**
to fill gaps where the web portal did not publish or return all judgments. The
mobile scraper is currently maintained in the
`indian-district-court-judgments` repository while we stabilize the High Court
mobile workflow; it has not yet been ported into this repo.

Mobile-sourced rows are tagged `source = "mobile"` in the parquet (older web rows
usually have `source` null) and follow the same public partition layout
(`year=<decision_year>/court/bench`). Because the website and mobile API expose
different PDF identifiers, the same judgment/order may have different filenames
across sources. Treat `(cnr, decision_date, order_number)` as the cross-source
identity when those fields are available; use `pdf_link`/filename only as a
fallback identifier.

Two things to know about mobile-sourced data:
- **`pdf_exists` is null** for mobile rows (web rows are `true`/`false`). The mobile
  pipeline doesn't reconcile per-PDF presence at metadata-generation time, so it
  leaves the flag unknown rather than asserting it. Treat null as "unknown — check
  the data tar/index if you need certainty."
- **`metadata/parquet_case_details/court/bench/`** is a mobile-only **dimension
  table** (one row per CNR, *not* year-partitioned) carrying richer fields the
  website never exposed — acts/sections, full hearing history, linked cases,
  documents, advocates, etc. Join it to the per-order `judgments` parquet on `cnr`.
  It also includes cases with **no order/judgment** (e.g. disposed-without-an-order),
  which never appear in the per-order tables — filter its `date_of_decision` column
  for time-based queries.

The web scraper in this repository still works as before. When S3 sync is enabled,
it now checks existing parquet identities as well as index filenames so mobile
backfill rows are considered during dedupe and stats generation.

## Processing metadata

After downloading, `process_metadata.py` parses the raw HTML embedded in each JSON metadata file and writes a consolidated Parquet file (snappy-compressed):

```bash
python process_metadata.py
```

Output: `processed_metadata.parquet`, plus per-court intermediate files under `processed_data/`.

## Troubleshooting

- **CAPTCHA failures**: failed CAPTCHA images are saved to `./captcha-failures/` for debugging.
- **Session expiry**: handled automatically; the scraper refreshes its eCourts session every 25 downloads.
- **Download errors**: failed tasks are tracked and retried on subsequent runs.
- **Tiny "PDFs" that are really error pages**: older runs stored some portal error responses (HTML 404 pages, JSON errors) under the judgment's filename, and the filename-based skip checks never fetch them again. List them with `python scripts/find_placeholder_pdfs.py --verify-magic --output placeholder-pdfs.csv` and re-fetch them with `python download.py --refetch-list placeholder-pdfs.csv` (add `--sync-s3` to replace them in S3). See [docs/placeholder-pdf-refetch.md](docs/placeholder-pdf-refetch.md), including how to resolve a filename that appears in two tar parts.

## For contributors

See [AGENTS.md](AGENTS.md) for architecture, data partitioning conventions, known gotchas, and CI notes.
