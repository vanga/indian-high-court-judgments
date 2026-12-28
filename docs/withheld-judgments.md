# Withheld judgments

Some orders forbid publication, for example: "No part of this Order shall be
uploaded on any public domain or portal without this Court's express
permission." These are withheld from the dataset. This page describes how that
is recorded.

`README.md` has the version for dataset users; this page is for maintainers.

## Two records, kept apart

| | Private register | Public row |
|---|---|---|
| Where | `WITHHELD_REGISTRY`: a private S3 bucket (or a local path for testing) | flagged rows in the dataset's `metadata.parquet`, repeated in `metadata/withheld/withheld.parquet` |
| Identifies the case | yes: CNR, date, filenames, evidence | by CNR only |
| Contents | reason, evidence, source, status, reviewer | `withheld`, `cnr`, `withheld_id`, `withheld_reason`, court, bench, year, `withheld_on`, `pdf_sha256` |

The public row tells users that an order is missing on purpose, and why. It gives
the CNR so that people who hold a copy can find and remove the order: a list they
cannot match does not get orders removed. The date, title and filename stay out;
a title can name a child or another protected person. Publishing a CNR cannot be
undone, because the bucket is copied by others. `withheld_id` is random; it lets a
maintainer find the private record when someone asks about a row. `pdf_sha256`
matches PDFs that are stored without a CNR.

`metadata/withheld/withheld.json` has only totals and the meaning of each reason.

An order is announced only once `withheld_on` is set, that is, after its public
copies are gone. Announcing earlier would point at files that can still be
downloaded.

Never commit the register or put it in a public bucket. An S3 save is refused
unless the bucket blocks all public access.

## Reasons

| Code | Meaning |
|---|---|
| `court_restriction` | The order itself forbids publication |
| `court_direction` | A separate court or registry direction requires removal |
| `protected_identity` | The order identifies a person whose identity is protected by law |
| `removal_request` | A removal request was reviewed and accepted |

## Rules

- `proposed` (found, not reviewed) and `confirmed` are both blocked. `released`
  is published again.
- An order matches by filename, or by CNR and decision date, because the web and
  mobile sources use different filenames.
- `scope: case` withholds every order of a CNR. Use it when other orders or
  titles of the same case reveal what the restricted order protects.
- If the register cannot be read, loading fails. A pipeline must stop then, not
  carry on as if nothing were blocked.
- The detector finding nothing does not prove an order is safe: scanned PDFs
  have no text, and courts may use other wording.

## In the pipeline

`download.py --sync-s3` loads the register before scraping. A listed filename is
not fetched. Before each upload, `WithheldGate` checks every local file against
the register and searches the text of new PDFs for a restriction. A match is
copied to `files/<withheld_id>/` in the private bucket, added as `proposed`,
deleted locally and announced. Any failure stops that court's upload.

The mobile importer (`mobile/hc_ingest.py` in the district-court repository)
applies the same register. It leaves new finds in `inbox/` in the private
bucket; run `scripts/withheld_registry.py inbox`, then `publish`, to add them.

## Removing published orders

```bash
export WITHHELD_REGISTRY=s3://indian-court-judgments-withheld/registry/withheld-registry.json
python scripts/remove_withheld.py copy                     # private copies and hashes
python scripts/remove_withheld.py plan --output plan.csv   # review this first
python scripts/remove_withheld.py individual --yes         # loose files and metadata rows
python scripts/remove_withheld.py apply --yes              # the rest: tar archives
```

`individual` and `apply` delete permanently. `individual` takes minutes. `apply`
downloads and re-uploads every affected archive, so run it from a machine with a
fast connection. Until it has run, the orders are still inside the archives.

Make sure the daily sync is not running and that the pipeline block is live
first. `apply` rewrites archives under the same name so that `aws s3 sync`
replaces them in mirrors, then deletes old versions by version ID. Objects it
rewrites are backed up under `backup/` in the private bucket.

Afterwards, ask Google to drop the URLs with its outdated-content tool, and tell
known mirrors to refresh.

## Reviewing

```bash
python scripts/withheld_registry.py summary
python scripts/withheld_registry.py review WITHHELD_ID --status confirmed --by INITIALS
```

`released` lets a later run publish the order again. Run `publish` afterwards so
that its flagged row is removed.

Flagged rows are always rebuilt from the register: never edit them by hand.

## To do: scan all courts and years

The December 2026 scan covered 23,448 Bombay High Court orders: case types GP,
IAP, FAP, JO and IGP, and titles containing "minor". It found 347 orders, all in
one bench. Everything else published before the pipeline check went live is
unchecked.

- [ ] Finish the tar archives of the orders found so far (`apply`)
- [ ] Scan every PDF of all 25 courts and all years, not only likely case types.
      Read the tar archives rather than millions of single objects, and run it on
      a machine in `ap-south-1`
- [ ] Include the 464 Bombay orders whose PDF was not at the expected path
- [ ] OCR or list for review the PDFs that have no text
- [ ] Look for other wording, including Hindi and regional languages, and review
      a sample from each court before trusting a count of zero
- [ ] Import matches as `proposed`, review them, then `copy`, `plan`, `individual`
      and `apply`
- [ ] Do the same for the Supreme Court and district court datasets
- [ ] Update the "Limits" paragraph in the README as courts are completed
