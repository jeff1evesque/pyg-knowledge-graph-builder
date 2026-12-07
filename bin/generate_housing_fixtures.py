#!/usr/bin/env python3
"""
Regenerate the housing fixtures under ``tests/fixtures/e2e/housing/`` from the
housing feeds in the project's S3 archive bucket.

WHY THIS EXISTS
---------------
The housing/ query table (spark_jobs/graph/housing.py) reads twelve feeds. Each
is a folder of one Parquet file per year, ``feed=<feed>/<year>.snappy.parquet``,
with one row per ZIP code and period, every column text. This takes a few real
rows from the files a run would read, so the fixtures carry upstream's columns
and spellings rather than a hand-written guess, and a change upstream is one
rerun away.

SAMPLING
--------
  1. Each feed's files are the ones a December day of ``--year`` reads: the
     newest ``YYYY`` file not after the year, and the next year's when there
     is one. The forecast has both, because a forecast is filed under the year
     it is for.

  2. Two ZIP codes, the same in every feed, so the feeds line up:
       - the lowest ZIP code that starts with a zero and that every file has,
         which shows the zero is kept;
       - the ZIP code outside any metro that the most files have, the lowest on
         a tie, which shows an empty metro.

  3. Each file keeps the newest ``--periods`` periods of each of the two (2 by
     default), passing over a row whose text the checks below would refuse. So
     a file is a handful of rows. A figure with exactly twelve digits after
     the point is refused, since the hygiene test takes twelve digits in a row
     for an account number: 2026's rent has one, so it keeps three rows.

  4. Only the columns the table reads are kept, with ``year`` and
     ``period_month`` beside them to show that other columns are passed over.
     The rest of a file is its Turtle and upstream's record of how it fetched
     the row, which is not this repository's to publish. Values stay text, as
     upstream writes them.

CHECKS
------
Every kept value is checked before anything is written, and each written file
is read back as raw bytes and checked again, since a compressed Parquet column
is where a text search over the repository never looks. Refused: an address
(``://``, ``http``, ``www.``, an e-mail address), the bucket's name, the
publisher's name (the ``source=`` folder in ``--prefix``), any name passed as
``--forbid``, the name of any column left out, and the deployment patterns
tests/test_fixture_hygiene.py refuses. A written file's footer may also name
nothing but its kept columns: upstream's files carry pandas metadata naming
every column they have, so the samples are written without it.

NETWORK BOUNDARY
----------------
S3 access is **generation-time only**. The fixtures stay committed Parquet and
the tests read local files and touch no network. Preserve that property: do
not import this module from the test suite.

USAGE
-----
    export HOUSING_FIXTURE_BUCKET=<archive-bucket>          # or pass --bucket
    export HOUSING_FIXTURE_PREFIX=<folder holding feed=*/>  # or pass --prefix
    .venv/bin/python bin/generate_housing_fixtures.py

    # the year the committed fixtures are from, which their tests
    # (tests/test_housing_fixtures.py) name
    .venv/bin/python bin/generate_housing_fixtures.py --year 2026

    # preview without writing
    .venv/bin/python bin/generate_housing_fixtures.py --dry-run

Requires credentials with read access to the archive bucket. Output is
deterministic: the same source objects produce byte-identical fixtures.
"""
from __future__ import annotations

import argparse
import datetime
import io
import os
import re
import sys
from pathlib import Path

# The twelve feeds, as the folders under the prefix name them.
FEEDS = (
    "asking_price", "asking_price_weekly", "days_to_pending", "for_sale",
    "for_sale_weekly", "home_value", "home_value_forecast", "new_listings",
    "price_cuts", "price_cuts_weekly", "rent", "sale_price",
)

# The columns kept, in upstream's order: the ones the table reads, and two it
# passes over.
KEPT_COLUMNS = (
    "zip_code", "region_id", "city", "county", "metro", "state", "base_date",
    "period_end", "value", "year", "first_stored", "period_month",
)

# Periods kept per ZIP code per file.
PERIODS = 2

# A year file's name in its feed's folder, as spark_jobs/graph/housing.py
# matches it.
YEAR_FILE = re.compile(r"(\d{4})\.(?:[^/]+\.)?parquet")

# An address. A kept value is text, where a lone @ is part of one. A written
# file is binary, where a lone @ byte is chance, so there only an address-shaped
# run counts.
IN_TEXT = re.compile(rb"://|https?|www\.|@", re.I)
IN_BYTES = re.compile(rb"://|https?:|www\.|[\w.+-]+@[\w-]+\.[a-z]{2,}", re.I)
# What a written file's footer may hold besides its columns: pyarrow's copy of
# the schema, which holds nothing else once the source's metadata is dropped.
ALLOWED_FILE_METADATA = {b"ARROW:schema"}
# tests/test_fixture_hygiene.py's FORBIDDEN_PATTERNS, which a fixture must pass.
DEPLOYMENT = {
    "an S3 URI": re.compile(rb"s3a?://", re.I),
    "an AWS access key id": re.compile(rb"AKIA[0-9A-Z]{12,}"),
    "an IAM ARN": re.compile(rb"arn:aws:"),
    "a POSIX home directory": re.compile(rb"/home/[a-z0-9_.-]+/", re.I),
    "a private IPv4 address": re.compile(
        rb"\b(?:10\.\d{1,3}|192\.168|172\.(?:1[6-9]|2\d|3[01]))\.\d{1,3}\.\d{1,3}\b"
    ),
    "an AWS account id": re.compile(rb"\b\d{12}\b"),
}

REPO_ROOT = Path(__file__).resolve().parents[1]
FIXTURE_ROOT = REPO_ROOT / "tests" / "fixtures" / "e2e" / "housing"


def _log(msg: str) -> None:
    print(msg, file=sys.stderr, flush=True)


# --------------------------------------------------------------------------- #
# reading
# --------------------------------------------------------------------------- #

def year_files(s3, bucket: str, folder: str) -> dict:
    """Year -> key, for the year files directly in ``folder``."""
    found = {}
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=folder, Delimiter="/"):
        for item in page.get("Contents", []):
            name = YEAR_FILE.fullmatch(item["Key"][len(folder):])
            if name:
                found[int(name.group(1))] = item["Key"]
    return found


def years_for(found: dict, year: int) -> list[int]:
    """The newest year not after ``year``, and the next year when there is one."""
    chosen = set()
    up_to = [found_year for found_year in found if found_year <= year]
    if up_to:
        chosen.add(max(up_to))
    if year + 1 in found:
        chosen.add(year + 1)
    return sorted(chosen)


def read_kept(body: bytes):
    """The kept columns of one file, as upstream typed them, and the names of
    the columns left out."""
    import pyarrow.parquet as pq

    present = pq.read_schema(io.BytesIO(body)).names
    for column in ("zip_code", "period_end", "value"):
        if column not in present:
            raise SystemExit(f"a file has no {column} column")
    kept = pq.read_table(
        io.BytesIO(body), columns=[c for c in KEPT_COLUMNS if c in present]
    )
    return kept, set(present) - set(KEPT_COLUMNS)


# --------------------------------------------------------------------------- #
# checking
# --------------------------------------------------------------------------- #

class Checks:
    """What no fixture may carry. ``names`` are refused anywhere, in any case.
    ``columns``, the names of the columns left out, only as whole words: one
    is as short as ``url``, which is inside a town's name or a run of base64
    by chance, and a name that came along with its column is a whole word, as
    in the pandas metadata that lists every column."""

    def __init__(self, names, columns=()):
        self.names = sorted({name.lower().encode() for name in names if name})
        self.columns = [
            re.compile(rb"(?<![a-z0-9_])" + re.escape(column.lower().encode())
                       + rb"(?![a-z0-9_])")
            for column in sorted(columns)
        ]

    def refusals(self, blob: bytes, binary: bool = False) -> list[str]:
        """What in ``blob`` a fixture must not carry. ``binary`` for a written
        file rather than a row's text."""
        found = [
            label for label, pattern in DEPLOYMENT.items() if pattern.search(blob)
        ]
        if (IN_BYTES if binary else IN_TEXT).search(blob):
            found.append("an address")
        lowered = blob.lower()
        if any(name in lowered for name in self.names):
            found.append("a forbidden name")
        if any(column.search(lowered) for column in self.columns):
            found.append("the name of a column left out")
        return found


def footer_refusals(path: Path) -> list[str]:
    """What a written file's own description says beyond its kept columns:
    upstream's files carry pandas metadata naming every column they have,
    the ones left out included."""
    import pyarrow.parquet as pq

    parquet = pq.ParquetFile(path)
    found = []
    extra = set(parquet.schema_arrow.names) - set(KEPT_COLUMNS)
    if extra:
        found.append(f"columns {sorted(extra)}")
    keys = set((parquet.metadata.metadata or {}).keys()) - ALLOWED_FILE_METADATA
    if keys:
        found.append(f"footer metadata {sorted(keys)}")
    if parquet.schema_arrow.metadata:
        found.append("schema metadata")
    if any(field.metadata for field in parquet.schema_arrow):
        found.append("column metadata")
    return found


def row_text(row: dict) -> bytes:
    """A row's values, one per line, as they would be written."""
    return "\n".join("" if value is None else str(value) for value in row.values()).encode()


# --------------------------------------------------------------------------- #
# sampling
# --------------------------------------------------------------------------- #

def _blank(value) -> bool:
    return value is None or not str(value).strip()


def pick_zips(tables: dict) -> tuple[str, str]:
    """The two ZIP codes: see SAMPLING. "Every feed" is every file, so each of
    the forecast's two files has rows of the first."""
    by_file: list = []
    no_metro: set = set()
    for table in tables.values():
        zips = table["zip_code"].to_pylist()
        by_file.append(set(zips))
        if "metro" in table.column_names:
            no_metro.update(
                zip_code for zip_code, metro in zip(zips, table["metro"].to_pylist())
                if _blank(metro)
            )
    everywhere = set.intersection(*by_file)
    leading = sorted(z for z in everywhere if z.startswith("0"))
    if not leading:
        raise SystemExit("no ZIP code with a leading zero is in every file")
    ranked = sorted(
        no_metro - {leading[0]},
        key=lambda z: (-sum(z in zips for zips in by_file), z),
    )
    if not ranked:
        raise SystemExit("no feed has a ZIP code outside a metro")
    return leading[0], ranked[0]


def sample(table, zips: tuple[str, ...], periods: int, checks: Checks):
    """The newest ``periods`` periods of each ZIP code in ``table``, passing over
    rows the checks would refuse, sorted by ZIP code, period and forecast date;
    and how many periods were passed over."""
    import pyarrow as pa

    rows = [row for row in table.to_pylist() if row["zip_code"] in zips]
    kept = []
    passed = 0
    for zip_code in zips:
        mine = [row for row in rows if row["zip_code"] == zip_code]
        ends = sorted({row["period_end"] for row in mine}, reverse=True)
        taken = 0
        for end in ends:
            batch = [row for row in mine if row["period_end"] == end]
            if any(checks.refusals(row_text(row)) for row in batch):
                passed += 1
                continue
            kept += batch
            taken += 1
            if taken == periods:
                break
    kept.sort(key=lambda row: (
        row["zip_code"], row["period_end"], row.get("base_date") or "",
    ))
    # The columns' names and types only: the source's metadata names the
    # columns left out, and would be written into the fixture's footer.
    schema = pa.schema([pa.field(field.name, field.type) for field in table.schema])
    return pa.Table.from_pylist(kept, schema=schema), passed


# --------------------------------------------------------------------------- #
# entry point
# --------------------------------------------------------------------------- #

def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bucket", default=os.environ.get("HOUSING_FIXTURE_BUCKET"),
        help="S3 archive bucket holding the feeds (env: HOUSING_FIXTURE_BUCKET)",
    )
    parser.add_argument(
        "--prefix", default=os.environ.get("HOUSING_FIXTURE_PREFIX"),
        help="the folder in the bucket that holds the feed=<feed>/ folders "
             "(env: HOUSING_FIXTURE_PREFIX)",
    )
    parser.add_argument(
        "--year", type=int, default=datetime.date.today().year,
        help="read each feed's newest year file not after this year, and the "
             "next year's (default: this year)",
    )
    parser.add_argument(
        "--periods", type=int, default=PERIODS,
        help=f"periods kept per ZIP code per file (default: {PERIODS})",
    )
    parser.add_argument(
        "--forbid", action="append", default=[],
        help="a name no fixture may carry, in any case; may be repeated",
    )
    parser.add_argument(
        "--dry-run", action="store_true",
        help="sample and check, but do not write the fixtures",
    )
    args = parser.parse_args()

    if not args.bucket:
        parser.error("--bucket is required (or set HOUSING_FIXTURE_BUCKET)")
    if not args.prefix:
        parser.error("--prefix is required (or set HOUSING_FIXTURE_PREFIX)")
    prefix = args.prefix.strip("/") + "/"

    # The publisher's name is the source= folder the feeds sit in; refusing it
    # here keeps it out of this file as well as out of the fixtures.
    publishers = re.findall(r"source=([^/]+)", prefix)
    names = [args.bucket, *publishers, *args.forbid]

    import boto3
    import pyarrow.parquet as pq

    s3 = boto3.client("s3")

    tables = {}
    left_out = set()
    for feed in FEEDS:
        folder = f"{prefix}feed={feed}/"
        found = year_files(s3, args.bucket, folder)
        years = years_for(found, args.year)
        if not years:
            raise SystemExit(f"feed {feed} has no year file for {args.year} or before")
        for year in years:
            body = s3.get_object(Bucket=args.bucket, Key=found[year])["Body"].read()
            tables[(feed, year)], dropped = read_kept(body)
            left_out |= dropped
            _log(f"  {feed}: {year}, {tables[(feed, year)].num_rows} rows")

    # A left-out column's name in a fixture is a sign its contents came too.
    checks = Checks(names, left_out)

    zips = pick_zips(tables)
    _log(f"\nZIP codes: {', '.join(zips)}")

    samples = {}
    for (feed, year), table in tables.items():
        chosen, passed = sample(table, zips, args.periods, checks)
        if chosen.num_rows == 0:
            raise SystemExit(f"{feed} {year}: neither ZIP code has a row to keep")
        for row in chosen.to_pylist():
            found = checks.refusals(row_text(row))
            if found:
                raise SystemExit(f"{feed} {year}: a kept row carries {found[0]}")
        samples[(feed, year)] = chosen
        _log(
            f"  {feed}/{year}: took {chosen.num_rows} rows"
            + (f", passing over {passed} period(s) the checks refused" if passed else "")
        )

    if args.dry_run:
        _log("\ndry run — nothing written")
        return 0

    # The year files change names when the year turns, so last run's go first.
    _log("")
    if FIXTURE_ROOT.is_dir():
        for old in sorted(FIXTURE_ROOT.glob("feed=*/*.parquet")):
            old.unlink()
        for folder in sorted(FIXTURE_ROOT.glob("feed=*")):
            if folder.is_dir() and not any(folder.iterdir()):
                folder.rmdir()
    total_bytes = 0
    for (feed, year), table in sorted(samples.items()):
        target = FIXTURE_ROOT / f"feed={feed}" / f"{year}.snappy.parquet"
        target.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(table, target, compression="snappy")
        found = checks.refusals(target.read_bytes(), binary=True)
        found += footer_refusals(target)
        if found:
            target.unlink()
            raise SystemExit(f"{target.relative_to(REPO_ROOT)} carries {found[0]}")
        size = target.stat().st_size
        total_bytes += size
        _log(f"  wrote {target.relative_to(REPO_ROOT)} "
             f"({table.num_rows} rows, {size / 1024:.1f} KiB)")

    _log(f"\ntotal fixture size: {total_bytes / 1024:.0f} KiB")
    return 0


if __name__ == "__main__":
    sys.exit(main())
