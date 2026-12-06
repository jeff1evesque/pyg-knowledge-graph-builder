#!/usr/bin/env python3
"""
Regenerate the interest-rate end-to-end fixtures under
``tests/fixtures/e2e/turtle_parquet/rates/`` from the rate feeds in the
project's S3 archive bucket.

WHY THIS EXISTS
---------------
The ``rates`` source (spark_jobs/sources/rates.py) reads seven feeds from five
publishers. Upstream writes each feed as one Parquet file per year,
``raw/source=<publisher>/feed=<feed>/<year>.snappy.parquet``, and each row's
Turtle is one observation with its period, product and the rest typed in the
same document. This takes a few whole rows from each feed's newest file, so the
fixtures carry the classes and predicates upstream emits rather than a
hand-written guess, and a vocabulary change upstream is one rerun away.

SAMPLING
--------
  1. Each feed reads the file a scheduled run would: the newest ``YYYY.*`` file
     whose year is not after ``--year`` (default: this year). That is the rule
     bin/daily_run.sh applies to PYG_YEARLY_SOURCE_PREFIXES, and it skips
     anything else under the prefix, such as a ``_last_modified.txt``.

  2. Whole rows, since one row is already a self-contained graph. Rows are
     ordered by their observations' IRIs. While a class the file types is still
     missing, the row adding the most missing classes is taken, the earliest on
     a tie; the earliest rows not yet taken then fill the feed to ``--rows``. So
     each sample types every class its file types, and its rows share a period
     or a product.

  3. Only the Turtle column is read. The file's other columns describe how
     upstream fetched and stored the row, which is not this repository's to
     publish.

  4. Each row is written again with neutral prefix labels. Upstream binds labels
     that tests/test_fixture_hygiene.py does not allow, so ``rdf``, ``rdfs`` and
     ``xsd`` keep theirs and every other namespace becomes ``ns1``, ``ns2``, ...
     in IRI order. A label is cosmetic, and the script checks that each row's
     triples come out the same.

NETWORK BOUNDARY
----------------
S3 access is **generation-time only**. The fixtures stay committed Parquet and
the e2e suite continues to read local files and touch no network. Preserve that
property: do not import this module from the test suite.

USAGE
-----
    export RATES_FIXTURE_BUCKET=<archive-bucket>    # or pass --bucket
    .venv/bin/python bin/generate_rates_e2e_fixtures.py

    # preview without writing
    .venv/bin/python bin/generate_rates_e2e_fixtures.py --dry-run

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
from dataclasses import dataclass
from pathlib import Path

RAW_PREFIX = "raw/"

# (publisher, feed). A feed lives under raw/source=<publisher>/feed=<feed>/ and
# its fixture is <publisher>_<feed>_sample.parquet.
FEEDS = (
    ("fed", "prime_rate"),
    ("fed", "consumer_credit_terms"),
    ("fdic", "national_rates"),
    ("fhfa", "nmdb_rate"),
    ("cfpb", "apor_fixed"),
    ("cfpb", "apor_adjustable"),
    ("ncua", "rates"),
)

# Rows per feed, as many as the other fixtures hold. A row is about 1 KB of
# Turtle, so a feed's fixture is a few KB.
ROWS_PER_FEED = 3

# Column names a file may spell its Turtle in. Kept identical to
# TURTLE_COLUMN_CANDIDATES in spark_jobs/graph/loading.py: the sample must come
# from the column the pipeline reads.
TURTLE_COLUMN_CANDIDATES = ("triples", "rdf_turtle")

# A year file's name under its feed's prefix, as bin/daily_run.sh matches it.
YEAR_FILE = re.compile(r"(\d{4})\.[^/]+")

# The prefix labels a row keeps. Every other namespace is written as ns1, ns2, ...
KEPT_LABELS = {
    "rdf": "http://www.w3.org/1999/02/22-rdf-syntax-ns#",
    "rdfs": "http://www.w3.org/2000/01/rdf-schema#",
    "xsd": "http://www.w3.org/2001/XMLSchema#",
}

# The labels a written row may declare, all of them in
# tests/test_fixture_hygiene.py's ALLOWED_PREFIX_LABELS.
NEUTRAL_LABEL = re.compile(r"rdf|rdfs|xsd|ns[1-9]")
PREFIX_DECLARATION = re.compile(r"@prefix\s+([^\s:]*):")

REPO_ROOT = Path(__file__).resolve().parents[1]
FIXTURE_ROOT = REPO_ROOT / "tests" / "fixtures" / "e2e" / "turtle_parquet" / "rates"


def _log(msg: str) -> None:
    print(msg, file=sys.stderr, flush=True)


def _local(term) -> str:
    return str(term).rsplit("/", 1)[-1].rsplit("#", 1)[-1]


@dataclass(frozen=True)
class Row:
    turtle: str
    triples: frozenset
    classes: frozenset
    key: tuple


# --------------------------------------------------------------------------- #
# reading
# --------------------------------------------------------------------------- #

def newest_year_file(s3, bucket: str, prefix: str, year: int) -> str | None:
    """The newest YYYY.* key directly under ``prefix`` whose year is at most
    ``year``, or None."""
    found = {}
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for item in page.get("Contents", []):
            name = YEAR_FILE.fullmatch(item["Key"][len(prefix):])
            if name and int(name.group(1)) <= year:
                found[int(name.group(1))] = item["Key"]
    return found[max(found)] if found else None


def read_turtle(body: bytes) -> list[str]:
    """Each row's Turtle. No other column is read."""
    import pyarrow.parquet as pq

    names = pq.read_schema(io.BytesIO(body)).names
    column = next((c for c in TURTLE_COLUMN_CANDIDATES if c in names), None)
    if column is None:
        raise SystemExit(
            f"no Turtle column ({' / '.join(TURTLE_COLUMN_CANDIDATES)}) in the file"
        )
    table = pq.read_table(io.BytesIO(body), columns=[column])
    return [doc for doc in table.column(column).to_pylist() if doc]


def parse(turtle: str):
    import rdflib

    graph = rdflib.Graph(bind_namespaces="none")
    graph.parse(data=turtle, format="turtle")
    return graph


# --------------------------------------------------------------------------- #
# sampling
# --------------------------------------------------------------------------- #

def to_row(turtle: str) -> Row:
    """A row with its classes and its place in the order.

    The order is by the row's observations: the subjects nothing else in the
    row points at, where the period, product and the rest are pointed at. The
    Turtle itself breaks a tie.
    """
    import rdflib

    graph = parse(turtle)
    pointed_at = set(graph.objects())
    observations = sorted(
        str(subj) for subj in set(graph.subjects()) if subj not in pointed_at
    )
    return Row(
        turtle=turtle,
        triples=frozenset(graph),
        classes=frozenset(graph.objects(None, rdflib.RDF.type)),
        key=(tuple(observations), turtle),
    )


def select_rows(rows: list[Row], count: int) -> list[Row]:
    """Rows that type every class the file types, then the earliest others,
    ``count`` in all. Class coverage comes first, even past ``count``."""
    ordered = sorted(rows, key=lambda row: row.key)
    wanted = frozenset().union(*(row.classes for row in ordered))

    chosen: list[Row] = []
    covered: set = set()
    while covered != wanted:
        # max() keeps the first of equals, so a tie goes to the earliest row.
        best = max(ordered, key=lambda row: len(row.classes - covered))
        chosen.append(best)
        covered |= best.classes

    taken = {row.triples for row in chosen}
    for row in ordered:
        if len(chosen) >= count:
            break
        if row.triples not in taken:
            chosen.append(row)
            taken.add(row.triples)
    return sorted(chosen, key=lambda row: row.key)


# --------------------------------------------------------------------------- #
# writing
# --------------------------------------------------------------------------- #

def neutral_turtle(turtle: str) -> str:
    """The row written again with neutral prefix labels.

    rdf, rdfs and xsd keep theirs, and every other namespace the row declares
    becomes ns1, ns2, ... in IRI order, so a row is always written the same way.
    """
    import rdflib

    graph = parse(turtle)
    out = rdflib.Graph(bind_namespaces="none")
    for label, uri in KEPT_LABELS.items():
        out.bind(label, uri)
    declared = sorted({str(uri) for _label, uri in graph.namespaces()})
    others = [uri for uri in declared if uri not in KEPT_LABELS.values()]
    for number, uri in enumerate(others, 1):
        out.bind(f"ns{number}", uri)
    for triple in graph:
        out.add(triple)
    return out.serialize(format="turtle")


def check(upstream: str, written: str) -> None:
    """Fail unless a written row holds upstream's triples under neutral labels."""
    from rdflib.compare import isomorphic

    if not isomorphic(parse(upstream), parse(written)):
        raise SystemExit("a row's triples changed when it was written again")
    labels = set(PREFIX_DECLARATION.findall(written))
    loud = sorted(label for label in labels if not NEUTRAL_LABEL.fullmatch(label))
    if loud:
        raise SystemExit(f"a row was written with prefix labels {loud}")


def sample_feed(body: bytes, count: int) -> tuple[list[str], int, frozenset]:
    """The feed's fixture rows, how many rows its file holds, and the classes
    the file types."""
    rows = [to_row(doc) for doc in read_turtle(body)]
    if not rows:
        raise SystemExit("the file holds no Turtle")
    chosen = select_rows(rows, count)
    wanted = frozenset().union(*(row.classes for row in rows))
    kept = frozenset().union(*(row.classes for row in chosen))
    if kept != wanted:
        raise SystemExit(f"the sample misses {sorted(map(_local, wanted - kept))}")

    docs = []
    for row in chosen:
        doc = neutral_turtle(row.turtle)
        check(row.turtle, doc)
        docs.append(doc)
    return docs, len(rows), wanted


# --------------------------------------------------------------------------- #
# entry point
# --------------------------------------------------------------------------- #

def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bucket",
        default=os.environ.get("RATES_FIXTURE_BUCKET"),
        help="S3 archive bucket holding raw/source=<publisher>/ "
             "(env: RATES_FIXTURE_BUCKET)",
    )
    parser.add_argument(
        "--year", type=int, default=datetime.date.today().year,
        help="read each feed's newest year file not after this year "
             "(default: this year)",
    )
    parser.add_argument("--rows", type=int, default=ROWS_PER_FEED)
    parser.add_argument(
        "--dry-run", action="store_true",
        help="sample and check, but do not write the fixtures",
    )
    args = parser.parse_args()

    if not args.bucket:
        parser.error("--bucket is required (or set RATES_FIXTURE_BUCKET)")

    import boto3
    import pandas as pd
    import rdflib

    # Keep each literal as upstream spelled it, so the check above compares
    # spellings. The pipeline hashes the spelling, and rdflib would otherwise
    # respell some, such as an integer written 01.
    rdflib.NORMALIZE_LITERALS = False

    s3 = boto3.client("s3")

    samples = {}
    for publisher, feed in FEEDS:
        prefix = f"{RAW_PREFIX}source={publisher}/feed={feed}/"
        key = newest_year_file(s3, args.bucket, prefix, args.year)
        if key is None:
            raise SystemExit(f"{prefix} has no YYYY file for {args.year} or before")
        body = s3.get_object(Bucket=args.bucket, Key=key)["Body"].read()
        docs, total, classes = sample_feed(body, args.rows)
        samples[(publisher, feed)] = docs
        _log(f"  {publisher}/{feed}: {key[len(prefix):]}, {total} rows, "
             f"types {', '.join(sorted(map(_local, classes)))}")
        _log(f"    took {len(docs)} rows, "
             f"{sum(len(parse(doc)) for doc in docs)} triples")

    if args.dry_run:
        _log("\ndry run — nothing written")
        return 0

    _log("")
    FIXTURE_ROOT.mkdir(parents=True, exist_ok=True)
    total_bytes = 0
    for (publisher, feed), docs in samples.items():
        target = FIXTURE_ROOT / f"{publisher}_{feed}_sample.parquet"
        pd.DataFrame({"triples": docs}).to_parquet(
            target, index=False, compression="snappy"
        )
        size = target.stat().st_size
        total_bytes += size
        _log(f"  wrote {target.relative_to(REPO_ROOT)} "
             f"({len(docs)} rows, {size / 1024:.0f} KiB)")

    _log(f"\ntotal fixture size: {total_bytes / 1024:.0f} KiB")
    return 0


if __name__ == "__main__":
    sys.exit(main())
