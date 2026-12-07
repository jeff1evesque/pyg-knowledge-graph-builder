"""A stub S3 client serving the housing feeds, and their yearly files.

Shared by tests/test_housing.py and tests/test_query_tables.py. Each feed is a
folder of one Parquet file per year, ``<folder>/YYYY.snappy.parquet``, every
column of it text, as upstream writes it. The reader lists a feed's folder,
then reads the files it picks, so the stub serves both, two keys a page so a
listing takes more than one.
"""
import io
import os

import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import ClientError

# A feed's yearly file as upstream writes it, in upstream's order: the plain
# columns, the period's year and month again, a Turtle column saying what the
# plain columns say, and a note of when the row was fetched. The table keeps
# none of the last four. Written out rather than built from the reader's column
# list, so a wrong name there fails the tests.
FEED_COLUMNS = (
    "zip_code", "region_id", "city", "county", "metro", "state", "period_end",
    "value", "year", "first_stored", "period_month", "rdf_turtle", "fetched_at",
)
# The forecast's file adds the day the forecast was made, and its month.
FORECAST_COLUMNS = (
    "zip_code", "region_id", "city", "county", "metro", "state", "base_date",
    "period_end", "value", "year", "first_stored", "period_month", "base_month",
    "rdf_turtle", "fetched_at",
)


def observation(zip_code="02139", period_end="2026-10-31", value="512345.5",
                **overrides):
    """One ZIP code's figure for one period, a row of a feed's yearly file,
    every value text, unless overridden."""
    row = {
        "zip_code": zip_code,
        "region_id": "61000",
        "city": "Cambridge",
        "county": "Middlesex County",
        "metro": "Boston-Cambridge-Newton, MA-NH",
        "state": "MA",
        "period_end": period_end,
        "value": value,
        "year": (period_end or "")[:4],
        "first_stored": "2026-12-03",
        "period_month": (period_end or "")[:7],
        "rdf_turtle": (
            f"<http://example.org/housing/{zip_code}/{period_end}> "
            f"<http://example.org/housing/value> \"{value}\" ."
        ),
        "fetched_at": "2026-12-03T18:15:00Z",
    }
    row.update(overrides)
    return row


def forecast(zip_code="02139", period_end="2027-01-31", value="-0.1",
             base_date="2026-10-31", **overrides):
    """One ZIP code's forecast change for one period, made on ``base_date``."""
    row = observation(zip_code, period_end, value, **overrides)
    row.setdefault("base_date", base_date)
    row.setdefault("base_month", (base_date or "")[:7])
    return row


def year_file(rows, columns=FEED_COLUMNS):
    """Parquet bytes for these rows, as upstream writes a feed's year: every
    column a large string."""
    schema = pa.schema([(name, pa.large_string()) for name in columns])
    table = pa.Table.from_pylist(
        [{name: row.get(name) for name in columns} for row in rows],
        schema=schema,
    )
    sink = io.BytesIO()
    pq.write_table(table, sink, compression="snappy")
    return sink.getvalue()


def feed_objects(prefix, files):
    """{key: body} for one feed's folder at ``prefix``, from {file name: body}."""
    prefix = prefix.strip("/")
    return {f"{prefix}/{name}": body for name, body in files.items()}


def write_feed(root, feed, files):
    """One feed's folder under ``root``, ``feed=<feed>``, holding ``files``,
    {file name: body}. Returns the folder's path."""
    folder = os.path.join(str(root), f"feed={feed}")
    os.makedirs(folder, exist_ok=True)
    for name, body in files.items():
        with open(os.path.join(folder, name), "wb") as handle:
            handle.write(body)
    return folder


def folder_client(objects, page_size=2):
    """A stub client serving ``objects``, {key: body}, from any bucket.

    Lists like S3 with a delimiter: the keys directly under the prefix, in key
    order, and none below a further slash. Records each (bucket, prefix) listed
    and each (bucket, key) fetched, in order.
    """
    class _Client:
        listed = []
        requested = []

        @classmethod
        def list_objects_v2(cls, Bucket, Prefix, Delimiter=None,
                            ContinuationToken=None):
            cls.listed.append((Bucket, Prefix))
            keys = sorted(
                key for key in objects
                if key.startswith(Prefix)
                and not (Delimiter and Delimiter in key[len(Prefix):])
            )
            start = int(ContinuationToken or 0)
            page = {"Contents": [{"Key": key} for key in keys[start:start + page_size]]}
            if start + page_size < len(keys):
                page["IsTruncated"] = True
                page["NextContinuationToken"] = str(start + page_size)
            return page

        @classmethod
        def get_object(cls, Bucket, Key):
            cls.requested.append((Bucket, Key))
            if Key not in objects:
                raise ClientError(
                    {"Error": {"Code": "NoSuchKey", "Message": "missing"}},
                    "GetObject",
                )
            body = objects[Key]

            class _Body:
                @staticmethod
                def read():
                    return body

            return {"Body": _Body}

    return _Client
