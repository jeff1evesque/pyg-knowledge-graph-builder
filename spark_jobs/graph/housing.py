"""
Housing market feeds: each ZIP code's figures by month or by week, read from
upstream's yearly files into the housing/ query table.

The feeds are not RDF sources. Each is a folder of one Parquet file per year,
``<folder>/YYYY.snappy.parquet``, and each row is one ZIP code's figure for one
month or one week, filed under the year of the period it is for. Upstream's
Turtle column says what the plain columns beside it say, so only the plain
columns are read, on the driver, as the company facts history is. Nothing
becomes triples, so the graph and the other tables do not change.

Which files a day reads, per feed:

- the newest file whose year is not after the day's year. A feed keeps reading
  last year's file until its first file for the new year appears, so a
  December posted in January is still read;
- the next year's file, when there is one. A forecast's rows are filed under
  the year they forecast, so the one made in October 2026 has its month-ahead
  rows in the 2026 file and its 3- and 12-month-ahead rows in the 2027 file;
- from January to March, last year's file too. Two periods on either side of
  New Year stored the same night, as when upstream catches up, would otherwise
  leave the December one in no day's table.

A ZIP code is text, with its leading zeros: ``02139``. A name upstream left
empty, as the metro of a ZIP code outside any metro, is none. A period stored
twice keeps the row stored first: upstream never replaces a stored value.

Everything is read again every day, so a day's table holds what the files held
that night, periods after the day included. A day rebuilt later reads the files
as they are then.
"""
import io
import logging
import os
import re
from typing import List, Optional, Sequence, Tuple

# The job's logger, not this module's -- see the note in graph/config.py.
logger = logging.getLogger("build_graph")

# The feeds' name in a day's sources. A day's marker lists it when the day has
# a housing/ partition (bin/publish_run.py).
FEED_NAME = "housing"

# The table's columns, in order.
COLUMNS = (
    "feed", "zip_code", "region_id", "state", "county", "city", "metro",
    "period_end", "value", "first_stored", "base_date",
)
# Upstream's columns read from each file, all text there. A file without the
# first three cannot be read; the others are none when a file lacks them, as
# base_date is outside the forecast.
REQUIRED = ("zip_code", "period_end", "value")
READ_COLUMNS = REQUIRED + (
    "region_id", "state", "county", "city", "metro", "first_stored",
    "base_date",
)
_NAMES = ("region_id", "state", "county", "city", "metro")
# A row is the same observation as another when these match.
KEY = ("feed", "zip_code", "period_end", "base_date")

# A year's file: 2026.snappy.parquet, or 2026.parquet.
_YEAR_FILE = re.compile(r"(\d{4})\.(?:[^/]+\.)?parquet")
# A number, as upstream writes one in text: 471745.0682085097, -0.1, 1.5E5.
_NUMBER = r"^[-+]?(\d+(\.\d*)?|\.\d+)([eE][-+]?\d+)?$"
# The months in which last year's file is read too: January to March.
LAST_YEAR_MONTHS = 3

_S3_SCHEMES = ("s3", "s3a", "s3n")


def feed_name(folder: str) -> str:
    """A feed's name: its folder's own name, less a leading ``feed=``."""
    name = folder.strip().rstrip("/").rsplit("/", 1)[-1]
    return name[len("feed="):] if name.startswith("feed=") else name


def years_to_read(years, day: str) -> List[int]:
    """Which of a feed's yearly files ``day`` reads, oldest first. See the
    module docstring."""
    have = set(years)
    year, month = int(day[:4]), int(day[5:7])
    chosen = set()
    up_to_now = [found for found in have if found <= year]
    if up_to_now:
        chosen.add(max(up_to_now))
    if month <= LAST_YEAR_MONTHS and year - 1 in have:
        chosen.add(year - 1)
    if year + 1 in have:
        chosen.add(year + 1)
    return sorted(chosen)


def _location(folder: str) -> Tuple[Optional[str], str]:
    """``(bucket, key prefix)`` for an s3:// or s3a:// folder, the prefix
    ending in a slash; ``(None, path)`` for a local folder."""
    scheme, sep, rest = folder.strip().partition("://")
    if sep and scheme in _S3_SCHEMES:
        bucket, _, key = rest.partition("/")
        key = key.strip("/")
        return bucket, f"{key}/" if key else ""
    if sep and scheme == "file":
        return None, rest
    return None, folder.strip()


def _year_files(client, bucket: Optional[str], where: str) -> dict:
    """Year -> the file of that year directly in the folder."""
    if bucket is None:
        names = os.listdir(where)
    else:
        names = []
        request = {"Bucket": bucket, "Prefix": where, "Delimiter": "/"}
        while True:
            page = client.list_objects_v2(**request)
            names += [item["Key"][len(where):] for item in page.get("Contents", [])]
            if not page.get("IsTruncated"):
                break
            request["ContinuationToken"] = page["NextContinuationToken"]
    found = {}
    for name in names:
        match = _YEAR_FILE.fullmatch(name)
        if match:
            found[int(match.group(1))] = name
    return found


def _read_file(client, bucket: Optional[str], where: str, name: str):
    """The columns this table reads from one yearly file."""
    import pyarrow.parquet as pq

    if bucket is None:
        source = os.path.join(where, name)
    else:
        source = io.BytesIO(
            client.get_object(Bucket=bucket, Key=where + name)["Body"].read()
        )
    parquet = pq.ParquetFile(source)
    present = parquet.schema_arrow.names
    missing = [column for column in REQUIRED if column not in present]
    if missing:
        raise ValueError(f"no {', '.join(missing)} column")
    return parquet.read(columns=[c for c in READ_COLUMNS if c in present])


def _rows(feed: str, raw):
    """One file's rows in the table's columns and types, and how many were
    dropped for having no ZIP code, no period or no number."""
    import pyarrow as pa
    import pyarrow.compute as pc

    count = raw.num_rows
    none = pa.scalar(None, pa.string())

    def text(name):
        if name not in raw.column_names:
            return pa.nulls(count, pa.string())
        trimmed = pc.utf8_trim_whitespace(raw[name].cast(pa.string()))
        return pc.if_else(pc.equal(trimmed, ""), none, trimmed)

    def day(name):
        if name not in raw.column_names:
            return pa.nulls(count, pa.date32())
        return pc.strptime(
            text(name), format="%Y-%m-%d", unit="s", error_is_null=True
        ).cast(pa.date32())

    figure = text("value")
    # A number too big for a double, such as 1e999, reads as infinity: no
    # figure either.
    number = pc.if_else(
        pc.match_substring_regex(figure, _NUMBER), figure, none
    ).cast(pa.float64())
    columns = {
        "feed": pa.array([feed] * count, pa.string()),
        "zip_code": pc.utf8_lpad(text("zip_code"), width=5, padding="0"),
        **{name: text(name) for name in _NAMES},
        "period_end": day("period_end"),
        "value": pc.if_else(
            pc.is_finite(number), number, pa.scalar(None, pa.float64())
        ),
        "first_stored": day("first_stored"),
        "base_date": day("base_date"),
    }
    table = pa.table({name: columns[name] for name in COLUMNS})
    kept = table.filter(pc.and_(
        pc.and_(pc.is_valid(table["zip_code"]), pc.is_valid(table["period_end"])),
        pc.is_valid(table["value"]),
    ))
    return kept, count - kept.num_rows


def _first_stored_only(table):
    """Each observation once, as the row stored first: sorted by KEY, then by
    when it was stored, each row whose KEY matches the row before it goes."""
    import pyarrow as pa
    import pyarrow.compute as pc

    table = table.sort_by(
        [(name, "ascending") for name in KEY + ("first_stored",)]
    )
    count = table.num_rows
    if count < 2:
        return table
    repeat = None
    for name in KEY:
        before, after = table[name].slice(0, count - 1), table[name].slice(1)
        # Two nones match: base_date is none on every row but a forecast's.
        same = pc.or_(
            pc.fill_null(pc.equal(before, after), False),
            pc.and_(pc.is_null(before), pc.is_null(after)),
        )
        repeat = same if repeat is None else pc.and_(repeat, same)
    keep = pa.chunked_array(
        [pa.array([True])] + pc.invert(repeat).chunks, pa.bool_()
    )
    return table.filter(keep)


def read_housing(
    folders: Sequence[str],
    day: str,
    s3_client=None,
):
    """The housing feeds' rows for ``day``, as a pyarrow Table in COLUMNS
    order, sorted by feed, ZIP code, period and forecast date.

    Each of ``folders`` is one feed: an ``s3://`` or ``s3a://`` folder, or a
    local one. None when no feed was read: no folders set, or none with a file
    that could be read. A feed with no file to read, or a file that cannot be
    read, is left out and logged, and the rest are kept.
    """
    # Imported here, not at the top, so bin/publish_run.py can import this
    # module on the system python with the standard library alone.
    import pyarrow as pa
    from botocore.exceptions import BotoCoreError, ClientError

    folders = [folder.strip() for folder in folders or () if folder.strip()]
    if not folders:
        logger.info("No housing feeds (--housing_prefixes), so no housing table")
        return None

    client = s3_client
    parts = []
    read_feeds: List[str] = []
    unread: List[str] = []
    dropped = 0
    for folder in folders:
        feed = feed_name(folder)
        if feed in read_feeds:
            unread.append(f"{folder}: a second folder for feed {feed}")
            continue
        bucket, where = _location(folder)
        # Everything about one feed is inside the try, so a feed upstream
        # moved or wrote in another shape costs that feed and never the run.
        # BotoCoreError as well as ClientError: a dropped connection or
        # missing credentials cost the feed too.
        try:
            if bucket is not None and client is None:
                import boto3

                client = boto3.client("s3")
            files = _year_files(client, bucket, where)
            years = years_to_read(files, day)
            if not years:
                unread.append(f"{folder}: no file for {day[:4]} or before")
                continue
            feed_parts = []
            for year in years:
                rows, lost = _rows(
                    feed, _read_file(client, bucket, where, files[year])
                )
                feed_parts.append(rows)
                dropped += lost
        except (ClientError, BotoCoreError, pa.ArrowException, ValueError,
                TypeError, KeyError, OSError) as e:
            unread.append(f"{folder}: {e}")
            continue
        parts += feed_parts
        read_feeds.append(feed)
        logger.info(
            f"  housing: {feed} reads "
            + ", ".join(files[year] for year in years)
        )

    if unread:
        logger.warning(
            f"Left {len(unread)} of the {len(folders)} housing feeds out of "
            f"the housing table for {day}. The first: {unread[0]}"
        )
    if not read_feeds:
        logger.warning(f"No housing table for {day}")
        return None

    table = pa.concat_tables(parts)
    read = table.num_rows
    table = _first_stored_only(table)
    if dropped:
        logger.warning(
            f"{dropped} housing rows had no ZIP code, no period end or no "
            f"number, and were skipped"
        )
    if read - table.num_rows:
        logger.info(
            f"{read - table.num_rows} housing rows repeated a ZIP code's "
            f"period already stored, and only the first stored was kept"
        )
    logger.info(
        f"Loaded {table.num_rows} housing rows for {day} from "
        f"{len(read_feeds)} feeds"
    )
    return table
