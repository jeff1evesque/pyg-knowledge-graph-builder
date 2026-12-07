"""The housing reader over real rows from upstream's yearly files.

tests/fixtures/e2e/housing/ holds a few rows of each of the twelve housing
feeds, taken from their real files by bin/generate_housing_fixtures.py with
``--year 2026``. Two ZIP codes, the same in every feed: 01020, which starts
with a zero, and 28734, which is in no metro. The forecast has a 2026 file and
a 2027 file, because upstream files each forecast under the year it is for.

tests/test_housing.py pins the reader's rules on rows written for the purpose.
These run the same reader over what upstream really writes: its columns, its
dates and figures as text, a missing metro as an empty string, its file names.
The last test takes the rows into Spark. The reader's table comes in pieces,
and that is the shape that once turned the missing metros into the text "NaN"
on the way.
"""
import logging
import re
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spark_jobs.graph import housing

FIXTURES = Path(__file__).resolve().parent / "fixtures" / "e2e" / "housing"

FEEDS = (
    "asking_price", "asking_price_weekly", "days_to_pending", "for_sale",
    "for_sale_weekly", "home_value", "home_value_forecast", "new_listings",
    "price_cuts", "price_cuts_weekly", "rent", "sale_price",
)
FORECAST = "home_value_forecast"

# A day the fixtures were taken for, which reads every file.
DAY = "2026-12-04"
# The ZIP codes the generator chose.
LEADING_ZERO = "01020"
NO_METRO = "28734"

_YEAR = re.compile(r"(\d{4})\.snappy\.parquet")


def _folders():
    return [str(FIXTURES / f"feed={feed}") for feed in FEEDS]


def _files():
    """(feed, year) for every fixture file."""
    return [
        (feed, int(_YEAR.fullmatch(path.name).group(1)))
        for feed in FEEDS
        for path in sorted((FIXTURES / f"feed={feed}").glob("*.parquet"))
    ]


def _raw(feed, year):
    """One file's rows as upstream wrote them, every value text.

    ParquetFile, not pq.read_table: given a path under feed=..., read_table
    adds the folder's name as a column of its own.
    """
    return pq.ParquetFile(
        FIXTURES / f"feed={feed}" / f"{year}.snappy.parquet"
    ).read().to_pylist()


def _day_or_none(text):
    return date.fromisoformat(text) if text else None


@pytest.fixture(scope="module")
def table():
    return housing.read_housing(_folders(), DAY)


def test_each_feed_is_a_folder_of_year_files():
    assert sorted(path.name for path in FIXTURES.iterdir()) == [
        f"feed={feed}" for feed in FEEDS
    ]
    for feed in FEEDS:
        assert sorted(
            path.name for path in (FIXTURES / f"feed={feed}").iterdir()
        ) == (
            ["2026.snappy.parquet", "2027.snappy.parquet"]
            if feed == FORECAST else ["2026.snappy.parquet"]
        ), feed


def test_the_files_hold_upstreams_text_and_nothing_else():
    """The table's columns as upstream writes them, and two the reader passes
    over. Every other column of upstream's files is left out of the fixtures."""
    for feed, year in _files():
        schema = pq.ParquetFile(
            FIXTURES / f"feed={feed}" / f"{year}.snappy.parquet"
        ).schema_arrow
        expected = {
            "zip_code", "region_id", "city", "county", "metro", "state",
            "period_end", "value", "first_stored", "year", "period_month",
        } | ({"base_date"} if feed == FORECAST else set())
        assert set(schema.names) == expected, (feed, year)
        # Upstream's files say large_string; either is text.
        assert all(
            pa.types.is_string(kind) or pa.types.is_large_string(kind)
            for kind in schema.types
        ), (feed, year)


def test_a_december_day_reads_every_row_of_every_feed(table):
    """None dropped as unreadable, none taken for a repeat."""
    assert table.num_rows == sum(len(_raw(feed, year)) for feed, year in _files())
    assert set(table["feed"].to_pylist()) == set(FEEDS)


def test_each_row_says_what_upstream_wrote(table):
    """Each figure and date as upstream wrote it in text, in the table's
    types, and each name trimmed, an empty one none."""
    read = {
        (row["feed"], row["zip_code"], row["period_end"], row["base_date"]): row
        for row in table.to_pylist()
    }
    for feed, year in _files():
        for raw in _raw(feed, year):
            row = read[(
                feed, raw["zip_code"], date.fromisoformat(raw["period_end"]),
                _day_or_none(raw.get("base_date")),
            )]
            assert row["value"] == float(raw["value"])
            assert row["first_stored"] == date.fromisoformat(raw["first_stored"])
            for name in ("region_id", "state", "county", "city", "metro"):
                assert row[name] == (raw[name].strip() or None), (feed, name)


def test_a_zip_code_keeps_its_leading_zero(table):
    zip_codes = set(table["zip_code"].to_pylist())
    assert zip_codes == {LEADING_ZERO, NO_METRO}
    assert all(len(code) == 5 and code.isdigit() for code in zip_codes)


def test_a_zip_code_in_no_metro_has_none_for_its_metro(table):
    """Upstream writes an empty string. The table says none."""
    written = {
        raw["metro"]
        for feed, year in _files()
        for raw in _raw(feed, year)
        if raw["zip_code"] == NO_METRO
    }
    assert written == {""}

    metros = {
        row["metro"] for row in table.to_pylist() if row["zip_code"] == NO_METRO
    }
    assert metros == {None}
    assert "" not in table["metro"].to_pylist()


def test_only_the_forecast_has_the_day_it_was_made(table):
    for row in table.to_pylist():
        if row["feed"] == FORECAST:
            assert row["base_date"] == date(2026, 10, 31), row
        else:
            assert row["base_date"] is None, row


@pytest.mark.parametrize("day, years", [
    # Its own year's file and the next year's.
    ("2026-12-04", {2026, 2027}),
    # From January to March, last year's file as well.
    ("2027-02-01", {2026, 2027}),
    # After March, its own year's file alone.
    ("2027-06-01", {2027}),
])
def test_which_of_the_forecasts_files_a_day_reads(day, years):
    """The forecast's two files, picked by name from a local folder. The other
    feeds read their 2026 file every time, the newest not after the day."""
    rows = housing.read_housing(_folders(), day).to_pylist()

    assert {
        row["period_end"].year for row in rows if row["feed"] == FORECAST
    } == years
    assert {
        row["period_end"].year for row in rows if row["feed"] != FORECAST
    } == {2026}
    assert {row["feed"] for row in rows} == set(FEEDS)


def test_the_rows_reach_spark_as_they_were_read(spark, tmp_path, table, caplog):
    """In the table's types, in the reader's order, a missing metro still
    none rather than the text "NaN", and moved as Arrow: as rows, a December
    day's 2.87 million took 23 s against 1.5 s. Moving them as rows is what
    the writer falls back to, with a warning, when Arrow fails."""
    from spark_jobs.graph.tables import write_housing

    with caplog.at_level(logging.WARNING, logger="build_graph"):
        path = write_housing(spark, table, str(tmp_path), DAY)

    assert not [
        record.getMessage() for record in caplog.records
        if record.name == "build_graph" and record.levelno >= logging.WARNING
    ]
    written = spark.read.parquet(path)
    assert written.dtypes == [
        ("feed", "string"), ("zip_code", "string"), ("region_id", "string"),
        ("state", "string"), ("county", "string"), ("city", "string"),
        ("metro", "string"), ("period_end", "date"), ("value", "double"),
        ("first_stored", "date"), ("base_date", "date"),
    ]
    assert [row.asDict() for row in written.collect()] == table.to_pylist()
