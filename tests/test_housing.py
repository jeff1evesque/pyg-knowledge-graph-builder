"""Unit tests for the housing feeds' reader (spark_jobs.graph.housing).

The housing feeds are not a source. A run lists each feed's folder on the
driver, picks the yearly files the day reads, and hands their rows to the
housing/ table. What these pin: which years a day reads; the table's columns
and types, read from upstream's text; a ZIP code keeping its leading zeros and
an empty name being none; a row with no number, no period or no ZIP code
dropped; a period stored twice kept once, as the row stored first; the sort;
and a feed that cannot be read costing that feed and never the rest.

Tier 1: pure, no Spark. The S3 client is a stub (tests/housing_feed.py).
"""
import io
import logging
import re
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from botocore.exceptions import ClientError, EndpointConnectionError

from housing_feed import (
    FEED_COLUMNS,
    FORECAST_COLUMNS,
    feed_objects,
    folder_client,
    forecast,
    observation,
    write_feed,
    year_file,
)
from spark_jobs.graph import housing

DAY = "2026-12-04"
PREFIX = "raw/housing"
RUN_ENV_EXAMPLE = (
    Path(__file__).resolve().parents[1] / "bin" / "profiles" / "run-env.example.sh"
)
# The twelve feeds the scheduled run reads.
SCHEDULED_FEEDS = [
    "asking_price", "asking_price_weekly", "days_to_pending", "for_sale",
    "for_sale_weekly", "home_value", "home_value_forecast", "new_listings",
    "price_cuts", "price_cuts_weekly", "rent", "sale_price",
]


def _folder(feed):
    """A feed's folder in the stub's bucket."""
    return f"s3a://b/{PREFIX}/feed={feed}/"


def _read(feeds, day=DAY, page_size=2):
    """Read ``day`` from the feeds in ``feeds``, {feed: {file name: body}}.
    Returns the table and the stub client."""
    objects = {}
    for feed, files in feeds.items():
        objects.update(feed_objects(f"{PREFIX}/feed={feed}", files))
    client = folder_client(objects, page_size)
    table = housing.read_housing([_folder(feed) for feed in feeds], day, client)
    return table, client


def _rows(table):
    return table.to_pylist()


def _warnings(caplog):
    return [
        record.getMessage() for record in caplog.records
        if record.levelno == logging.WARNING
    ]


def _infos(caplog):
    return [
        record.getMessage() for record in caplog.records
        if record.levelno == logging.INFO
    ]


# ----------------------------------------------------------------------
# A feed's name and where its folder is
# ----------------------------------------------------------------------

@pytest.mark.parametrize("folder, name", [
    ("s3a://b/raw/housing/feed=home_value/", "home_value"),
    ("s3://b/raw/housing/feed=rent", "rent"),
    ("/data/housing/feed=for_sale_weekly/", "for_sale_weekly"),
    ("/data/housing/home_value", "home_value"),
    (" s3a://b/raw/housing/feed=sale_price/ ", "sale_price"),
])
def test_a_feed_is_named_for_its_folder_less_feed_equals(folder, name):
    """The name the table's feed column carries, so env.sh names the feeds by
    naming their folders."""
    assert housing.feed_name(folder) == name


@pytest.mark.parametrize("folder, where", [
    ("s3a://b/raw/housing/feed=rent/", ("b", "raw/housing/feed=rent/")),
    ("s3://b/raw/housing/feed=rent", ("b", "raw/housing/feed=rent/")),
    ("s3a://b/", ("b", "")),
    ("s3a://b", ("b", "")),
    ("file:///data/housing/feed=rent", (None, "/data/housing/feed=rent")),
    ("/data/housing/feed=rent/", (None, "/data/housing/feed=rent/")),
])
def test_a_folder_is_a_bucket_and_prefix_or_a_local_path(folder, where):
    """An S3 prefix ends in a slash, so a listing finds the files directly in
    the folder and not a sibling folder whose name starts the same."""
    assert housing._location(folder) == where


# ----------------------------------------------------------------------
# Which years a day reads
# ----------------------------------------------------------------------

def test_a_day_reads_its_own_years_file():
    assert housing.years_to_read([2024, 2025, 2026], "2026-06-15") == [2026]


@pytest.mark.parametrize("years, read", [
    ([2024, 2025], [2025]),
    ([2023], [2023]),
])
def test_a_day_reads_the_newest_earlier_file_until_its_years_appears(years, read):
    """A feed keeps reading last year's file until its first file for the new
    year appears, so a December posted in January is still read."""
    assert housing.years_to_read(years, "2026-06-15") == read


def test_a_day_reads_the_next_years_file_too():
    """A forecast's rows sit under the year they forecast: the one made in
    October 2026 has rows in the 2026 file and in the 2027 file."""
    assert housing.years_to_read([2025, 2026, 2027], "2026-06-15") == [2026, 2027]


@pytest.mark.parametrize("day, read", [
    ("2027-01-01", [2026, 2027]),
    ("2027-03-31", [2026, 2027]),
    ("2027-04-01", [2027]),
])
def test_january_to_march_read_last_years_file_as_well(day, read):
    """Two periods on either side of New Year stored the same night would
    otherwise leave the December one in no day's table."""
    assert housing.years_to_read([2025, 2026, 2027], day) == read


def test_january_reads_last_year_this_year_and_next_year():
    assert housing.years_to_read([2026, 2027, 2028], "2027-02-01") == [
        2026, 2027, 2028,
    ]


@pytest.mark.parametrize("years", [[], [2028, 2030]])
def test_a_day_with_no_file_that_fits_reads_nothing(years):
    assert housing.years_to_read(years, "2026-06-15") == []


# ----------------------------------------------------------------------
# The rows
# ----------------------------------------------------------------------

def test_a_row_comes_back_in_the_tables_columns_and_types():
    """Text upstream wrote becomes dates and a number. The Turtle column, the
    period's year and month again and the fetch note are not kept."""
    table, _ = _read({"home_value": {"2026.snappy.parquet": year_file([observation()])}})

    assert table.column_names == list(housing.COLUMNS)
    assert table.schema.types == [
        pa.string(), pa.string(), pa.string(), pa.string(), pa.string(),
        pa.string(), pa.string(), pa.date32(), pa.float64(), pa.date32(),
        pa.date32(),
    ]
    assert _rows(table) == [{
        "feed": "home_value",
        "zip_code": "02139",
        "region_id": "61000",
        "state": "MA",
        "county": "Middlesex County",
        "city": "Cambridge",
        "metro": "Boston-Cambridge-Newton, MA-NH",
        "period_end": date(2026, 10, 31),
        "value": 512345.5,
        "first_stored": date(2026, 12, 3),
        "base_date": None,
    }]


def test_a_forecast_row_carries_the_day_it_was_made():
    table, _ = _read({"home_value_forecast": {
        "2027.snappy.parquet": year_file([forecast()], FORECAST_COLUMNS),
    }})
    (row,) = _rows(table)
    assert (row["feed"], row["period_end"], row["value"], row["base_date"]) == (
        "home_value_forecast", date(2027, 1, 31), -0.1, date(2026, 10, 31),
    )


@pytest.mark.parametrize("written, kept", [
    ("02139", "02139"),
    (" 02139 ", "02139"),
    ("2139", "02139"),
    ("8701", "08701"),
])
def test_a_zip_code_keeps_its_leading_zeros(written, kept):
    """A ZIP code is text: 02139 read as a number would be 2139, and would
    join no other row for Cambridge."""
    table, _ = _read({"rent": {"2026.snappy.parquet": year_file([
        observation(zip_code=written),
    ])}})
    assert _rows(table)[0]["zip_code"] == kept


def test_an_empty_or_blank_name_is_none_and_names_are_trimmed():
    """Upstream writes an empty metro for a ZIP code outside any metro. None
    says the ZIP code has no metro; an empty string would read as a metro with
    no name."""
    table, _ = _read({"rent": {"2026.snappy.parquet": year_file([
        observation(metro="", city="  ", county=" Middlesex County ", region_id=""),
    ])}})
    (row,) = _rows(table)
    assert (row["metro"], row["city"], row["region_id"]) == (None, None, None)
    assert row["county"] == "Middlesex County"


@pytest.mark.parametrize("written, value", [
    ("471745.0682085097", 471745.0682085097),
    ("-0.1", -0.1),
    ("1.5E5", 150000.0),
    ("+3", 3.0),
    (".5", 0.5),
    (" 42 ", 42.0),
])
def test_a_value_upstream_wrote_as_text_becomes_a_number(written, value):
    table, _ = _read({"rent": {"2026.snappy.parquet": year_file([
        observation(value=written),
    ])}})
    assert _rows(table)[0]["value"] == value


def test_a_row_with_no_number_no_period_or_no_zip_code_is_dropped(caplog):
    """Nothing could find such a row, or sum it. The rest of the file is kept,
    and the count dropped is logged. A number too big for a double would read
    as infinity, and is no figure either."""
    rows = [
        observation(zip_code="02139"),
        observation(zip_code="02140", value="n/a"),
        observation(zip_code="02141", value=""),
        observation(zip_code="02142", value="NaN"),
        observation(zip_code="02143", value="1,234"),
        observation(zip_code="02147", value="1e999"),
        observation(zip_code="02148", value="-1e999"),
        observation(zip_code="02144", period_end="not a date"),
        observation(zip_code="02145", period_end="2026-13-01"),
        observation(zip_code="02146", period_end=None),
        observation(zip_code=""),
    ]
    with caplog.at_level(logging.WARNING, logger="build_graph"):
        table, _ = _read({"rent": {"2026.snappy.parquet": year_file(rows)}})

    assert [row["zip_code"] for row in _rows(table)] == ["02139"]
    assert _warnings(caplog) == [
        "10 housing rows had no ZIP code, no period end or no number, and were "
        "skipped"
    ]


def test_a_period_stored_twice_keeps_the_row_stored_first(caplog):
    """Upstream never replaces a stored value, so the first stored is the one
    it kept. A row with no store date sorts after every row that has one."""
    with caplog.at_level(logging.INFO, logger="build_graph"):
        table, _ = _read({"rent": {"2026.snappy.parquet": year_file([
            observation(value="3", first_stored=None),
            observation(value="2", first_stored="2026-12-05"),
            observation(value="1", first_stored="2026-12-03"),
        ])}})

    (row,) = _rows(table)
    assert (row["value"], row["first_stored"]) == (1.0, date(2026, 12, 3))
    assert (
        "2 housing rows repeated a ZIP code's period already stored, and only "
        "the first stored was kept"
    ) in _infos(caplog)


def test_a_period_with_no_store_date_is_kept_when_it_is_the_only_one():
    table, _ = _read({"rent": {"2026.snappy.parquet": year_file([
        observation(first_stored=None),
    ])}})
    (row,) = _rows(table)
    assert row["first_stored"] is None


def test_the_same_period_in_two_feeds_or_two_zip_codes_is_kept_in_each():
    """Only the same feed, ZIP code, period and forecast date is a repeat."""
    table, _ = _read({
        "rent": {"2026.snappy.parquet": year_file([
            observation(zip_code="02139"), observation(zip_code="02140"),
        ])},
        "home_value": {"2026.snappy.parquet": year_file([observation(zip_code="02139")])},
    })
    assert table.num_rows == 3


def test_forecasts_of_one_period_made_on_different_days_are_both_kept():
    """A forecast for January 2027 made in October and another made in November
    are two forecasts, told apart by base_date."""
    table, _ = _read({"home_value_forecast": {"2027.snappy.parquet": year_file([
        forecast(base_date="2026-11-30", value="0.2"),
        forecast(base_date="2026-10-31", value="-0.1"),
    ], FORECAST_COLUMNS)}})

    assert [(row["base_date"], row["value"]) for row in _rows(table)] == [
        (date(2026, 10, 31), -0.1),
        (date(2026, 11, 30), 0.2),
    ]


def test_rows_are_sorted_by_feed_zip_code_period_and_forecast_date():
    """Whatever order the files hold them in. A reader after one feed and ZIP
    code skips row groups only when each's rows sit together."""
    table, _ = _read({
        "rent": {"2026.snappy.parquet": year_file([
            observation(zip_code="02140", period_end="2026-09-30"),
            observation(zip_code="02139", period_end="2026-10-31"),
            observation(zip_code="02139", period_end="2026-09-30"),
        ])},
        "home_value": {"2026.snappy.parquet": year_file([
            observation(zip_code="02140", period_end="2026-10-31"),
            observation(zip_code="02139", period_end="2026-10-31"),
        ])},
    })

    keys = [(row["feed"], row["zip_code"], row["period_end"]) for row in _rows(table)]
    assert keys == [
        ("home_value", "02139", date(2026, 10, 31)),
        ("home_value", "02140", date(2026, 10, 31)),
        ("rent", "02139", date(2026, 9, 30)),
        ("rent", "02139", date(2026, 10, 31)),
        ("rent", "02140", date(2026, 9, 30)),
    ]


def test_a_column_upstream_writes_as_numbers_still_reads():
    """The feeds write every column as text today. A ZIP code written as a
    number has lost its zeros, and gets them back."""
    schema = pa.schema([
        ("zip_code", pa.int64()), ("period_end", pa.large_string()),
        ("value", pa.float64()),
    ])
    body = pa.Table.from_pylist(
        [{"zip_code": 2139, "period_end": "2026-10-31", "value": 512345.5}],
        schema=schema,
    )
    sink = io.BytesIO()
    pq.write_table(body, sink)
    table, _ = _read({"rent": {"2026.snappy.parquet": sink.getvalue()}})

    (row,) = _rows(table)
    assert (row["zip_code"], row["value"], row["metro"]) == ("02139", 512345.5, None)


# ----------------------------------------------------------------------
# Which files are read
# ----------------------------------------------------------------------

def test_a_forecast_reads_this_years_file_and_the_next_years(caplog):
    with caplog.at_level(logging.INFO, logger="build_graph"):
        table, _ = _read({"home_value_forecast": {
            "2026.snappy.parquet": year_file(
                [forecast(period_end="2026-11-30")], FORECAST_COLUMNS,
            ),
            "2027.snappy.parquet": year_file(
                [forecast(period_end="2027-01-31"), forecast(period_end="2027-10-31")],
                FORECAST_COLUMNS,
            ),
        }})

    assert [row["period_end"] for row in _rows(table)] == [
        date(2026, 11, 30), date(2027, 1, 31), date(2027, 10, 31),
    ]
    assert (
        "  housing: home_value_forecast reads 2026.snappy.parquet, "
        "2027.snappy.parquet"
    ) in _infos(caplog)


def test_only_the_years_the_day_reads_are_fetched():
    """An older year's file is listed but never downloaded."""
    _, client = _read({"rent": {
        "2025.snappy.parquet": year_file([observation(period_end="2025-10-31")]),
        "2026.snappy.parquet": year_file([observation()]),
    }})
    assert client.requested == [("b", f"{PREFIX}/feed=rent/2026.snappy.parquet")]


def test_only_year_files_directly_in_the_folder_are_read():
    """A file in a folder below, an upload not yet finished and a note beside
    the files are none of them a year's file."""
    table, _ = _read({"rent": {
        "2025.snappy.parquet": year_file([observation(period_end="2025-10-31")]),
        "2026.snappy.parquet.tmp": year_file([observation(period_end="2026-10-31")]),
        "old/2026.snappy.parquet": year_file([observation(period_end="2026-09-30")]),
        "_last_modified.txt": b"2026-12-05",
    }})
    assert [row["period_end"] for row in _rows(table)] == [date(2025, 10, 31)]


def test_the_listing_follows_every_page():
    """Five keys at two a page: the newest year is on the last page."""
    files = {
        f"{year}.snappy.parquet": year_file([observation(period_end=f"{year}-10-31")])
        for year in range(2022, 2027)
    }
    table, client = _read({"rent": files}, page_size=2)

    assert [row["period_end"] for row in _rows(table)] == [date(2026, 10, 31)]
    assert len(client.listed) == 3


def test_local_folders_are_read_without_s3(tmp_path):
    """A by-hand run or a test can point the setting at copies on disk."""
    plain = write_feed(tmp_path, "rent", {
        "2026.snappy.parquet": year_file([observation()]),
        "_last_modified.txt": b"2026-12-05",
    })
    as_uri = "file://" + write_feed(tmp_path, "home_value", {
        "2026.snappy.parquet": year_file([observation(value="1")]),
    })

    table = housing.read_housing([plain, as_uri], DAY, s3_client=None)

    assert sorted(row["feed"] for row in _rows(table)) == ["home_value", "rent"]


def test_a_local_folder_that_is_not_there_is_left_out(tmp_path, caplog):
    plain = write_feed(tmp_path, "rent", {
        "2026.snappy.parquet": year_file([observation()]),
    })
    missing = str(tmp_path / "feed=home_value")

    with caplog.at_level(logging.WARNING, logger="build_graph"):
        table = housing.read_housing([plain, missing], DAY, s3_client=None)

    assert {row["feed"] for row in _rows(table)} == {"rent"}
    (warning,) = _warnings(caplog)
    assert f"The first: {missing}: " in warning


# ----------------------------------------------------------------------
# A feed that cannot be read costs that feed, never the rest
# ----------------------------------------------------------------------

def _schema_without(columns, name):
    return tuple(column for column in columns if column != name)


@pytest.mark.parametrize("case, files, reason", [
    ("no files", {}, "no file for 2026 or before"),
    ("only a note", {"_last_modified.txt": b"x"}, "no file for 2026 or before"),
    ("only later years", {"2028.snappy.parquet": year_file([observation()])},
     "no file for 2026 or before"),
    ("no value column", {"2026.snappy.parquet": year_file(
        [observation()], _schema_without(FEED_COLUMNS, "value"))}, "no value column"),
    ("not parquet", {"2026.snappy.parquet": b"not parquet"}, ""),
])
def test_a_feed_that_cannot_be_read_is_left_out_and_the_rest_kept(
    caplog, case, files, reason,
):
    with caplog.at_level(logging.WARNING, logger="build_graph"):
        table, _ = _read({
            "home_value": {"2026.snappy.parquet": year_file([observation()])},
            "rent": files,
        })

    assert {row["feed"] for row in _rows(table)} == {"home_value"}
    (warning,) = _warnings(caplog)
    assert warning.startswith(
        f"Left 1 of the 2 housing feeds out of the housing table for {DAY}. "
        f"The first: {_folder('rent')}: {reason}"
    )


@pytest.mark.parametrize("raised", [
    ClientError({"Error": {"Code": "AccessDenied", "Message": "denied"}}, "ListObjectsV2"),
    EndpointConnectionError(endpoint_url="https://s3.example.com"),
], ids=["access denied", "dropped connection"])
@pytest.mark.parametrize("step", ["list", "fetch"])
def test_an_s3_error_costs_that_feed_and_never_the_run(caplog, raised, step):
    """Either error, listing the folder or fetching the file: a dropped
    connection is a BotoCoreError, not a ClientError, and costs the feed all
    the same."""
    objects = {
        **feed_objects(f"{PREFIX}/feed=home_value", {
            "2026.snappy.parquet": year_file([observation()]),
        }),
        **feed_objects(f"{PREFIX}/feed=rent", {
            "2026.snappy.parquet": year_file([observation()]),
        }),
    }
    served = folder_client(objects)
    failing = f"{PREFIX}/feed=rent/"

    class _Client:
        @staticmethod
        def list_objects_v2(**request):
            if step == "list" and request["Prefix"] == failing:
                raise raised
            return served.list_objects_v2(**request)

        @staticmethod
        def get_object(Bucket, Key):
            if step == "fetch" and Key.startswith(failing):
                raise raised
            return served.get_object(Bucket, Key)

    with caplog.at_level(logging.WARNING, logger="build_graph"):
        table = housing.read_housing(
            [_folder("home_value"), _folder("rent")], DAY, _Client,
        )

    assert {row["feed"] for row in _rows(table)} == {"home_value"}
    (warning,) = _warnings(caplog)
    assert f"The first: {_folder('rent')}: " in warning


def test_no_folders_read_nothing_and_return_none(caplog):
    client = folder_client({})
    with caplog.at_level(logging.INFO, logger="build_graph"):
        assert housing.read_housing([], DAY, client) is None
        assert housing.read_housing(["", "  "], DAY, client) is None
        assert housing.read_housing(None, DAY, client) is None

    assert client.listed == []
    assert "No housing feeds (--housing_prefixes), so no housing table" in _infos(caplog)


def test_no_feed_read_returns_none_and_says_so(caplog):
    """No partition at all, not an empty one: an empty partition says the
    feeds were read and held no rows."""
    with caplog.at_level(logging.WARNING, logger="build_graph"):
        table, _ = _read({
            "home_value": {"2026.snappy.parquet": b"not parquet"},
            "rent": {},
        })

    assert table is None
    warnings = _warnings(caplog)
    assert warnings[0].startswith(
        f"Left 2 of the 2 housing feeds out of the housing table for {DAY}."
    )
    assert warnings[-1] == f"No housing table for {DAY}"


def test_files_with_no_rows_return_an_empty_table_not_none():
    table, _ = _read({"rent": {"2026.snappy.parquet": year_file([])}})
    assert table is not None
    assert table.num_rows == 0
    assert table.column_names == list(housing.COLUMNS)


def test_a_second_folder_for_the_same_feed_is_ignored(caplog):
    """Two folders named for one feed would mix their rows under one name. The
    first is read, and the second left out and logged."""
    objects = {
        **feed_objects("a/feed=rent", {
            "2026.snappy.parquet": year_file([observation(value="1")]),
        }),
        **feed_objects("c/feed=rent", {
            "2026.snappy.parquet": year_file([observation(value="2")]),
        }),
    }
    client = folder_client(objects)
    with caplog.at_level(logging.WARNING, logger="build_graph"):
        table = housing.read_housing(
            ["s3a://b/a/feed=rent/", "s3a://b/c/feed=rent/"], DAY, client,
        )

    assert [row["value"] for row in _rows(table)] == [1.0]
    assert client.listed == [("b", "a/feed=rent/")]
    (warning,) = _warnings(caplog)
    assert "s3a://b/c/feed=rent/: a second folder for feed rent" in warning


def test_the_loaded_line_counts_the_rows_and_the_feeds(caplog):
    with caplog.at_level(logging.INFO, logger="build_graph"):
        _read({
            "home_value": {"2026.snappy.parquet": year_file([observation()])},
            "rent": {"2026.snappy.parquet": year_file([
                observation(zip_code="02139"), observation(zip_code="02140"),
            ])},
        })
    loaded = [message for message in _infos(caplog) if message.startswith("Loaded ")]
    assert loaded == [f"Loaded 3 housing rows for {DAY} from 2 feeds"]
    assert "  housing: rent reads 2026.snappy.parquet" in _infos(caplog)


def test_the_s3a_folders_bucket_and_prefix_are_the_ones_listed_and_fetched():
    _, client = _read({"rent": {"2026.snappy.parquet": year_file([observation()])}})
    assert client.listed == [("b", f"{PREFIX}/feed=rent/")]
    assert client.requested == [("b", f"{PREFIX}/feed=rent/2026.snappy.parquet")]


# ----------------------------------------------------------------------
# The scheduled run's settings
# ----------------------------------------------------------------------

def _scheduled_housing_folders():
    """The feed folders the scheduled run reads: the example env's
    PYG_HOUSING_PREFIXES, split on commas the way the job's config splits it."""
    found = re.search(
        r'^#? *export PYG_HOUSING_PREFIXES="?([^"\s]+)"?$',
        RUN_ENV_EXAMPLE.read_text(),
        re.MULTILINE,
    )
    assert found, f"{RUN_ENV_EXAMPLE.name} sets no PYG_HOUSING_PREFIXES"
    return [folder.strip() for folder in found.group(1).split(",") if folder.strip()]


def test_the_scheduled_run_reads_the_twelve_housing_feeds():
    """Each folder is one feed's, and its name is what the table's feed column
    says. A folder named wrong would put its rows under a name nothing asks
    for, or under another feed's."""
    folders = _scheduled_housing_folders()

    assert len(folders) == len(set(folders)) == 12
    for folder in folders:
        assert folder.endswith(f"/feed={housing.feed_name(folder)}/"), folder
    assert sorted(housing.feed_name(folder) for folder in folders) == SCHEDULED_FEEDS
