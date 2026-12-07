"""Unit tests for artifact output-path construction.

Every artifact path derives from one ``time_period`` label. These pin the
Hive-style ``year=YYYY/month=MM`` layout: Spark's partition discovery reads
``key=value`` directory names into real columns, so a read spanning several
periods gets ``year``/``month`` to filter and prune on. An opaque ``2024-12``
directory gives it nothing.

Pure Python: runs under ``pytest -m "not e2e"`` with no Spark fixture.
"""
import sys
from pathlib import Path

import pytest

from spark_jobs.graph.config import (
    JobConfig,
    parse_args,
    period_partition,
    resolve_pyg_only_day,
    source_data_day,
)

_REPO_ROOT = Path(__file__).resolve().parents[1]


# ======================================================================
# period_partition — the YYYY-MM -> year=/month= conversion
# ======================================================================

@pytest.mark.parametrize("period,expected", [
    ("2024-12", "year=2024/month=12"),
    ("2099-01", "year=2099/month=01"),
    ("2000-09", "year=2000/month=09"),
])
def test_period_partition_renders_hive_directories(period, expected):
    assert period_partition(period) == expected


def test_period_partition_keeps_zero_padding():
    """month=01, not month=1 — zero-padding keeps lexical and numeric order
    identical, so a plain path sort is chronological."""
    assert period_partition("2024-01").endswith("month=01")


@pytest.mark.parametrize("period", [
    "latest",          # free-form label
    "2024",            # year only
    "2024-12-25",      # a date, not a month
    "24-12",           # two-digit year
    "",                # unset
])
def test_period_partition_passes_through_non_monthly_labels(period):
    """``time_period`` is free-form — nothing validates its shape and
    ``--time_period`` accepts any string. A label that is not YYYY-MM is
    written as a single segment rather than forced into a partition shape
    that would misdescribe what the directory holds.
    """
    assert period_partition(period) == period


# ======================================================================
# JobConfig — every derived path carries the partition
# ======================================================================

def _config(**overrides):
    args = {
        "mode": "enrichment_only",
        "source_paths": "/data/raw/sec",
        "source_format": "turtle_parquet",
        "local_work_dir": "/work",
        "time_period": "2024-12",
    }
    args.update(overrides)
    return JobConfig(args)


def test_enriched_and_pyg_paths_are_partitioned():
    c = _config()
    assert c.enriched_parquet_path == (
        "/work/enriched/year=2024/month=12/triples"
    )
    assert c.pyg_output_path == (
        "/work/pyg/year=2024/month=12/hetero_data.pt"
    )


def test_s3_pyg_key_default_is_partitioned():
    c = _config(s3_archive_bucket="my-archive")
    assert c.s3_pyg_key == "pyg/year=2024/month=12/hetero_data.pt"


def test_explicit_s3_pyg_key_is_not_overridden():
    """The default only fills in when the caller supplied nothing."""
    c = _config(s3_archive_bucket="my-archive", s3_pyg_key="custom/key.pt")
    assert c.s3_pyg_key == "custom/key.pt"


def test_period_partition_is_exposed_on_the_config():
    """save_job_manifest builds the manifest key from this field, so it has to
    be part of the config surface rather than recomputed at each call site."""
    assert _config().period_partition == "year=2024/month=12"


def test_paths_share_one_partition_rendering():
    """All artifacts for a period must land under the same partition path —
    if these ever diverge, a period's outputs scatter across two directories.
    """
    c = _config()
    part = c.period_partition
    assert part in c.enriched_parquet_path
    assert part in c.pyg_output_path


def test_non_monthly_period_still_yields_usable_paths():
    c = _config(time_period="latest")
    assert c.enriched_parquet_path == "/work/enriched/latest/triples"
    assert c.pyg_output_path == "/work/pyg/latest/hetero_data.pt"


# ======================================================================
# JobConfig — the `latest` alias path
# ======================================================================

def test_latest_pyg_path_replaces_only_the_partition_segment():
    """The alias sits at the same depth as the period copy.

    A consumer's URL then differs from a period URL by exactly one segment,
    which is what makes the layout documentable as a contract.
    """
    c = _config()
    assert c.pyg_output_path == "/work/pyg/year=2024/month=12/hetero_data.pt"
    assert c.latest_pyg_path == "/work/pyg/latest/hetero_data.pt"


def test_latest_pyg_path_is_period_independent():
    """Two periods produce one alias path — that is the point of it."""
    assert (
        _config(time_period="2024-12").latest_pyg_path
        == _config(time_period="2025-06").latest_pyg_path
    )


def test_latest_pyg_path_follows_the_experiment_variant_filename():
    """Variants must stay separable at the alias, as they are per period."""
    c = _config(pyg_filename="hetero_data_512d.pt")
    assert c.latest_pyg_path == "/work/pyg/latest/hetero_data_512d.pt"


def test_time_period_latest_collides_with_the_alias_path():
    """`--time_period latest` renders to the alias directory itself.

    Pinned rather than forbidden: the collision is benign — the period copy
    already *is* the newest build — and save_final_artifacts() skips the
    redundant alias write on this equality. If the alias segment is ever
    renamed, this test is what says the guard is now dead code.
    """
    c = _config(time_period="latest")
    assert c.pyg_output_path == c.latest_pyg_path


# ======================================================================
# JobConfig — ontology mapping default
# ======================================================================

def test_ontology_mapping_is_on_by_default():
    """PHASE 4 runs unless explicitly disabled.

    It defaulted to false and nothing passed the flag, so ontology mapping had
    never executed on any data. That left predicate folding -- the step that
    gives one concept one feature slot across sources instead of one per
    scraper vocabulary -- doing nothing. Pinned as a default rather than left
    to the caller, because a phase nobody opts into is a phase that never runs.
    """
    assert _config().enable_ontology_mapping is True


def test_ontology_mapping_can_still_be_disabled():
    assert _config(enable_ontology_mapping="false").enable_ontology_mapping is (
        False
    )
    # Parsed case-insensitively, like the other boolean flags.
    assert _config(enable_ontology_mapping="FALSE").enable_ontology_mapping is (
        False
    )


# ======================================================================
# JobConfig — reading enriched output from somewhere other than the work dir
# ======================================================================

def test_enriched_input_defaults_to_the_derived_write_path():
    """Unset, the two ends stay together and nothing changes."""
    c = _config()
    assert c.enriched_input_path == c.enriched_parquet_path
    assert c.enriched_input_path == "/work/enriched/year=2024/month=12/triples"


def test_enriched_input_path_overrides_only_the_read_end():
    """The point of the flag: read from one place, write to another.

    Deriving both ends from local_work_dir meant a run reusing a previous run's
    enriched output had to write its graph beside that output. Where the output
    is published and cannot be deleted, that turns a rebuild into a permanent
    addition to somebody's stable location.
    """
    c = _config(
        mode="pyg_only",
        enriched_input_path="s3a://b/run-1/enriched/triples",
    )
    assert c.enriched_input_path == "s3a://b/run-1/enriched/triples"
    # The write end is untouched, still under this run's own work dir.
    assert c.enriched_parquet_path == "/work/enriched/year=2024/month=12/triples"
    assert c.pyg_output_path.startswith("/work/pyg/")


def test_enriched_input_path_is_used_verbatim():
    """No period partition is appended.

    Data worth pointing at may predate this pipeline's directory convention or
    have been copied somewhere flatter -- as the 2026-08 publish was, landing at
    enriched/triples with no year=/month= segment. Appending a partition would
    make exactly that case unreachable, which is the case the flag exists for.
    """
    c = _config(
        mode="pyg_only",
        enriched_input_path="/somewhere/flat/triples",
    )
    assert c.enriched_input_path == "/somewhere/flat/triples"
    assert "year=" not in c.enriched_input_path


# ======================================================================
# source_data_day — the day the sources are partitioned under
# ======================================================================
#
# Reference data that describes a point in time has to describe the day the
# run is processing, not the day the run happens to execute. time_period is
# monthly by construction, so the day is only recoverable from the paths.

def test_source_data_day_reads_the_partition_triple():
    assert source_data_day(
        ["s3a://b/p/year=2026/month=09/day=12/"]
    ) == "2026-09-12"


def test_source_data_day_is_empty_without_a_day_partition():
    """Every example in running-a-job.md is a month directory. Those resolve
    to the undated export rather than to a guessed day."""
    assert source_data_day(["s3a://b/raw/source=sec/feed=filings/2024-12/"]) == ""
    assert source_data_day(["s3a://b/p/year=2026/month=09/"]) == ""
    assert source_data_day([]) == ""


def test_source_data_day_agrees_across_several_sources():
    assert source_data_day([
        "s3a://b/sec/year=2026/month=09/day=12/",
        "s3a://b/noaa/year=2026/month=09/day=12/",
    ]) == "2026-09-12"


def test_disagreeing_days_yield_no_day_rather_than_an_arbitrary_one():
    """Picking either would align reference data to one source and silently
    misalign it for the other. Empty falls back to the undated export, which
    is wrong for neither."""
    assert source_data_day([
        "s3a://b/sec/year=2026/month=09/day=12/",
        "s3a://b/market/year=2026/month=09/day=11/",
    ]) == ""


def test_an_unpadded_partition_still_yields_a_padded_day():
    """Padding is upstream's convention, not a guarantee. An unpadded
    ``month=9`` must not become the key ``month=9/5.csv``."""
    assert source_data_day(
        ["s3a://b/p/year=2026/month=9/day=5/"]
    ) == "2026-09-05"


def test_source_data_day_is_exposed_on_the_config():
    c = _config(source_paths="s3a://b/quotes/year=2026/month=09/day=12/")
    assert c.source_data_day == "2026-09-12"

    assert _config().source_data_day == ""


def test_the_split_feeds_location_reaches_the_config():
    c = _config(stock_splits_bucket="b", stock_splits_prefix="feed")
    assert (c.stock_splits_bucket, c.stock_splits_prefix) == ("b", "feed")

    # Unset is no splits table, not a failure: the feed is optional.
    assert (_config().stock_splits_bucket, _config().stock_splits_prefix) == ("", "")


def test_the_company_facts_historys_location_reaches_the_config():
    c = _config(
        companyfacts_history_bucket="b",
        companyfacts_history_prefix="raw/source=sec/feed=companyfacts",
    )
    assert (c.companyfacts_history_bucket, c.companyfacts_history_prefix) == (
        "b", "raw/source=sec/feed=companyfacts",
    )

    # Unset is no companyfacts table, not a failure.
    unset = _config()
    assert (
        unset.companyfacts_history_bucket, unset.companyfacts_history_prefix
    ) == ("", "")


def test_the_minute_feeds_location_reaches_the_config():
    c = _config(minute_quotes_bucket="b", minute_quotes_prefix="minute-quotes")
    assert (c.minute_quotes_bucket, c.minute_quotes_prefix) == (
        "b", "minute-quotes",
    )

    # Unset is no minute_quotes table, not a failure.
    unset = _config()
    assert (unset.minute_quotes_bucket, unset.minute_quotes_prefix) == ("", "")


def test_the_housing_feeds_reach_the_config_as_a_list():
    """One folder a feed, comma-separated as env.sh writes them. Spaces around
    a folder and empty entries are dropped, so a trailing comma names no feed."""
    c = _config(
        housing_prefixes=" s3a://b/raw/housing/feed=rent/ ,,"
        "s3a://b/raw/housing/feed=home_value/, ",
    )
    assert c.housing_prefixes == [
        "s3a://b/raw/housing/feed=rent/",
        "s3a://b/raw/housing/feed=home_value/",
    ]

    # Unset is no housing table, not a failure.
    assert _config().housing_prefixes == []
    assert _config(housing_prefixes="").housing_prefixes == []


def test_the_job_takes_the_housing_feeds_on_its_command_line(monkeypatch):
    """The notebook passes them as --housing_prefixes, so the job's own parser
    has to know the flag, or the job stops on an unknown argument."""
    monkeypatch.setattr(sys, "argv", [
        "build_graph.py", "--mode", "enrichment_only",
        "--source_paths", "/data/raw/sec", "--local_work_dir", "/work",
        "--time_period", "2024-12",
        "--housing_prefixes", "/data/feed=rent/, /data/feed=home_value/",
    ])
    assert parse_args().housing_prefixes == [
        "/data/feed=rent/", "/data/feed=home_value/",
    ]


# ======================================================================
# --source_data_day — stating the day the paths cannot
# ======================================================================
#
# The override covers the two cases the paths do not answer: paths carrying no
# day at all (every example in running-a-job.md, and the e2e fixtures), and a
# run deliberately spanning two of them. bin/publish_run.py resolves the
# published day the same way through PYG_PUBLISH_DATA_DAY.

def test_a_stated_day_supplies_one_the_paths_do_not_carry():
    c = _config(
        source_paths="/data/raw/sec", source_data_day="2026-09-12"
    )
    assert c.source_data_day == "2026-09-12"


def test_a_stated_day_picks_one_of_the_days_the_paths_span():
    c = _config(
        source_paths=(
            "s3a://b/sec/year=2026/month=09/day=12/,"
            "s3a://b/market/year=2026/month=09/day=11/"
        ),
        source_data_day="2026-09-11",
    )
    assert c.source_data_day == "2026-09-11"


def test_a_stated_day_the_paths_contradict_is_refused():
    """Accepting it would file one day's data under another day's partition,
    and nothing downstream could tell."""
    with pytest.raises(ValueError, match="but source_paths name"):
        _config(
            source_paths="s3a://b/quotes/year=2026/month=09/day=12/",
            source_data_day="2026-09-11",
        )


@pytest.mark.parametrize("given", ["2026-9-12", "20260912", "yesterday"])
def test_a_stated_day_that_is_not_a_date_is_refused(given):
    with pytest.raises(ValueError, match="not YYYY-MM-DD"):
        _config(source_data_day=given)


# ======================================================================
# The day a pyg_only leg stamps on its graph
# ======================================================================
#
# A pyg_only leg reads no source paths. Its day comes from the dataset.json the
# enriching leg wrote beside the Parquet, so the day travels with the triples it
# describes. Every published .pt comes from a leg like this.

def test_a_pyg_only_leg_takes_the_day_its_descriptor_records():
    assert resolve_pyg_only_day("2026-09-24") == "2026-09-24"
    assert resolve_pyg_only_day("2026-09-24", "2026-09-24") == "2026-09-24"


def test_a_stated_day_the_descriptor_contradicts_is_refused():
    """Accepting it would stamp the .pt with a day its Parquet was not cut from."""
    with pytest.raises(ValueError, match="dataset.json records 2026-09-24"):
        resolve_pyg_only_day("2026-09-24", "2026-09-23")


def test_a_stated_day_supplies_one_the_descriptor_does_not_carry():
    """A descriptor written before the day was recorded has none to disagree with."""
    assert resolve_pyg_only_day("", "2026-09-24") == "2026-09-24"


def test_with_no_day_anywhere_a_pyg_only_leg_stamps_none():
    """Not the day the leg happens to run on, which is not the data's day."""
    assert resolve_pyg_only_day("") == ""
    assert resolve_pyg_only_day("", "") == ""


# ======================================================================
# Query tables — the flag and where they are written
# ======================================================================

def test_query_tables_are_on_unless_asked_otherwise():
    """A run that skipped them produces a graph nothing can query, so
    skipping is the thing that has to be asked for."""
    assert _config().enable_query_tables is True
    assert _config(enable_query_tables="false").enable_query_tables is False
    assert _config(enable_query_tables="FALSE").enable_query_tables is False


def test_query_tables_path_carries_no_period_partition():
    """Each table carries its own day= directories and is published to a root
    that outlives this run, so a month segment here would only bury them."""
    c = _config()
    assert c.query_tables_path == "/work/tables"
    assert "year=" not in c.query_tables_path


# ======================================================================
# The two shapes a day-level source path actually takes
# ======================================================================
#
# Measured off a real run's PYG_SOURCE_PATHS: market names the day as a
# DIRECTORY and SEC/NOAA name it as a FILE. An earlier regex here matched only
# the directory form, so every SEC and NOAA path read as undated. It went
# unnoticed because market was always in the list and supplied the day.

REAL_PATHS = [
    "s3a://b/raw/noaa/nws/alerts/year=2026/month=09/09.snappy.parquet",
    "s3a://b/raw/source=sec/feed=filings/year=2026/month=09/09.snappy.parquet",
    "s3a://b/raw/source=bls/feed=cpi/2026.snappy.parquet",
    "s3a://b/quotes/year=2026/month=09/day=09/",
]


@pytest.mark.parametrize("path", REAL_PATHS[:2])
def test_a_day_named_as_a_file_is_a_day(path):
    assert source_data_day([path]) == "2026-09-09"


def test_a_yearly_source_names_no_day():
    """BLS ships a year per object, so it contributes no day and must not stop
    the others from naming one."""
    assert source_data_day([REAL_PATHS[2]]) == ""


def test_the_real_source_list_resolves_to_one_day():
    assert source_data_day(REAL_PATHS) == "2026-09-09"


def test_the_day_resolves_without_the_market_source():
    """The case the old regex got wrong: market supplied the only `day=` path,
    so dropping it left the run undated and writing no tables."""
    assert source_data_day(REAL_PATHS[:3]) == "2026-09-09"


def test_the_job_and_the_publisher_agree_on_the_day():
    """bin/publish_run.py resolves the published day from the same paths. Two
    regexes reading one list is how they drifted; this is what catches it."""
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "_publish_run", _REPO_ROOT / "bin" / "publish_run.py"
    )
    publisher = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(publisher)

    for path in REAL_PATHS:
        found = publisher.DAY_IN_PATH.search(path)
        publisher_day = "-".join(found.groups()) if found else ""
        assert publisher_day == source_data_day([path]), path
