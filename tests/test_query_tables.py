"""Unit tests for the query tables (spark_jobs.graph.tables).

These are the artifacts a downstream service reads, so what they pin is mostly
about what must NOT reach them:

  * a run building its ``.pt`` over a subset of node types still writes every
    source's rows to the tables. That is the whole reason the tables build
    their own node table instead of reusing the run's
  * market SNAPSHOTS stay out of ``facts/``, ``entities/`` and ``graph/`` --
    they are 99.5% of the graph and belong in a wide table of their own --
    while staying IN ``edges/``, because the links between market and
    everything else are the point. Market's hub nodes are not snapshots and go
    where every other node goes
  * a triple pointing at a literal is a fact and a triple pointing at an
    untyped URI is neither, so neither becomes an edge
  * a relation from a namespace no source registers stops the tables before
    ``edges/`` is written, unless pyg_config allows it
  * ``splits/`` comes from the split feed, not the triples. A day the feed
    listed no splits gets an empty partition, and a day it was not read for
    gets none, so the two can be told apart
  * the companyfacts snapshot's facts reach no table, nor do the period days
    only they were dated to, and ``companyfacts/`` comes from the company facts
    history instead, on the same terms as ``splits/``
  * ``minute_quotes/`` comes from the minute feed, one row per stock per
    minute, sorted by ticker, and a day with no files gets no partition
  * ``housing/`` comes from the housing feeds, on the same terms as
    ``splits/``, in one file sorted as the reader sorted it. The rows move
    into Spark as Arrow, and a missing name stays none, never the text "NaN",
    whichever way they go, and they never all travel in one task (#482)
  * the rate feeds reach every table, read from their committed fixtures,
    while the scheduled run's exclusion list keeps every rate type out of the
    ``.pt`` (#481)

Tier 4: real Spark, small frames, no cluster.
"""
import json
import logging
import os
import re
import subprocess
import sys
from datetime import date, datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from companyfacts_feed import fact, history_object
from housing_feed import (
    FORECAST_COLUMNS,
    feed_objects,
    forecast,
    observation,
    write_feed,
    year_file,
)
from housing_feed import folder_client as housing_client
from minute_quote_feed import file_name, folder_client, minute_file, quote
from spark_jobs.enrichment.temporal_unifier import (
    COVERS_DAY_PRED,
    OBSERVED_IN_PERIOD_PRED,
    OWL_SAME_AS,
    SOURCE_DAY_TYPE,
    UNIFIED_DAY_TYPE,
    UNIFIED_MONTH_TYPE,
)
from spark_jobs.graph.config import JobConfig
from spark_jobs.graph.housing import read_housing
from spark_jobs.graph.loading import load_source_triples
from spark_jobs.graph.tables import (
    market_coverage,
    table_path,
    write_housing,
    write_query_tables,
)
from split_feed import feed_client, month_object
from spark_jobs.pyg_builder.naming import RDF_TYPE
from spark_jobs.pyg_builder.node_mapper import NodeMapper
from spark_jobs.sources.rates import SPEC as RATES_SPEC
from spark_jobs.utils.rdf_utils import (
    BLS_ENRICHMENT,
    CPI,
    FDIC_RATES,
    IDENTIFIER_BASE,
    MARKET_ENRICHMENT,
    MARKET_QUOTES,
    NCUA_RATES,
    NOAA_ENRICHMENT,
    RATES_COMMON,
    SEC_COMPANYFACTS,
    SEC_FILINGS,
    WEATHER,
    identifier_namespace,
)

# Types and predicates taken from the namespace table's own vocabularies, so a
# re-homed namespace shows up here as a failure rather than as a silently
# renamed column value.
# Built from the namespace constants, not by pasting paths onto the base. These
# were f"{ONT}market/EquitySector" and the like, which is what the paragraph
# above asks for only as long as no namespace moves. When enrichment moved to
# ontology/<source>/enrichment/ (#422) those strings kept pointing at
# ontology/market/, which nothing registers any more, and the tables failed on
# unknown_EquitySector rather than on the line that was actually wrong.
CPI_INDEX = str(CPI.Index)
OPTION_SNAPSHOT = str(MARKET_QUOTES.OptionSnapshot)
WEATHER_ALERT = str(WEATHER.WeatherAlert)
# Market's hub nodes. Same source as the quotes, the other side of the line the
# tables draw: fourteen of them against 10.2M quotes on 2026-09-17.
EQUITY_SECTOR = str(MARKET_ENRICHMENT.EquitySector)
ECONOMIC_SECTOR = str(BLS_ENRICHMENT.EconomicSector)

PRECEDES = str(BLS_ENRICHMENT.precedes)
UNDERLYING_SYMBOL = str(MARKET_QUOTES.underlyingSymbol)
CONTRACT_SYMBOL = str(MARKET_QUOTES.symbol)
REFERS_TO_COMPANY = str(MARKET_ENRICHMENT.refersToCompany)
RELATED_TO_ECONOMIC_SECTOR = str(MARKET_ENRICHMENT.relatedToEconomicSector)
RELATION_CONFIDENCE = str(MARKET_ENRICHMENT.relationConfidence)
CPI_VALUE = str(CPI.hasValue)
STRIKE_PRICE = str(MARKET_QUOTES.strikePrice)
# A local name carrying a dot. F.col("a.b") reads that as a struct field, so
# every reference to a column named from the data has to be quoted.
DOTTED_GREEK = f"{MARKET_QUOTES}greeks.delta"
ALERT_HEADLINE = str(WEATHER.hasHeadline)
AFFECTS_REGION = str(NOAA_ENRICHMENT.affectsRegion)
HAS_REGION = str(BLS_ENRICHMENT.hasRegion)
REGION_TYPE = str(NOAA_ENRICHMENT.Region)
RDFS_LABEL = "http://www.w3.org/2000/01/rdf-schema#label"

INDEX_A = "https://ex/index/a"
INDEX_B = "https://ex/index/b"
QUOTE = "https://ex/quote/1"
QUOTE_2 = "https://ex/quote/2"
ALERT = "https://ex/alert/1"
REGION = "https://ex/region/1"
UNTYPED = "https://ex/untyped/1"
SECTOR = "https://ex/sector/energy"
ECON_SECTOR = "https://ex/economic-sector/energy"

TRIPLES = [
    (INDEX_A, RDF_TYPE, CPI_INDEX),
    (INDEX_B, RDF_TYPE, CPI_INDEX),
    (QUOTE, RDF_TYPE, OPTION_SNAPSHOT),
    (ALERT, RDF_TYPE, WEATHER_ALERT),
    (REGION, RDF_TYPE, REGION_TYPE),
    (SECTOR, RDF_TYPE, EQUITY_SECTOR),
    (ECON_SECTOR, RDF_TYPE, ECONOMIC_SECTOR),

    # Edges: one within a source, one from market into it.
    (INDEX_A, PRECEDES, INDEX_B),
    (QUOTE, REFERS_TO_COMPANY, INDEX_A),

    # Market's route out to the economic sectors, and the confidence it
    # carries. A hub node in the market-enrichment namespace: same source as
    # the quotes, nothing like them in shape.
    (SECTOR, RELATED_TO_ECONOMIC_SECTOR, ECON_SECTOR),
    (SECTOR, RELATION_CONFIDENCE, "strong"),

    # The two hops the store exists for: an alert and a measurement meeting
    # at a region.
    (ALERT, AFFECTS_REGION, REGION),
    (INDEX_A, HAS_REGION, REGION),

    # A URI object nothing ever typed. Neither an edge nor a fact.
    (INDEX_A, PRECEDES, UNTYPED),

    # Literals: one numeric, one text, one on a market node.
    (INDEX_A, CPI_VALUE, "3.75"),
    (INDEX_A, RDFS_LABEL, "All items"),
    (ALERT, ALERT_HEADLINE, "Coastal flood warning"),
    (QUOTE, STRIKE_PRICE, "100.5"),
    (QUOTE, UNDERLYING_SYMBOL, "MSFT"),
    (QUOTE, CONTRACT_SYMBOL, "MSFT260918C00100500"),
    (QUOTE_2, RDF_TYPE, OPTION_SNAPSHOT),
    (QUOTE_2, UNDERLYING_SYMBOL, "AAPL"),
    (QUOTE_2, CONTRACT_SYMBOL, "AAPL260918C00200000"),
    (QUOTE, DOTTED_GREEK, "0.42"),
]

DAY = "2026-09-12"


def _config(tmp_path, **overrides):
    args = {
        "mode": "enrichment_only",
        "source_paths": "s3a://b/raw/quotes/year=2026/month=09/day=12/",
        "source_format": "turtle_parquet",
        "local_work_dir": str(tmp_path),
        "time_period": "2026-09",
    }
    args.update(overrides)
    return JobConfig(args)


@pytest.fixture(scope="module")
def paths(spark, tmp_path_factory):
    """One write of the whole set: {artifact: path}."""
    tmp_path = tmp_path_factory.mktemp("tables")
    triples = spark.createDataFrame(
        TRIPLES, "subject string, predicate string, object string"
    )
    return write_query_tables(spark, triples, _config(tmp_path))


@pytest.fixture(scope="module")
def written(spark, paths):
    """The Parquet tables, read back as {table: [row dicts]}.

    graph/ is left out: it is a triple store directory, not Parquet, and it is
    read through its own fixture below.
    """
    return {
        table: [row.asDict() for row in spark.read.parquet(path).collect()]
        for table, path in paths.items()
        if table != "graph"
    }


@pytest.fixture(scope="module")
def store(paths):
    import pyoxigraph

    return pyoxigraph.Store.read_only(paths["graph"])


# ======================================================================
# nodes/
# ======================================================================

def test_nodes_carries_every_typed_entity_with_its_id(written):
    rows = {row["uri"]: row for row in written["nodes"]}
    assert set(rows) == {
        INDEX_A, INDEX_B, QUOTE, QUOTE_2, ALERT, REGION, SECTOR, ECON_SECTOR
    }
    assert rows[INDEX_A]["node_type"] == "cpi_Index"
    assert rows[QUOTE]["node_type"] == "market_quotes_OptionSnapshot"
    assert rows[SECTOR]["node_type"] == "market_enrichment_EquitySector"


def test_node_ids_are_zero_based_within_a_type(written):
    """Ids come from row_number() over a uri-ordered window per type, which is
    what makes them day-scoped: the same URI gets a different id as soon as the
    node set changes, so an edge is only ever joinable to its own day."""
    cpi = sorted(
        row["node_id"] for row in written["nodes"]
        if row["node_type"] == "cpi_Index"
    )
    assert cpi == [0, 1]


# ======================================================================
# edges/
# ======================================================================

def test_edges_resolve_both_endpoints_through_the_node_table(written):
    ids = {
        row["uri"]: (row["node_type"], row["node_id"])
        for row in written["nodes"]
    }
    edges = {
        (row["src_type"], row["src_id"], row["relation"],
         row["dst_type"], row["dst_id"])
        for row in written["edges"]
    }

    assert (
        *ids[INDEX_A], "bls_enrichment_precedes", *ids[INDEX_B]
    ) in edges
    assert (
        *ids[QUOTE], "market_enrichment_refersToCompany", *ids[INDEX_A]
    ) in edges
    assert (
        *ids[SECTOR], "market_enrichment_relatedToEconomicSector",
        *ids[ECON_SECTOR],
    ) in edges
    assert len(edges) == 5


def test_a_triple_pointing_at_an_untyped_uri_is_neither_edge_nor_fact(written):
    """Nothing typed it, so it is no node and the triple is no edge. It is not
    a literal value either -- it is a pointer at something absent, and in a
    `value` column a consumer would read it as a name. It drops out of both
    tables, which is a deliberate omission and worth pinning."""
    assert len([
        row for row in written["edges"]
        if row["relation"] == "bls_enrichment_precedes"
    ]) == 1
    assert not [
        row for row in written["facts"] if row["value"] == UNTYPED
    ]


def test_market_edges_are_kept(written):
    """Market is excluded from the long tables, NOT from the graph structure.
    The link from a quote to the company it refers to is the bridge the whole
    pipeline exists to build."""
    assert [
        row for row in written["edges"]
        if row["relation"] == "market_enrichment_refersToCompany"
    ]


# ======================================================================
# edge_types/
# ======================================================================

def test_edge_types_describes_every_relation_in_edges(written):
    in_edges = {
        (row["src_type"], row["relation"], row["dst_type"])
        for row in written["edges"]
    }
    described = {
        (row["src_type"], row["relation"], row["dst_type"])
        for row in written["edge_types"]
    }
    assert described == in_edges


def test_edge_types_recovers_the_predicate_and_its_origin(written):
    """An edge is only interpretable through this table once its run has
    expired -- the relation name alone says neither what predicate it came from
    nor whether the link was observed or inferred."""
    row = next(
        row for row in written["edge_types"]
        if row["relation"] == "bls_enrichment_precedes"
    )
    assert row["predicate_uri"] == PRECEDES
    assert row["origin"] == "enrichment"
    assert row["count"] == 1
    assert row["relation_group"] == "bls_enrichment_precedes"


# ======================================================================
# facts/
# ======================================================================

def test_facts_carries_non_snapshot_literals_and_marks_the_numbers(written):
    facts = {
        (row["uri"], row["predicate"]): row for row in written["facts"]
    }
    assert facts[(INDEX_A, CPI_VALUE)]["value"] == "3.75"
    assert facts[(INDEX_A, CPI_VALUE)]["is_numeric"] is True
    assert facts[(INDEX_A, RDFS_LABEL)]["is_numeric"] is False
    assert facts[(INDEX_A, CPI_VALUE)]["predicate_name"] == "cpi_hasValue"


def test_facts_excludes_snapshots(written):
    """10.2M quote rows a day in a long table would swamp the 318K rows every
    other source contributes, and a quote is better served by a wide one.

    Snapshots, not market: the line is drawn at the shape, and market's hub
    nodes are not that shape. See test_facts_carries_a_market_hub_nodes_value.
    """
    assert not [
        row for row in written["facts"]
        if row["node_type"].startswith("market_quotes_")
    ]
    assert not [
        row for row in written["facts"] if row["predicate"] == STRIKE_PRICE
    ]


def test_facts_covers_every_source_that_is_not_a_snapshot(written):
    """Long format is what lets one shape hold every source. Weather earns
    little in a model -- 0.076% of nodes, no edge into market -- and still has
    to come out in a table."""
    assert {row["node_type"] for row in written["facts"]} == {
        "cpi_Index", "weather_WeatherAlert", "market_enrichment_EquitySector"
    }


def test_facts_carries_a_market_hub_nodes_value(written):
    """A sector's confidence is a fact like any other.

    It used to be pivoted into ``snapshots/`` instead, because the split asked
    "is this market?" rather than "is this a snapshot?". That put a
    ``market_enrichment_relationConfidence`` column on a table of quotes --
    null on all 10,174,755 of them on 2026-09-17 -- and left the value out of
    the one table a consumer looks for a value in.
    """
    row = next(
        row for row in written["facts"]
        if row["uri"] == SECTOR and row["predicate"] == RELATION_CONFIDENCE
    )
    assert row["value"] == "strong"
    assert row["node_type"] == "market_enrichment_EquitySector"
    assert row["is_numeric"] is False


def test_facts_does_not_restate_the_type(written):
    """rdf:type is what nodes/ answers, for every node, in three columns."""
    assert not [
        row for row in written["facts"] if row["predicate"] == RDF_TYPE
    ]


# ======================================================================
# entities/
# ======================================================================

def test_entities_assembles_the_text_a_node_carries(written):
    rows = {row["uri"]: row["text"] for row in written["entities"]}
    assert rows[ALERT] == "weather_hasHeadline: Coastal flood warning"
    assert rows[INDEX_A] == "rdfs_label: All items"


def test_entities_leaves_out_nodes_carrying_no_text(written):
    """A number is not something to embed. INDEX_B carries nothing at all and
    the quote carries only a strike price.

    Nor is every word text: the sector's ``relationConfidence`` is "strong",
    which is a category rather than something to embed, and it is not one of
    _TEXT_PREDICATE_TERMS. So a market hub node reaches ``facts/`` without
    reaching ``entities/``.
    """
    assert set(row["uri"] for row in written["entities"]) == {INDEX_A, ALERT}


# ======================================================================
# What the run's own filters must not do to the tables
# ======================================================================

def test_node_filters_do_not_reach_the_tables(spark, tmp_path):
    """A run may build its .pt over one node type and still has to publish
    every source. If this ever fails, the tables are being built from the
    filtered frame and a whole source has silently stopped being published.
    """
    triples = spark.createDataFrame(
        TRIPLES, "subject string, predicate string, object string"
    )
    config = _config(
        tmp_path, pyg_config='{"node_types": ["cpi_Index"]}'
    )
    assert config.pyg_config["node_types"] == ["cpi_Index"]

    paths = write_query_tables(spark, triples, config)

    node_types = {
        row["node_type"]
        for row in spark.read.parquet(paths["nodes"]).collect()
    }
    assert "weather_WeatherAlert" in node_types
    assert "market_quotes_OptionSnapshot" in node_types


# ======================================================================
# The day partition
# ======================================================================

def test_tables_are_written_under_the_data_day(spark, tmp_path):
    config = _config(tmp_path)
    triples = spark.createDataFrame(
        TRIPLES, "subject string, predicate string, object string"
    )
    paths = write_query_tables(spark, triples, config)

    assert paths["facts"] == table_path(
        config.query_tables_path, "facts", DAY
    )
    # Read the parent, and the day comes back as a column to filter and
    # deduplicate on. That is the whole reason it is a directory.
    parent = spark.read.parquet(f"{config.query_tables_path}/facts")
    assert "day" in parent.columns
    # Spark's partition-type inference reads day=2026-09-12 as a DATE, which is
    # what a consumer ordering by it wants.
    assert {str(row["day"]) for row in parent.select("day").collect()} == {DAY}


def test_each_table_write_turns_the_gpu_parquet_writer_off_then_back(
    spark, tmp_path, monkeypatch
):
    """The RAPIDS Parquet writer crashes the executor writing these tables as
    zstd, so every write here turns it off. It must hand the setting back as it
    found it, or every write after the tables would lose the GPU too."""
    from pyspark.sql.readwriter import DataFrameWriter

    from spark_jobs.graph import tables

    setting = tables._GPU_PARQUET_WRITE
    seen = []
    parquet = DataFrameWriter.parquet

    def recording(self, path, *args, **kwargs):
        seen.append(spark.conf.get(setting, None))
        return parquet(self, path, *args, **kwargs)

    monkeypatch.setattr(DataFrameWriter, "parquet", recording)
    triples = spark.createDataFrame(
        TRIPLES, "subject string, predicate string, object string"
    )

    spark.conf.unset(setting)
    write_query_tables(spark, triples, _config(tmp_path))
    assert seen and set(seen) == {"false"}
    assert spark.conf.get(setting, None) is None

    nodes = spark.createDataFrame(
        [("cpi_Index", 0, CPI_INDEX)], "node_type string, node_id long, uri string"
    )
    spark.conf.set(setting, "true")
    try:
        tables.write_nodes(nodes, str(tmp_path / "set"), DAY)
        assert seen[-1] == "false"
        assert spark.conf.get(setting) == "true"
    finally:
        spark.conf.unset(setting)


def test_a_uri_written_on_two_days_keeps_both_rows(spark, tmp_path):
    """No upsert, deliberately: merging into a published table means reading it
    back, which the builder identity cannot do. Both rows are kept and a
    consumer takes the newest per URI."""
    triples = spark.createDataFrame(
        TRIPLES, "subject string, predicate string, object string"
    )
    config = _config(tmp_path)
    write_query_tables(spark, triples, config)
    write_query_tables(
        spark, triples,
        _config(
            tmp_path,
            source_paths="s3a://b/raw/quotes/year=2026/month=09/day=13/",
        ),
    )

    rows = (
        spark.read.parquet(f"{config.query_tables_path}/nodes")
        .filter("uri = '{}'".format(INDEX_A))
        .collect()
    )
    assert sorted(str(row["day"]) for row in rows) == [
        "2026-09-12", "2026-09-13"
    ]


# ======================================================================
# When they were written (#471)
# ======================================================================

def test_the_times_bracket_the_writes(spark, tmp_path):
    """started is taken before the first table is written and finished after
    the last, as YYYY-MM-DDTHH:MM:SSZ, the way the day marker's published is.
    Compared a whole second at a time, which is as fine as the stamps are.

    Its own write rather than the module's: other tests open that graph/
    store, and opening a store may leave files of its own beside the tables.
    """
    triples = spark.createDataFrame(
        TRIPLES, "subject string, predicate string, object string"
    )
    paths = write_query_tables(spark, triples, _config(tmp_path))

    stamp = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z")
    assert stamp.fullmatch(paths.started), paths.started
    assert stamp.fullmatch(paths.finished), paths.finished

    mtimes = [
        os.path.getmtime(os.path.join(folder, name))
        for path in paths.values()
        for folder, _, names in os.walk(path)
        for name in names
    ]
    assert mtimes, "no written files to hold the times against"

    def second(mtime):
        return datetime.fromtimestamp(mtime, timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )

    assert paths.started <= second(min(mtimes))
    assert second(max(mtimes)) <= paths.finished


# ======================================================================
# When nothing is written
# ======================================================================

def test_the_flag_off_writes_nothing(spark, tmp_path):
    triples = spark.createDataFrame(
        TRIPLES, "subject string, predicate string, object string"
    )
    config = _config(tmp_path, enable_query_tables="false")

    written = write_query_tables(spark, triples, config)
    assert written == {}
    assert not (tmp_path / "tables").exists()
    # Nor any times: the marker must not say tables were written that were not.
    assert (written.started, written.finished) == (None, None)


def test_no_day_writes_nothing_rather_than_guessing_one(spark, tmp_path):
    """Every table is day-partitioned. A run whose paths name no day, and that
    was given none, has no partition to write under -- and the day it happens
    to run on is not the day its data describes."""
    triples = spark.createDataFrame(
        TRIPLES, "subject string, predicate string, object string"
    )
    config = _config(tmp_path, source_paths="s3a://b/raw/sec/")
    assert config.source_data_day == ""

    written = write_query_tables(spark, triples, config)
    assert written == {}
    assert not (tmp_path / "tables").exists()
    assert (written.started, written.finished) == (None, None)


def test_a_stated_day_supplies_the_partition_the_paths_lack(spark, tmp_path):
    triples = spark.createDataFrame(
        TRIPLES, "subject string, predicate string, object string"
    )
    config = _config(
        tmp_path,
        source_paths="s3a://b/raw/sec/",
        source_data_day="2026-09-12",
    )

    paths = write_query_tables(spark, triples, config)
    assert paths["nodes"].endswith("day=2026-09-12")


# ======================================================================
# snapshots/
# ======================================================================

def test_snapshots_pivots_quotes_wide(written):
    rows = {row["uri"]: row for row in written["snapshots"]}
    assert set(rows) == {QUOTE, QUOTE_2}
    assert rows[QUOTE]["market_quotes_underlyingSymbol"] == "MSFT"
    assert rows[QUOTE]["market_quotes_strikePrice"] == 100.5


def test_every_snapshot_row_is_a_quote(written):
    """The table is one shape -- a quote, 45 columns wide, sorted by ticker.
    A market hub node pivoted in here adds a column null on every quote: on
    2026-09-17 eight EquitySector rows put a relationConfidence column on
    10,174,755 of them.
    """
    assert written["snapshots"]
    assert all(
        row["node_type"].startswith("market_quotes_")
        for row in written["snapshots"]
    )
    assert not [
        column
        for row in written["snapshots"] for column in row
        if column.startswith("market_enrichment_")
    ]


def test_a_snapshot_missing_a_property_gets_a_null_not_a_dropped_row(written):
    """A quote with no strike is still a quote. Dropping the row would lose a
    snapshot; the null says the property was not stated."""
    second = next(
        row for row in written["snapshots"] if row["uri"] == QUOTE_2
    )
    assert second["market_quotes_strikePrice"] is None
    assert second["market_quotes_underlyingSymbol"] == "AAPL"


def test_a_property_whose_name_carries_a_dot_still_becomes_a_column(written):
    """F.col("a.b") reads a dot as a struct field. Nothing stops a vocabulary
    from putting one in a local name, and the whole wide table is named from
    the data."""
    row = next(r for r in written["snapshots"] if r["uri"] == QUOTE)
    assert row["market_quotes_greeks.delta"] == 0.42


def test_a_numeric_property_is_a_number_and_a_symbol_is_not(written):
    """Typed off the same majority rule the feature extractor classifies
    predicates by, so `strikePrice > 100` is answerable for every row rather
    than for whichever ones happened to parse."""
    row = next(r for r in written["snapshots"] if r["uri"] == QUOTE)
    assert isinstance(row["market_quotes_strikePrice"], float)
    assert isinstance(row["market_quotes_underlyingSymbol"], str)


# Three of the five read as finite numbers, which clears the majority rule:
# the column used to be a double, so 17275R102 and 46120E602 came out null
# and 037833100 lost its leading zero (#456).
CUSIPS = ["037833100", "594918104", "023135106", "46120E602", "17275R102"]


def test_a_cusip_stays_a_string_exactly_as_written(spark, tmp_path):
    """A CUSIP is an ID, and its text is what joins a stock to the 13F
    holdings that name it, letters and leading zeros included."""
    stock = str(MARKET_QUOTES.EquitySnapshot)
    cusip = str(MARKET_QUOTES.cusip)
    rows = TRIPLES + [
        row
        for i, value in enumerate(CUSIPS)
        for row in (
            (f"https://ex/quote/stock{i}", RDF_TYPE, stock),
            (f"https://ex/quote/stock{i}", cusip, value),
        )
    ]
    triples = spark.createDataFrame(
        rows, "subject string, predicate string, object string"
    )
    paths = write_query_tables(spark, triples, _config(tmp_path))
    snapshots = spark.read.parquet(paths["snapshots"])

    assert dict(snapshots.dtypes)["market_quotes_cusip"] == "string"
    written = {
        row["uri"]: row["market_quotes_cusip"]
        for row in snapshots.collect()
        if row["uri"].startswith("https://ex/quote/stock")
    }
    assert written == {
        f"https://ex/quote/stock{i}": value for i, value in enumerate(CUSIPS)
    }


def test_an_id_or_a_code_is_never_a_number_in_facts(spark, tmp_path):
    """is_numeric asks the feature extractor's question, so it makes the same
    exceptions: a CIK and a ZIP code are IDs and a form type is a code, names
    written in digits rather than amounts (#460). The text stays as written."""
    issuer = "https://ex/filings/issuer/1"
    owner = "https://ex/filings/owner/1"
    filing = "https://ex/filings/filing/1"
    listed = {
        (issuer, str(SEC_FILINGS.hasIssuerCik)): "0000320193",
        (owner, str(SEC_FILINGS.hasRptOwnerZipCode)): "06375",
        (filing, str(SEC_FILINGS.hasDocumentType)): "4",
    }
    rows = TRIPLES + [
        (issuer, RDF_TYPE, str(SEC_FILINGS.Issuer)),
        (owner, RDF_TYPE, str(SEC_FILINGS.ReportingOwner)),
        (filing, RDF_TYPE, str(SEC_FILINGS.SECFiling)),
    ] + [(subject, predicate, value) for (subject, predicate), value in listed.items()]
    triples = spark.createDataFrame(
        rows, "subject string, predicate string, object string"
    )
    paths = write_query_tables(spark, triples, _config(tmp_path))
    facts = {
        (row["uri"], row["predicate"]): row
        for row in spark.read.parquet(paths["facts"]).collect()
    }

    for key, value in listed.items():
        assert facts[key]["value"] == value
        assert facts[key]["is_numeric"] is False
    # A real amount on the same day still is one.
    assert facts[(INDEX_A, CPI_VALUE)]["is_numeric"] is True


def test_snapshots_are_sorted_by_the_underlying_ticker(spark, tmp_path):
    """Sorted partitions are what let Parquet prune row groups: a single-ticker
    filter wants 0.14% of a day, and unsorted every ticker is in every group."""
    triples = spark.createDataFrame(
        TRIPLES, "subject string, predicate string, object string"
    )
    paths = write_query_tables(spark, triples, _config(tmp_path))
    symbols = [
        row["market_quotes_underlyingSymbol"]
        for row in spark.read.parquet(paths["snapshots"]).collect()
    ]
    assert symbols == sorted(symbols)


def test_a_run_with_no_market_writes_no_snapshots(spark, tmp_path):
    """A no-market dataset is a legitimate configuration, not a failure."""
    triples = spark.createDataFrame(
        [t for t in TRIPLES if "quote" not in t[0]],
        "subject string, predicate string, object string",
    )
    paths = write_query_tables(spark, triples, _config(tmp_path))
    assert "snapshots" not in paths
    assert paths["facts"]


# ======================================================================
# market coverage
# ======================================================================
#
# How complete the day's market data was (#452). A partial day publishes like
# any other, so these counts are where it shows.

EQUITY_SNAPSHOT = str(MARKET_QUOTES.EquitySnapshot)
CAPTURE_TIME = str(MARKET_QUOTES.captureTime)
NINE_FORTY = "2026-10-16T13:40:40.100Z"
TEN = "2026-10-16T14:00:40.100Z"
# The company link the cross-source hub draws from a stock snapshot.
COMPANY_LINK = str(BLS_ENRICHMENT.refersToCompany)


def _snapshot(uri, kind, captured, underlying=None, symbol=None, company=None):
    """A snapshot's type and capture time, the underlying an option names, and
    a stock's symbol and the company it links to."""
    rows = [(uri, RDF_TYPE, kind), (uri, CAPTURE_TIME, captured)]
    if underlying is not None:
        rows.append((uri, UNDERLYING_SYMBOL, underlying))
    if symbol is not None:
        rows.append((uri, CONTRACT_SYMBOL, symbol))
    if company is not None:
        rows.append((uri, COMPANY_LINK, company))
    return rows


def _coverage(spark, rows, constituents=None):
    return market_coverage(
        spark.createDataFrame(
            rows, "subject string, predicate string, object string"
        ),
        constituents,
    )


def test_market_coverage_counts_each_snapshots_stocks_and_options(spark):
    """Per capture time: the stock rows, the distinct underlyings the options
    name, and the option rows. Two options on one stock are one stock with
    options. The day's three are the thinnest snapshot's, in time order."""
    rows = (
        _snapshot("s/msft/1", EQUITY_SNAPSHOT, NINE_FORTY)
        + _snapshot("s/aapl/1", EQUITY_SNAPSHOT, NINE_FORTY)
        + _snapshot("o/msft-c/1", OPTION_SNAPSHOT, NINE_FORTY, "MSFT")
        + _snapshot("o/msft-p/1", OPTION_SNAPSHOT, NINE_FORTY, "MSFT")
        + _snapshot("o/aapl-c/1", OPTION_SNAPSHOT, NINE_FORTY, "AAPL")
        # Ten o'clock lost AAPL's options, as 2026-10-16 lost 365 stocks'.
        + _snapshot("s/msft/2", EQUITY_SNAPSHOT, TEN)
        + _snapshot("s/aapl/2", EQUITY_SNAPSHOT, TEN)
        + _snapshot("o/msft-c/2", OPTION_SNAPSHOT, TEN, "MSFT")
    )

    assert _coverage(spark, rows, constituents=503) == {
        "constituents": 503,
        "snapshots": 2,
        "stocks": 2,
        "stocks_with_options": 1,
        "option_rows": 1,
        "stocks_without_company": [],
        "by_snapshot": [
            {"capture_time": NINE_FORTY, "stocks": 2,
             "stocks_with_options": 2, "option_rows": 3},
            {"capture_time": TEN, "stocks": 2,
             "stocks_with_options": 1, "option_rows": 1},
        ],
    }


def test_an_option_naming_no_underlying_counts_only_as_an_option_row(spark):
    rows = (
        _snapshot("s/msft/1", EQUITY_SNAPSHOT, NINE_FORTY)
        + _snapshot("o/msft-c/1", OPTION_SNAPSHOT, NINE_FORTY)
    )

    assert _coverage(spark, rows)["by_snapshot"] == [
        {"capture_time": NINE_FORTY, "stocks": 1,
         "stocks_with_options": 0, "option_rows": 1},
    ]


def test_market_coverage_counts_only_snapshots_with_a_capture_time(spark):
    """Every other node, market's hub nodes included, is not a snapshot, and
    a quote with no capture time belongs to no snapshot. TRIPLES' two quotes
    have none."""
    rows = TRIPLES + _snapshot("s/msft/1", EQUITY_SNAPSHOT, NINE_FORTY)

    assert _coverage(spark, rows)["by_snapshot"] == [
        {"capture_time": NINE_FORTY, "stocks": 1,
         "stocks_with_options": 0, "option_rows": 0},
    ]


def test_a_day_with_no_snapshots_counts_none(spark):
    rows = [t for t in TRIPLES if "quote" not in t[0]]

    assert _coverage(spark, rows) == {
        "constituents": None,
        "snapshots": 0,
        "stocks": 0,
        "stocks_with_options": 0,
        "option_rows": 0,
        "stocks_without_company": [],
        "by_snapshot": [],
    }


def test_market_coverage_names_the_stocks_that_reach_no_company(spark):
    """A stock is named when none of its snapshots links to a company, as
    BRK/B's and BF/B's did not while only the CSV's BRK.B and BF.B had a CIK.
    One linked snapshot is enough, and an option is not a stock. #461"""
    rows = (
        _snapshot("s/aapl/1", EQUITY_SNAPSHOT, NINE_FORTY, symbol="AAPL",
                  company="c/0000320193")
        + _snapshot("s/aapl/2", EQUITY_SNAPSHOT, TEN, symbol="AAPL")
        + _snapshot("s/brkb/1", EQUITY_SNAPSHOT, NINE_FORTY, symbol="BRK/B")
        + _snapshot("s/brkb/2", EQUITY_SNAPSHOT, TEN, symbol="BRK/B")
        + _snapshot("s/bfb/2", EQUITY_SNAPSHOT, TEN, symbol="BF/B")
        + _snapshot("o/brkb-c/1", OPTION_SNAPSHOT, NINE_FORTY, "BRK/B",
                    symbol="BRKB  261120C00500000")
    )

    assert _coverage(spark, rows)["stocks_without_company"] == ["BF/B", "BRK/B"]


def test_no_stock_is_named_when_every_one_reaches_a_company(spark):
    rows = (
        _snapshot("s/aapl/1", EQUITY_SNAPSHOT, NINE_FORTY, symbol="AAPL",
                  company="c/0000320193")
        + _snapshot("s/brkb/1", EQUITY_SNAPSHOT, NINE_FORTY, symbol="BRK/B",
                    company="c/0001067983")
    )

    assert _coverage(spark, rows)["stocks_without_company"] == []


# ======================================================================
# splits/
# ======================================================================

SPLITS_KEY = "year=2026/09.snappy.parquet"
# 00:02 and 23:59 Eastern either side of DAY beginning, in UTC.
FED = datetime(2026, 9, 12, 4, 2, tzinfo=timezone.utc)
STALE = datetime(2026, 9, 12, 3, 59, tzinfo=timezone.utc)
SPLITS_COLUMNS = [
    "ticker", "ratio", "shares_after", "shares_before", "split_date",
]


def _splits_paths(spark, tmp_path, rows, written=FED, bucket="b"):
    triples = spark.createDataFrame(
        TRIPLES, "subject string, predicate string, object string"
    )
    client = feed_client({SPLITS_KEY: (month_object(rows), written)})
    config = _config(tmp_path, stock_splits_bucket=bucket)
    return write_query_tables(spark, triples, config, s3_client=client), config


def test_a_days_splits_are_written_sorted_by_ticker(spark, tmp_path):
    paths, config = _splits_paths(spark, tmp_path, [
        ("msft", "2:1", "09/12/2026"),
        ("aapl", "4:1", "09/12/2026"),
        ("amdd", "1:10", "09/11/2026"),
    ])

    assert paths["splits"] == table_path(config.query_tables_path, "splits", DAY)
    table = spark.read.parquet(paths["splits"])
    assert table.columns == SPLITS_COLUMNS
    assert [row.asDict() for row in table.collect()] == [
        {"ticker": "AAPL", "ratio": "4:1", "shares_after": 4.0,
         "shares_before": 1.0, "split_date": date(2026, 9, 12)},
        {"ticker": "MSFT", "ratio": "2:1", "shares_after": 2.0,
         "shares_before": 1.0, "split_date": date(2026, 9, 12)},
    ]


def test_a_day_with_no_splits_writes_an_empty_partition(spark, tmp_path):
    """The feed ran and listed nothing for the day. The partition is written
    anyway: it is what says the feed was read."""
    paths, _ = _splits_paths(
        spark, tmp_path, [("amdd", "1:10", "09/11/2026")]
    )

    table = spark.read.parquet(paths["splits"])
    assert table.columns == SPLITS_COLUMNS
    assert table.count() == 0


@pytest.mark.parametrize("case", ["missing", "stale", "no bucket"])
def test_no_partition_when_the_feed_was_not_read(spark, tmp_path, case):
    triples = spark.createDataFrame(
        TRIPLES, "subject string, predicate string, object string"
    )
    objects = {
        "missing": {},
        "stale": {SPLITS_KEY: (month_object([("aph", "2:1", "09/12/2026")]), STALE)},
        "no bucket": {SPLITS_KEY: (month_object([("aph", "2:1", "09/12/2026")]), FED)},
    }[case]
    config = _config(
        tmp_path, stock_splits_bucket="" if case == "no bucket" else "b"
    )

    paths = write_query_tables(
        spark, triples, config, s3_client=feed_client(objects)
    )

    assert "splits" not in paths
    assert not os.path.exists(
        table_path(config.query_tables_path, "splits", DAY)
    )
    assert paths["nodes"], "the other tables are written all the same"


def test_reading_splits_changes_no_other_table(spark, tmp_path):
    with_splits, _ = _splits_paths(
        spark, tmp_path / "with", [("aph", "2:1", "09/12/2026")]
    )
    without, _ = _splits_paths(
        spark, tmp_path / "without", [("aph", "2:1", "09/12/2026")], bucket=""
    )

    assert set(with_splits) - set(without) == {"splits"}
    for table in ("nodes", "edges", "edge_types", "facts", "entities", "snapshots"):
        rows = [
            sorted(map(str, spark.read.parquet(paths[table]).collect()))
            for paths in (with_splits, without)
        ]
        assert rows[0] == rows[1], table


# ======================================================================
# The companyfacts snapshot's facts, and companyfacts/
# ======================================================================

FACTS_ID = identifier_namespace(str(SEC_COMPANYFACTS))
FILINGS_ID = identifier_namespace(str(SEC_FILINGS))
COMPANY_FACT = f"{FACTS_ID}Fact_0000320193_revenueQuarter_2026-06-27"
ISSUER = f"{FILINGS_ID}Issuer_0000320193"
FILING = f"{FILINGS_ID}0000320193-26-000071_Filing"

# The period spine around the fact, as enrichment builds it: the source day the
# fact's period ends on, the unified day that is sameAs it, and the month
# covering that. The month is there with or without the fact.
SEC_DAY = "https://ex/temporal/sec/2026-06-27"
NOAA_DAY = "https://ex/temporal/noaa/2026-06-27"
UNIFIED_DAY = "https://ex/unified/Day2026-06-27"
UNIFIED_JUNE = "https://ex/unified/June"

ISSUER_AND_MONTH = [
    (ISSUER, RDF_TYPE, str(SEC_FILINGS.Issuer)),
    (ISSUER, str(SEC_FILINGS.hasIssuerCik), "0000320193"),
    (UNIFIED_JUNE, RDF_TYPE, UNIFIED_MONTH_TYPE),
]
UNIFIED_DAY_ROWS = [
    (UNIFIED_DAY, RDF_TYPE, UNIFIED_DAY_TYPE),
    (UNIFIED_DAY, RDFS_LABEL, "2026-06-27"),
    (UNIFIED_JUNE, COVERS_DAY_PRED, UNIFIED_DAY),
]
SEC_DAY_ROWS = [
    (SEC_DAY, RDF_TYPE, SOURCE_DAY_TYPE),
    (SEC_DAY, RDFS_LABEL, "2026-06-27"),
    (UNIFIED_DAY, OWL_SAME_AS, SEC_DAY),
]
# The fact: a number, a code, a text value, and its edges to its issuer and to
# the day its period ends on.
COMPANY_FACT_TRIPLES = [
    (COMPANY_FACT, RDF_TYPE, str(SEC_COMPANYFACTS.CompanyFact)),
    (COMPANY_FACT, str(SEC_COMPANYFACTS.revenueQuarter), "94930000000.0"),
    (COMPANY_FACT, str(SEC_COMPANYFACTS.unit), "USD"),
    (COMPANY_FACT, RDFS_LABEL, "Apple revenue"),
    (COMPANY_FACT, str(SEC_COMPANYFACTS.aboutIssuer), ISSUER),
    (COMPANY_FACT, OBSERVED_IN_PERIOD_PRED, SEC_DAY),
]


def _store_triples(path):
    import pyoxigraph

    return {
        (str(q.subject.value), str(q.predicate.value), str(q.object.value))
        for q in pyoxigraph.Store.read_only(path).quads_for_pattern(None, None, None)
    }


def _written_with_and_without(spark, tmp_path, with_rows, without_rows):
    written = {}
    for name, rows in (("with", with_rows), ("without", without_rows)):
        triples = spark.createDataFrame(
            rows, "subject string, predicate string, object string"
        )
        written[name] = write_query_tables(
            spark, triples, _config(tmp_path / name)
        )
    return written


def _assert_the_same_tables(spark, written):
    assert set(written["with"]) == set(written["without"])
    for table in ("nodes", "edges", "edge_types", "facts", "entities", "snapshots"):
        rows = [
            sorted(map(str, spark.read.parquet(paths[table]).collect()))
            for paths in (written["with"], written["without"])
        ]
        assert rows[0] == rows[1], table
    assert _store_triples(written["with"]["graph"]) == _store_triples(
        written["without"]["graph"]
    )


def _uris(spark, written, table="nodes"):
    return {row["uri"] for row in spark.read.parquet(written["with"][table]).collect()}


def test_the_snapshots_facts_reach_no_table(spark, tmp_path):
    """The snapshot restates every company's latest numbers each day, so they
    would repeat in every day's tables. Written with a fact and the day only it
    was dated to, and without them, every table and the store come out the
    same: no node, edge, value or text of the fact's, and no day left with
    nothing pointing at it. The issuer stays."""
    written = _written_with_and_without(
        spark, tmp_path,
        TRIPLES + ISSUER_AND_MONTH + UNIFIED_DAY_ROWS + SEC_DAY_ROWS
        + COMPANY_FACT_TRIPLES,
        TRIPLES + ISSUER_AND_MONTH,
    )

    _assert_the_same_tables(spark, written)
    assert ISSUER in _uris(spark, written)


def test_a_day_a_filing_is_dated_to_stays(spark, tmp_path):
    """Only the fact's own edge to it goes."""
    filing = [
        (FILING, RDF_TYPE, str(SEC_FILINGS.SECFiling)),
        (FILING, OBSERVED_IN_PERIOD_PRED, SEC_DAY),
    ]
    day = ISSUER_AND_MONTH + UNIFIED_DAY_ROWS + SEC_DAY_ROWS + filing
    written = _written_with_and_without(
        spark, tmp_path, TRIPLES + day + COMPANY_FACT_TRIPLES, TRIPLES + day,
    )

    _assert_the_same_tables(spark, written)
    assert {SEC_DAY, UNIFIED_DAY} <= _uris(spark, written)


def test_a_unified_day_another_sources_day_is_sameas_stays(spark, tmp_path):
    """A weather alert on the same date keeps the unified day, and the SEC day
    only the fact was dated to still goes."""
    alert_day = [
        (NOAA_DAY, RDF_TYPE, SOURCE_DAY_TYPE),
        (UNIFIED_DAY, OWL_SAME_AS, NOAA_DAY),
        (ALERT, OBSERVED_IN_PERIOD_PRED, NOAA_DAY),
    ]
    written = _written_with_and_without(
        spark, tmp_path,
        TRIPLES + ISSUER_AND_MONTH + UNIFIED_DAY_ROWS + alert_day
        + SEC_DAY_ROWS + COMPANY_FACT_TRIPLES,
        TRIPLES + ISSUER_AND_MONTH + UNIFIED_DAY_ROWS + alert_day,
    )

    _assert_the_same_tables(spark, written)
    nodes = _uris(spark, written)
    assert UNIFIED_DAY in nodes
    assert SEC_DAY not in nodes


def test_leaving_a_day_out_moves_no_other_nodes_id(spark, tmp_path):
    """Ids are numbered within a type by URI, and stay as they were numbered
    over every node, as the .pt numbers them: the day after a left-out one
    keeps id 1."""
    earlier = "https://ex/temporal/sec/2026-03-28"
    rows = TRIPLES + ISSUER_AND_MONTH + [
        (earlier, RDF_TYPE, SOURCE_DAY_TYPE),
        (SEC_DAY, RDF_TYPE, SOURCE_DAY_TYPE),
        (FILING, RDF_TYPE, str(SEC_FILINGS.SECFiling)),
        (FILING, OBSERVED_IN_PERIOD_PRED, SEC_DAY),
        (COMPANY_FACT, RDF_TYPE, str(SEC_COMPANYFACTS.CompanyFact)),
        (COMPANY_FACT, OBSERVED_IN_PERIOD_PRED, earlier),
    ]
    triples = spark.createDataFrame(
        rows, "subject string, predicate string, object string"
    )
    paths = write_query_tables(spark, triples, _config(tmp_path))

    days = {
        row["uri"]: row["node_id"]
        for row in spark.read.parquet(paths["nodes"]).collect()
        if row["node_type"] == "temporal_SourceDay"
    }
    assert days == {SEC_DAY: 1}
    edges = [
        row.asDict() for row in spark.read.parquet(paths["edges"]).collect()
        if row["dst_type"] == "temporal_SourceDay"
    ]
    assert [(e["src_type"], e["dst_id"]) for e in edges] == [
        ("filings_SECFiling", 1)
    ]


HISTORY_PREFIX = "raw/source=sec/feed=companyfacts"
HISTORY_KEY = f"{HISTORY_PREFIX}/2026.snappy.parquet"
# 23:15 Eastern on DAY, when upstream writes, in UTC.
HISTORY_WRITTEN = datetime(2026, 9, 13, 3, 15, tzinfo=timezone.utc)
COMPANYFACTS_DTYPES = [
    ("cik", "string"), ("entity_name", "string"), ("taxonomy", "string"),
    ("concept", "string"), ("unit", "string"), ("period_start", "date"),
    ("period_end", "date"), ("value", "double"), ("fy", "int"),
    ("fp", "string"), ("form", "string"), ("accn", "string"),
    ("filed", "date"), ("status", "string"), ("first_filed", "date"),
    ("prior_value", "double"), ("property", "string"), ("length", "string"),
]


def _companyfacts_paths(spark, tmp_path, rows, written=HISTORY_WRITTEN, bucket="b"):
    triples = spark.createDataFrame(
        TRIPLES, "subject string, predicate string, object string"
    )
    client = feed_client({HISTORY_KEY: (history_object(rows), written)})
    config = _config(
        tmp_path,
        companyfacts_history_bucket=bucket,
        companyfacts_history_prefix=HISTORY_PREFIX,
    )
    return write_query_tables(spark, triples, config, s3_client=client), config


def test_a_days_company_facts_are_written_without_the_repeats(spark, tmp_path):
    paths, config = _companyfacts_paths(spark, tmp_path, [
        fact(filed=DAY, first_filed=DAY),
        fact(filed=DAY, first_filed="2026-07-31", status="repeated",
             period_start="2025-03-30", period_end="2025-06-28"),
        fact(filed="2026-09-11", first_filed="2026-09-11"),
    ])

    assert paths["companyfacts"] == table_path(
        config.query_tables_path, "companyfacts", DAY
    )
    table = spark.read.parquet(paths["companyfacts"])
    assert table.dtypes == COMPANYFACTS_DTYPES
    rows = [row.asDict() for row in table.collect()]
    assert len(rows) == 1
    assert rows[0]["filed"] == date(2026, 9, 12)
    assert (rows[0]["property"], rows[0]["length"], rows[0]["fy"]) == (
        "revenue", "quarter", 2026,
    )


def test_a_day_nothing_was_filed_writes_an_empty_companyfacts_partition(
    spark, tmp_path,
):
    paths, _ = _companyfacts_paths(
        spark, tmp_path, [fact(filed="2026-09-11", first_filed="2026-09-11")]
    )

    table = spark.read.parquet(paths["companyfacts"])
    assert table.dtypes == COMPANYFACTS_DTYPES
    assert table.count() == 0


@pytest.mark.parametrize("case", ["missing", "unreadable", "no bucket"])
def test_no_companyfacts_partition_when_the_history_was_not_read(
    spark, tmp_path, case,
):
    triples = spark.createDataFrame(
        TRIPLES, "subject string, predicate string, object string"
    )
    rows = [fact(filed=DAY, first_filed=DAY)]
    objects = {
        "missing": {},
        "unreadable": {HISTORY_KEY: (b"not parquet", HISTORY_WRITTEN)},
        "no bucket": {HISTORY_KEY: (history_object(rows), HISTORY_WRITTEN)},
    }[case]
    config = _config(
        tmp_path,
        companyfacts_history_bucket="" if case == "no bucket" else "b",
        companyfacts_history_prefix=HISTORY_PREFIX,
    )

    paths = write_query_tables(
        spark, triples, config, s3_client=feed_client(objects)
    )

    assert "companyfacts" not in paths
    assert not os.path.exists(
        table_path(config.query_tables_path, "companyfacts", DAY)
    )
    assert paths["nodes"], "the other tables are written all the same"


def test_reading_the_history_changes_no_other_table(spark, tmp_path):
    rows = [fact(filed=DAY, first_filed=DAY)]
    with_history, _ = _companyfacts_paths(spark, tmp_path / "with", rows)
    without, _ = _companyfacts_paths(spark, tmp_path / "without", rows, bucket="")

    assert set(with_history) - set(without) == {"companyfacts"}
    for table in ("nodes", "edges", "edge_types", "facts", "entities", "snapshots"):
        compared = [
            sorted(map(str, spark.read.parquet(paths[table]).collect()))
            for paths in (with_history, without)
        ]
        assert compared[0] == compared[1], table


# ======================================================================
# minute_quotes/
# ======================================================================

MINUTE_PREFIX = "minute-quotes"
MINUTE_FOLDER = f"{MINUTE_PREFIX}/year=2026/month=09/day=12/"
MINUTE_QUOTES_DTYPES = [
    ("ticker", "string"), ("capture_time", "string"), ("quote_time", "string"),
    ("trade_time", "string"), ("bid", "double"), ("ask", "double"),
    ("bid_size", "bigint"), ("ask_size", "bigint"), ("last", "double"),
    ("mark", "double"), ("open", "double"), ("high", "double"),
    ("low", "double"), ("prev_close", "double"), ("volume", "bigint"),
    ("net_change", "double"), ("net_percent_change", "double"),
]


def _minute_name(hh_mm):
    """The name of DAY's minute feed file for ``hh_mm``, UTC."""
    return file_name(f"2026-09-12T{hh_mm}:00Z")


def _minute_paths(spark, tmp_path, files, bucket="b"):
    """The tables written for DAY, with the minute feed's folder holding
    ``files``, {file name: body}."""
    triples = spark.createDataFrame(
        TRIPLES, "subject string, predicate string, object string"
    )
    client = folder_client(
        {f"{MINUTE_FOLDER}{name}": body for name, body in files.items()}
    )
    config = _config(
        tmp_path,
        minute_quotes_bucket=bucket,
        minute_quotes_prefix=MINUTE_PREFIX,
    )
    return write_query_tables(spark, triples, config, s3_client=client), config


def test_a_days_minute_quotes_are_one_row_per_stock_per_minute_sorted(
    spark, tmp_path,
):
    paths, config = _minute_paths(spark, tmp_path, {
        _minute_name("13:32"): minute_file([quote("MSFT"), quote("AAPL")]),
        _minute_name("13:31"): minute_file([quote("MSFT"), quote("AAPL")]),
    })

    assert paths["minute_quotes"] == table_path(
        config.query_tables_path, "minute_quotes", DAY
    )
    table = spark.read.parquet(paths["minute_quotes"])
    assert table.dtypes == MINUTE_QUOTES_DTYPES
    assert [(row["ticker"], row["capture_time"]) for row in table.collect()] == [
        ("AAPL", "2026-09-12T13:31:00.000Z"),
        ("AAPL", "2026-09-12T13:32:00.000Z"),
        ("MSFT", "2026-09-12T13:31:00.000Z"),
        ("MSFT", "2026-09-12T13:32:00.000Z"),
    ]
    first = table.first()
    assert (first["quote_time"], first["bid_size"], first["volume"]) == (
        "2026-10-28T13:30:59.123Z", 300, 1234567,
    )


def test_minute_quotes_are_written_in_row_groups_a_ticker_read_can_skip(
    spark, tmp_path, monkeypatch,
):
    """One file a day, cut into row groups by size. Sorted by ticker, each row
    group holds a run of tickers, and its min and max let a reader after one
    ticker skip the rest. The size is lowered here so a small day has several."""
    import glob

    import pyarrow.parquet as pq

    from spark_jobs.graph import tables

    monkeypatch.setattr(tables, "MINUTE_QUOTES_ROW_GROUP_BYTES", 4096)
    tickers = [f"T{n:02d}" for n in range(40)]
    paths, _ = _minute_paths(spark, tmp_path, {
        _minute_name(f"13:{minute}"): minute_file([quote(ticker) for ticker in tickers])
        for minute in range(31, 51)
    })

    (part,) = glob.glob(f"{paths['minute_quotes']}/*.parquet")
    metadata = pq.ParquetFile(part).metadata
    assert metadata.num_rows == 800
    assert metadata.num_row_groups > 1
    ranges = [
        (group.column(0).statistics.min, group.column(0).statistics.max)
        for group in (
            metadata.row_group(i) for i in range(metadata.num_row_groups)
        )
    ]
    assert all(low <= high for low, high in ranges)
    assert all(
        ranges[i][1] <= ranges[i + 1][0] for i in range(len(ranges) - 1)
    ), ranges


@pytest.mark.parametrize("case", ["no files", "unreadable", "no bucket"])
def test_no_minute_quotes_partition_when_the_feed_was_not_read(
    spark, tmp_path, case,
):
    files = {
        "no files": {},
        "unreadable": {_minute_name("13:31"): b"not parquet"},
        "no bucket": {_minute_name("13:31"): minute_file([quote()])},
    }[case]
    paths, config = _minute_paths(
        spark, tmp_path, files, bucket="" if case == "no bucket" else "b"
    )

    assert "minute_quotes" not in paths
    assert not os.path.exists(
        table_path(config.query_tables_path, "minute_quotes", DAY)
    )
    assert paths["nodes"], "the other tables are written all the same"


def test_reading_the_minute_feed_changes_no_other_table(spark, tmp_path):
    """No node, edge or triple comes from the feed, so every other table and
    the store are the same with it as without it."""
    files = {_minute_name("13:31"): minute_file([quote(), quote("MSFT")])}
    with_feed, _ = _minute_paths(spark, tmp_path / "with", files)
    without, _ = _minute_paths(spark, tmp_path / "without", files, bucket="")

    assert set(with_feed) - set(without) == {"minute_quotes"}
    for table in ("nodes", "edges", "edge_types", "facts", "entities", "snapshots"):
        compared = [
            sorted(map(str, spark.read.parquet(paths[table]).collect()))
            for paths in (with_feed, without)
        ]
        assert compared[0] == compared[1], table
    assert _store_triples(with_feed["graph"]) == _store_triples(without["graph"])


# ======================================================================
# housing/
# ======================================================================

HOUSING_PREFIX = "raw/housing"
HOUSING_DTYPES = [
    ("feed", "string"), ("zip_code", "string"), ("region_id", "string"),
    ("state", "string"), ("county", "string"), ("city", "string"),
    ("metro", "string"), ("period_end", "date"), ("value", "double"),
    ("first_stored", "date"), ("base_date", "date"),
]
# Spark's switches for moving pandas data as Arrow, and for falling back to
# rows when that fails. Written out rather than taken from tables.py, so a
# wrong name there fails here.
ARROW_SWITCHES = (
    "spark.sql.execution.arrow.pyspark.enabled",
    "spark.sql.execution.arrow.pyspark.fallback.enabled",
)
# Two feeds' files for DAY, the rows not in the table's order: a ZIP code
# outside any metro and with no city name, and a period stored twice.
HOUSING_FILES = {
    "rent": {"2026.snappy.parquet": year_file([
        observation(zip_code="02140", period_end="2026-08-31", value="2950",
                    first_stored="2026-09-10"),
        observation(zip_code="02139", period_end="2026-08-31", value="3100",
                    first_stored="2026-09-10", metro="", city=""),
        observation(zip_code="02139", period_end="2026-07-31", value="3075",
                    first_stored="2026-09-10"),
        observation(zip_code="02139", period_end="2026-07-31", value="3050",
                    first_stored="2026-08-12"),
    ])},
    "home_value_forecast": {"2026.snappy.parquet": year_file([
        forecast(zip_code="02139", period_end="2026-09-30", value="0.4",
                 base_date="2026-08-31", first_stored="2026-09-11"),
    ], FORECAST_COLUMNS)},
}


def _housing_paths(spark, tmp_path, feeds=HOUSING_FILES, named=True):
    """The tables written for DAY, with the housing feeds in ``feeds``, {feed:
    {file name: body}}, served from the stub's bucket. With ``named`` False no
    feed is named, as when env.sh names none."""
    triples = spark.createDataFrame(
        TRIPLES, "subject string, predicate string, object string"
    )
    objects = {}
    for feed, files in feeds.items():
        objects.update(feed_objects(f"{HOUSING_PREFIX}/feed={feed}", files))
    folders = [f"s3a://b/{HOUSING_PREFIX}/feed={feed}/" for feed in feeds]
    config = _config(
        tmp_path, housing_prefixes=",".join(folders) if named else "",
    )
    client = housing_client(objects)
    return write_query_tables(spark, triples, config, s3_client=client), config


def _housing_table(tmp_path):
    """read_housing's table of HOUSING_FILES, read from local folders."""
    folders = [
        write_feed(tmp_path / "feeds", feed, files)
        for feed, files in HOUSING_FILES.items()
    ]
    return read_housing(folders, DAY)


def _housing_rows(path):
    """The rows of the partition's one Parquet file, in the file's order."""
    import glob

    import pyarrow.parquet as pq

    (part,) = glob.glob(f"{path}/*.parquet")
    return pq.ParquetFile(part).read().to_pylist()


def _arrow_switches(spark):
    return {name: spark.conf.get(name, None) for name in ARROW_SWITCHES}


def _warnings(caplog):
    return [
        record.getMessage() for record in caplog.records
        if record.levelno == logging.WARNING
    ]


def test_a_days_housing_rows_are_one_file_sorted_as_the_reader_sorts_them(
    spark, tmp_path,
):
    paths, config = _housing_paths(spark, tmp_path)

    assert paths["housing"] == table_path(
        config.query_tables_path, "housing", DAY
    )
    assert spark.read.parquet(paths["housing"]).dtypes == HOUSING_DTYPES
    rows = _housing_rows(paths["housing"])
    assert [
        (row["feed"], row["zip_code"], row["period_end"], row["value"])
        for row in rows
    ] == [
        ("home_value_forecast", "02139", date(2026, 9, 30), 0.4),
        ("rent", "02139", date(2026, 7, 31), 3050.0),
        ("rent", "02139", date(2026, 8, 31), 3100.0),
        ("rent", "02140", date(2026, 8, 31), 2950.0),
    ]
    assert rows[0] == {
        "feed": "home_value_forecast", "zip_code": "02139",
        "region_id": "61000", "state": "MA", "county": "Middlesex County",
        "city": "Cambridge", "metro": "Boston-Cambridge-Newton, MA-NH",
        "period_end": date(2026, 9, 30), "value": 0.4,
        "first_stored": date(2026, 9, 11), "base_date": date(2026, 8, 31),
    }
    assert (rows[2]["metro"], rows[2]["city"], rows[2]["base_date"]) == (
        None, None, None,
    )


def test_housing_files_with_no_rows_write_an_empty_partition(spark, tmp_path):
    """The feeds were read and held no rows. The partition is written anyway:
    it is what says they were read."""
    paths, _ = _housing_paths(
        spark, tmp_path, {"rent": {"2026.snappy.parquet": year_file([])}}
    )

    table = spark.read.parquet(paths["housing"])
    assert table.dtypes == HOUSING_DTYPES
    assert table.count() == 0


@pytest.mark.parametrize("case", ["no feeds named", "no files", "unreadable"])
def test_no_housing_partition_when_no_feed_was_read(spark, tmp_path, case):
    feeds = {
        "no feeds named": HOUSING_FILES,
        "no files": {"rent": {"_last_modified.txt": b"2026-09-11"}},
        "unreadable": {"rent": {"2026.snappy.parquet": b"not parquet"}},
    }[case]
    paths, config = _housing_paths(
        spark, tmp_path, feeds, named=case != "no feeds named"
    )

    assert "housing" not in paths
    assert not os.path.exists(
        table_path(config.query_tables_path, "housing", DAY)
    )
    assert paths["nodes"], "the other tables are written all the same"


def test_reading_the_housing_feeds_changes_no_other_table(spark, tmp_path):
    """No node, edge or triple comes from the feeds, so every other table and
    the store are the same with them as without them."""
    with_feeds, _ = _housing_paths(spark, tmp_path / "with")
    without, _ = _housing_paths(spark, tmp_path / "without", named=False)

    assert set(with_feeds) ^ set(without) == {"housing"}
    for table in ("nodes", "edges", "edge_types", "facts", "entities", "snapshots"):
        compared = [
            sorted(map(str, spark.read.parquet(paths[table]).collect()))
            for paths in (with_feeds, without)
        ]
        assert compared[0] == compared[1], table
    assert _store_triples(with_feeds["graph"]) == _store_triples(without["graph"])


def test_housing_rows_in_several_pieces_move_as_arrow_with_their_nones(
    spark, tmp_path, caplog,
):
    """read_housing hands over its columns in several pieces: one per file,
    and more once a repeated period is dropped. Spark cannot move a column in
    more than one piece as Arrow, and its own fallback then sent pandas' NaN
    for a missing name as the text "NaN". Joined into one piece first, the
    rows move as Arrow, and a missing name stays none."""
    table = _housing_table(tmp_path)
    assert table["metro"].num_chunks > 1, "the case this test is about"

    with caplog.at_level(logging.WARNING, logger="build_graph"):
        path = write_housing(spark, table, str(tmp_path / "tables"), DAY)

    assert not [
        message for message in _warnings(caplog)
        if message.startswith("Could not move")
    ]
    rows = _housing_rows(path)
    assert rows == table.to_pylist()
    assert (rows[2]["metro"], rows[2]["city"]) == (None, None)
    names = ("region_id", "state", "county", "city", "metro")
    assert "NaN" not in {row[name] for row in rows for name in names}


@pytest.mark.filterwarnings("ignore:createDataFrame attempted Arrow optimization")
def test_housing_rows_go_as_rows_with_real_nones_when_arrow_fails(
    spark, tmp_path, caplog, monkeypatch,
):
    """Spark's own fallback is off for the call, so a failure on the Arrow
    route reaches the writer, which says so and sends the rows from the Arrow
    table, nones and all. Were the fallback on, Spark would send the pandas
    frame as rows instead, missing names as "NaN", and nothing would say so."""
    table = _housing_table(tmp_path)
    before = _arrow_switches(spark)

    def arrow_fails(*args, **kwargs):
        raise RuntimeError("no Arrow today")

    monkeypatch.setattr(spark, "_create_from_pandas_with_arrow", arrow_fails)
    with caplog.at_level(logging.WARNING, logger="build_graph"):
        path = write_housing(spark, table, str(tmp_path / "tables"), DAY)

    assert _warnings(caplog) == [
        f"Could not move {table.num_rows} rows into Spark as Arrow "
        "(RuntimeError: no Arrow today); moving them as rows instead"
    ]
    rows = _housing_rows(path)
    assert rows == table.to_pylist()
    assert (rows[2]["metro"], rows[2]["city"]) == (None, None)
    assert _arrow_switches(spark) == before


@pytest.mark.parametrize("before", [
    {},
    {ARROW_SWITCHES[0]: "false", ARROW_SWITCHES[1]: "true"},
    {ARROW_SWITCHES[0]: "false"},
], ids=["both unset", "both set", "one set"])
def test_writing_housing_leaves_sparks_arrow_switches_as_they_were(
    spark, tmp_path, before,
):
    """The writer turns Arrow on and Spark's fallback off for its one call.
    The rest of the job runs with them as they were, set or unset."""
    saved = _arrow_switches(spark)
    try:
        for name in ARROW_SWITCHES:
            if name in before:
                spark.conf.set(name, before[name])
            else:
                spark.conf.unset(name)

        write_housing(
            spark, _housing_table(tmp_path), str(tmp_path / "tables"), DAY
        )

        assert _arrow_switches(spark) == {
            name: before.get(name) for name in ARROW_SWITCHES
        }
    finally:
        for name, value in saved.items():
            if value is None:
                spark.conf.unset(name)
            else:
                spark.conf.set(name, value)


# A cluster's scheduler will not send an executor a task bigger than
# spark.rpc.message.maxSize, 128 MB by default. The local[*] session the tests
# above share never sends a task anywhere, so it cannot see this. local-cluster
# runs a master, a worker and an executor of its own, as the nightly's cluster
# does, here with the cap cut to 1 MB so a small table shows what a full day
# would do.
_CLUSTER_WRITE = """
import sys

import pyarrow.parquet as pq
from pyspark.sql import SparkSession

from spark_jobs.graph.tables import write_housing

source, root, day = sys.argv[1:4]
spark = (
    SparkSession.builder.master("local-cluster[1,2,1024]")
    .config("spark.rpc.message.maxSize", "1")
    .config("spark.default.parallelism", "16")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
try:
    print(write_housing(spark, pq.read_table(source), root, day))
finally:
    spark.stop()
"""


def test_a_days_housing_rows_never_travel_in_one_task(tmp_path):
    """Handed to Spark, the rows sit in slices on the driver. Gathered into
    one partition there, every slice went to the one task that wrote the
    file: 60,000 rows made a task of 11.4 MB, so a December day's 2.87
    million would be far past the cap. Shuffled first, each slice travels in
    a task of its own, and the file still holds the rows in the reader's
    order."""
    import pyarrow.parquet as pq

    # 1,667 ZIP codes with twelve months each, one row in seven in no metro.
    rows = [
        observation(
            zip_code=f"{index // 12:05d}",
            period_end=f"2026-{index % 12 + 1:02d}-28",
            value=str(index),
            metro="" if index % 7 == 0 else "Boston-Cambridge-Newton, MA-NH",
        )
        for index in range(20_000)
    ]
    folder = write_feed(tmp_path / "feeds", "rent", {
        "2026.snappy.parquet": year_file(rows),
    })
    table = read_housing([folder], DAY)
    source = tmp_path / "table.parquet"
    pq.write_table(table, source)

    conf = tmp_path / "conf"
    conf.mkdir()
    env = {name: value for name, value in os.environ.items() if name != "SPARK_HOME"}
    # An empty conf dir, as bin/run_tests.sh uses: the box's own Spark conf
    # would bring the GPU plugin into a session that has no GPU to give it.
    env["SPARK_CONF_DIR"] = str(conf)
    env["PYTHONPATH"] = os.pathsep.join(
        filter(None, [str(REPO_ROOT), env.get("PYTHONPATH")])
    )
    done = subprocess.run(
        [sys.executable, "-c", _CLUSTER_WRITE, str(source),
         str(tmp_path / "tables"), DAY],
        cwd=REPO_ROOT, env=env, capture_output=True, text=True, timeout=300,
    )

    # The traceback's head says why; Spark's own lines come before it, and the
    # JVM's stack after.
    assert done.returncode == 0, done.stderr[max(done.stderr.find("Traceback"), 0):][:3000]
    path = done.stdout.strip().splitlines()[-1]
    assert _housing_rows(path) == table.to_pylist()


# ======================================================================
# graph/
# ======================================================================

def test_the_store_holds_the_non_snapshot_triples(store):
    rows = list(store.quads_for_pattern(None, None, None))
    subjects = {str(quad.subject.value) for quad in rows}
    assert INDEX_A in subjects
    assert ALERT in subjects


def test_a_snapshot_never_enters_the_store(store):
    """At the measured byte rate quotes would be roughly 58 GB a day against
    194 MB for everything else, and they are numbers, not a graph."""
    subjects = {
        str(quad.subject.value)
        for quad in store.quads_for_pattern(None, None, None)
    }
    assert QUOTE not in subjects
    assert QUOTE_2 not in subjects


def test_the_store_holds_markets_route_to_the_economic_sectors(store):
    """``EquitySector relatedToEconomicSector EconomicSector`` is how market
    reaches the economic sectors, and a multi-hop question about that route is
    what the store is for. It was in ``edges/`` and not in the store, because
    the filter excluded every market subject rather than every snapshot.
    """
    route = list(store.quads_for_pattern(None, None, None))
    triples = {
        (str(q.subject.value), str(q.predicate.value), str(q.object.value))
        for q in route
    }
    assert (SECTOR, RELATED_TO_ECONOMIC_SECTOR, ECON_SECTOR) in triples
    assert (SECTOR, RELATION_CONFIDENCE, "strong") in triples


def test_a_two_hop_traversal_answers_from_the_store(store):
    """The shape the store exists for, and the one edges/ answers badly: a
    self-join carrying a same-day guard, versus one query."""
    import pyoxigraph

    answer = list(store.query(
        "SELECT ?measurement WHERE {{ "
        "<{alert}> <{affects}> ?region . "
        "?measurement <{has_region}> ?region "
        "}}".format(
            alert=ALERT, affects=AFFECTS_REGION, has_region=HAS_REGION
        )
    ))
    assert [str(row["measurement"].value) for row in answer] == [INDEX_A]
    assert isinstance(answer[0]["measurement"], pyoxigraph.NamedNode)


# ======================================================================
# A namespace no source registers
# ======================================================================

LINKS = "http://nonexistent.invalid/links"  # in no registered namespace


def test_a_relation_from_an_unregistered_namespace_stops_the_tables(spark, tmp_path):
    """Checked before edges/ is written, so no table carries an unknown_
    relation, and the message says which namespace to register."""
    triples = spark.createDataFrame(
        TRIPLES + [(INDEX_A, LINKS, INDEX_B)],
        "subject string, predicate string, object string",
    )
    config = _config(tmp_path)

    with pytest.raises(
        ValueError, match=r"unknown_links.*http://nonexistent\.invalid/"
    ):
        write_query_tables(spark, triples, config)

    root = config.query_tables_path
    assert os.path.exists(table_path(root, "nodes", DAY)), "control: nodes/ is written first"
    assert not os.path.exists(table_path(root, "edges", DAY))


def test_pyg_config_allows_it_in_the_tables_as_in_the_graph(spark, tmp_path):
    triples = spark.createDataFrame(
        TRIPLES + [(INDEX_A, LINKS, INDEX_B)],
        "subject string, predicate string, object string",
    )
    config = _config(
        tmp_path, pyg_config='{"allow_unregistered_namespaces": true}'
    )
    paths = write_query_tables(spark, triples, config)

    relations = {
        row["relation"]
        for row in spark.read.parquet(paths["edge_types"]).collect()
    }
    assert "unknown_links" in relations


# ======================================================================
# The rate feeds: in every table, and out of the .pt (#481)
# ======================================================================

REPO_ROOT = Path(__file__).resolve().parents[1]
RATE_FIXTURES = REPO_ROOT / "tests" / "fixtures" / "e2e" / "turtle_parquet" / "rates"
RUN_ENV_EXAMPLE = REPO_ROOT / "bin" / "profiles" / "run-env.example.sh"
RATES_DAY = "2026-12-04"

RATE_PERCENT = str(RATES_COMMON.ratePercent)
# The dates the feeds state as literals. None of them is the date a rate is
# for: that is in the URI of the period the observation links to.
RATE_DATE_PREDICATES = (
    str(RATES_COMMON.firstStored),  # the day upstream stored the row
    str(FDIC_RATES.releaseDate),
    str(NCUA_RATES.asOf),
)
# Each period link: its relation in edges/, the type of the period it points
# at, and the shape of the date at the end of that period's URI.
RATE_PERIOD_LINKS = {
    str(RATES_COMMON.forDay): (
        "rates_common_forDay", "rates_common_Day", r"\d{4}-\d{2}-\d{2}",
    ),
    str(RATES_COMMON.forMonth): (
        "rates_common_forMonth", "rates_common_Month", r"\d{4}-\d{2}",
    ),
    str(RATES_COMMON.forQuarter): (
        "rates_common_forQuarter", "rates_common_Quarter", r"\d{4}-Q[1-4]",
    ),
}
# One observation type per feed: the seven feeds.
RATE_OBSERVATION_TYPES = {
    "fed_rates_PrimeRateObservation",
    "fed_rates_ConsumerCreditRateObservation",
    "fdic_rates_NationalRateObservation",
    "nmdb_RateObservation",
    "apor_FixedRateObservation",
    "apor_AdjustableRateObservation",
    "ncua_rates_RateObservation",
}


def _scheduled_exclusions():
    """The node types the scheduled run leaves out of its .pt: the example
    env's PYG_EXCLUDE_NODE_TYPES, split on commas the way the notebook splits
    it."""
    found = re.search(
        r"^#? *export PYG_EXCLUDE_NODE_TYPES=(\S+)$",
        RUN_ENV_EXAMPLE.read_text(),
        re.MULTILINE,
    )
    assert found, f"{RUN_ENV_EXAMPLE.name} sets no PYG_EXCLUDE_NODE_TYPES"
    return [name.strip() for name in found.group(1).split(",") if name.strip()]


@pytest.fixture(scope="module")
def rate_run(spark, tmp_path_factory):
    """The seven rate fixtures read by the run's own loader, and the tables
    written from them under the scheduled run's exclusion list.

    The tables get the loaded triples rather than a run's enriched frame.
    tests/e2e/test_query_tables_e2e.py runs the whole pipeline over every
    fixture, the rates among them.
    """
    tmp_path = tmp_path_factory.mktemp("rate-tables")
    config = _config(
        tmp_path,
        source_paths=str(RATE_FIXTURES),
        turtle_column="triples",
        time_period=RATES_DAY[:7],
        source_data_day=RATES_DAY,
        pyg_config=json.dumps({"exclude_node_types": _scheduled_exclusions()}),
    )
    loaded, _count, _stats = load_source_triples(spark, config)
    frame = loaded.select("subject", "predicate", "object")
    paths = write_query_tables(spark, frame, config)
    return SimpleNamespace(
        config=config,
        frame=frame,
        triples=[(row.subject, row.predicate, row.object) for row in frame.collect()],
        tables={
            table: [row.asDict() for row in spark.read.parquet(path).collect()]
            for table, path in paths.items()
            if table != "graph"
        },
        graph=paths["graph"],
    )


def _rate_ids(rate_run):
    """uri -> (node_type, node_id), from nodes/."""
    return {
        row["uri"]: (row["node_type"], row["node_id"])
        for row in rate_run.tables["nodes"]
    }


def _rate_facts(rate_run):
    return {
        (row["uri"], row["predicate"]): row for row in rate_run.tables["facts"]
    }


def test_every_typed_rate_entity_is_in_nodes_under_a_rates_type(rate_run):
    """Named from the rates spec's namespaces, so no type reads unknown_ and
    none is another source's."""
    typed = {
        subject for subject, predicate, _obj in rate_run.triples
        if predicate == RDF_TYPE
    }
    assert set(_rate_ids(rate_run)) == typed

    node_types = {row["node_type"] for row in rate_run.tables["nodes"]}
    prefixes = tuple(f"{prefix}_" for _ns, prefix in RATES_SPEC.namespaces)
    assert RATE_OBSERVATION_TYPES <= node_types
    assert all(node_type.startswith(prefixes) for node_type in node_types), (
        sorted(node_types)
    )


def test_every_rate_is_in_facts_as_a_number(rate_run):
    """The rate itself, on every observation of all seven feeds."""
    facts = _rate_facts(rate_run)
    rates = [
        (subject, value) for subject, predicate, value in rate_run.triples
        if predicate == RATE_PERCENT
    ]
    assert rates, "the fixtures carry no rate"
    for subject, value in rates:
        row = facts[(subject, RATE_PERCENT)]
        assert row["value"] == value
        assert row["is_numeric"] is True
        assert row["predicate_name"] == "rates_common_ratePercent"
    assert {
        facts[(subject, RATE_PERCENT)]["node_type"] for subject, _value in rates
    } == RATE_OBSERVATION_TYPES


def test_the_rate_feeds_dates_are_in_facts_as_written(rate_run):
    """FDIC's release date, NCUA's as-of date, and the day upstream stored
    each row. Dates, so not numbers."""
    facts = _rate_facts(rate_run)
    dated = [
        (subject, predicate, value)
        for subject, predicate, value in rate_run.triples
        if predicate in RATE_DATE_PREDICATES
    ]
    assert {predicate for _s, predicate, _v in dated} == set(RATE_DATE_PREDICATES)
    for subject, predicate, value in dated:
        assert re.fullmatch(r"\d{4}-\d{2}-\d{2}", value), value
        row = facts[(subject, predicate)]
        assert row["value"] == value
        assert row["is_numeric"] is False


def test_the_date_a_rate_is_for_is_the_uri_of_its_period(rate_run):
    """No literal says which day, month or quarter a rate is for. The
    observation links to a period node and the period's URI ends in the date,
    so a reader gets it from edges/ joined to nodes/, and facts/ holds none
    of it. firstStored is no substitute: it is the day upstream stored the
    row, the same day on every row of the backfill.
    """
    ids = _rate_ids(rate_run)
    edges = {
        (row["src_type"], row["src_id"], row["relation"],
         row["dst_type"], row["dst_id"])
        for row in rate_run.tables["edges"]
    }
    links = [
        (subject, predicate, period)
        for subject, predicate, period in rate_run.triples
        if predicate in RATE_PERIOD_LINKS
    ]
    assert {predicate for _s, predicate, _p in links} == set(RATE_PERIOD_LINKS)

    for subject, predicate, period in links:
        relation, period_type, date_shape = RATE_PERIOD_LINKS[predicate]
        assert ids[period][0] == period_type
        assert (*ids[subject], relation, *ids[period]) in edges
        assert re.fullmatch(date_shape, period.rsplit("/", 1)[-1]), period

    periods = {period for _s, _p, period in links}
    assert not [
        row for row in rate_run.tables["facts"] if row["value"] in periods
    ]


def test_the_labelled_rate_nodes_are_in_entities(rate_run):
    """Products, mortgage markets, loan types and loan purposes carry a label.
    An observation carries only numbers, dates and links, so it is in nodes/
    and facts/ and not in entities/."""
    labelled = {
        subject for subject, predicate, _obj in rate_run.triples
        if predicate == RDFS_LABEL
    }
    text = {row["uri"]: row["text"] for row in rate_run.tables["entities"]}

    assert set(text) == labelled
    prime_rate = f"{IDENTIFIER_BASE}rates/common/product/prime_rate"
    assert text[prime_rate] == "rdfs_label: Prime rate"


def test_the_store_holds_the_rate_triples(rate_run):
    """Every rate and every period link, so a query over the store reaches
    the rates as one over the tables does."""
    import pyoxigraph

    store = pyoxigraph.Store.read_only(rate_run.graph)
    held = {
        (str(quad.subject.value), str(quad.predicate.value),
         str(quad.object.value))
        for quad in store.quads_for_pattern(None, None, None)
    }
    wanted = {
        triple for triple in rate_run.triples
        if triple[1] == RATE_PERCENT or triple[1] in RATE_PERIOD_LINKS
    }
    assert wanted
    assert wanted <= held


def test_the_scheduled_runs_exclusions_keep_every_rate_type_out_of_the_pt(
    spark, rate_run
):
    """The .pt's nodes come from the node mapper, built with the run's
    pyg_config (constructor.py). The scheduled run's list names every rate
    type, so none reaches the .pt. The tables build their own node table
    without the list, which is why nodes/ holds every rate type all the same.

    Regenerated fixtures carrying a type upstream has added fail here, rather
    than as a new class in a nightly's .pt.
    """
    rate_types = {row["node_type"] for row in rate_run.tables["nodes"]}
    missing = rate_types - set(_scheduled_exclusions())
    assert not missing, (
        f"PYG_EXCLUDE_NODE_TYPES in {RUN_ENV_EXAMPLE.name} leaves out "
        f"{sorted(missing)}"
    )

    # A type the list does not name, so the mapper has something to keep.
    control = spark.createDataFrame(
        [(INDEX_A, RDF_TYPE, CPI_INDEX)],
        "subject string, predicate string, object string",
    )
    _node_ids, counts = NodeMapper(
        spark, rate_run.config.pyg_config
    ).build_node_id_table(rate_run.frame.unionByName(control))

    assert counts == {"cpi_Index": 1}
