"""The query tables, from a real run over the committed fixtures.

The unit tests build the tables from a handful of hand-written triples, which
proves the shapes and not much else. What only a real run can show is that the
tables agree with the graph the same run built: ``nodes/`` holds the nodes
``graph_schema.json`` counted, and ``edges/`` holds the edges it counted. Those
two numbers come from separate code -- the tables resolve edges themselves
because ``EdgeMapper`` imports torch and goes on to build tensors -- so they are
the check that keeps the two implementations saying the same thing.

The fixture paths carry no ``day=`` partition, so these runs state
``--source_data_day``. That is the same path an operator takes when rebuilding a
day from an archive laid out some other way.

The shared run also reads the housing feeds' fixtures, which no triple comes
from, so the checks below hold with a feed table written beside the rest.

Marked ``e2e``: heavy, excluded from the fast suite, run with ``-m e2e``.
"""

import json
from contextlib import contextmanager
from pathlib import Path

import pytest

from spark_jobs.graph.tables import table_path
from spark_jobs.pyg_builder.metadata_writer import derive_metadata_prefix

pytestmark = pytest.mark.e2e

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "e2e"
TURTLE_PARQUET = FIXTURES / "turtle_parquet"
HOUSING = FIXTURES / "housing"

DAY = "2099-01-02"
TABLES = ("nodes", "edges", "edge_types", "facts", "entities", "snapshots")

# The RAPIDS Parquet reader could not decompress these zstd tables on the GPU
# ("unable to perform decompression", RAPIDS 25.02), whichever writer made the
# file. The job never reads its tables back, so these checks read them the way a
# reader outside the job does: with the GPU reader off. A CPU run ignores it.
_GPU_PARQUET_READ = "spark.rapids.sql.format.parquet.read.enabled"


def _source_paths():
    dirs = sorted({str(p.parent) for p in TURTLE_PARQUET.rglob("*.parquet")})
    assert dirs, f"no turtle-parquet fixtures under {TURTLE_PARQUET}"
    return ",".join(dirs)


def _housing_folders():
    """One folder per housing feed, as --housing_prefixes takes them."""
    folders = sorted(str(path) for path in HOUSING.glob("feed=*"))
    assert folders, f"no housing fixtures under {HOUSING}"
    return ",".join(folders)


def _config(tmp_path, **overrides):
    from spark_jobs.graph.config import JobConfig

    args = {
        "mode": "full",
        "source_format": "turtle_parquet",
        "turtle_column": "triples",
        "time_period": "2099-01",
        "parquet_partitions": "2",
        "local_work_dir": str(tmp_path),
        "source_paths": _source_paths(),
        "source_data_day": DAY,
    }
    args.update({key: str(value) for key, value in overrides.items()})
    return JobConfig(args)


def _schema(config):
    prefix = Path(derive_metadata_prefix(config.pyg_output_path))
    return json.loads((prefix / "graph_schema.json").read_text())


@contextmanager
def _gpu_parquet_reader_off(spark):
    previous = spark.conf.get(_GPU_PARQUET_READ, None)
    spark.conf.set(_GPU_PARQUET_READ, "false")
    try:
        yield
    finally:
        if previous is None:
            spark.conf.unset(_GPU_PARQUET_READ)
        else:
            spark.conf.set(_GPU_PARQUET_READ, previous)


def _rows(spark, config, table):
    """One table's rows, collected here: the setting only reaches a read that
    runs while it is set."""
    with _gpu_parquet_reader_off(spark):
        return spark.read.parquet(
            table_path(config.query_tables_path, table, DAY)
        ).collect()


def _count(spark, config, table):
    with _gpu_parquet_reader_off(spark):
        return spark.read.parquet(
            table_path(config.query_tables_path, table, DAY)
        ).count()


@pytest.fixture(scope="module")
def run(spark, tmp_path_factory):
    """One real full-pipeline run, shared by the assertions below, with the
    housing feeds' fixtures as its housing folders."""
    from spark_jobs.build_graph import execute_full_pipeline

    tmp_path = tmp_path_factory.mktemp("query-tables-e2e")
    config = _config(tmp_path, housing_prefixes=_housing_folders())
    result = execute_full_pipeline(config, spark, s3_client=None)
    return config, result


def test_a_default_run_writes_every_table_and_the_store(run):
    config, result = run

    for table in TABLES:
        assert Path(table_path(config.query_tables_path, table, DAY)).is_dir(), (
            f"{table}/ was not written"
        )
    assert Path(table_path(config.query_tables_path, "graph", DAY)).is_dir()

    # And the run reports them, so the manifest and index can name them.
    assert set(result["query_tables"]) >= set(TABLES) | {"graph"}


def test_housing_holds_the_rows_the_reader_read_for_the_day(spark, run):
    """Read on the driver from the feeds' folders and written beside the other
    tables, in the reader's order. The day is in 2099, so each feed reads its
    newest file, the forecast its 2027 one."""
    from spark_jobs.graph.housing import read_housing

    config, result = run
    assert result["query_tables"]["housing"] == table_path(
        config.query_tables_path, "housing", DAY
    )
    expected = read_housing(config.housing_prefixes, DAY).to_pylist()
    assert {row["feed"] for row in expected} == {
        path.name[len("feed="):] for path in HOUSING.glob("feed=*")
    }
    assert [row.asDict() for row in _rows(spark, config, "housing")] == expected


def test_the_graph_schema_names_the_day_its_tables_are_under(run):
    """A .pt and its day's tables join on this, by plain equality."""
    config, _ = run
    assert _schema(config)["build_metadata"]["day"] == DAY


def test_nodes_holds_the_nodes_the_graph_schema_counted(spark, run):
    config, _ = run
    assert (
        _count(spark, config, "nodes")
        == _schema(config)["summary"]["total_nodes"]
    )


def test_edges_holds_the_edges_the_graph_schema_counted(spark, run):
    """The two resolve edges through separate code. This is what keeps them
    from drifting -- a predicate excluded in one and not the other shows up
    here as a mismatch rather than as a silently thinner published graph."""
    config, _ = run
    schema = _schema(config)
    counted = sum(
        entry["count"] for entry in schema["edge_types"].values()
    )

    assert _count(spark, config, "edges") == counted
    assert counted == schema["summary"]["total_edges"]


def test_the_graph_schema_counts_the_snapshots_the_tables_hold(spark, run):
    """market_coverage is counted off the enriched triples and snapshots/ is
    pivoted from the same rows, so the two must agree snapshot by snapshot.
    #452"""
    config, _ = run
    coverage = _schema(config)["build_metadata"]["market_coverage"]

    counted = {}
    for row in _rows(spark, config, "snapshots"):
        quote = row.asDict()
        snapshot = counted.setdefault(
            quote["market_quotes_captureTime"],
            {"stocks": 0, "underlyings": set(), "option_rows": 0},
        )
        if quote["node_type"] == "market_quotes_EquitySnapshot":
            snapshot["stocks"] += 1
        elif quote["node_type"] == "market_quotes_OptionSnapshot":
            snapshot["option_rows"] += 1
            # The fixtures' options name no underlying, so the column may be absent.
            if quote.get("market_quotes_underlyingSymbol"):
                snapshot["underlyings"].add(quote["market_quotes_underlyingSymbol"])

    assert counted, "the fixtures carry no market snapshots to count"
    assert coverage["snapshots"] == len(counted)
    assert coverage["by_snapshot"] == [
        {"capture_time": captured, "stocks": c["stocks"],
         "stocks_with_options": len(c["underlyings"]),
         "option_rows": c["option_rows"]}
        for captured, c in sorted(counted.items())
    ]
    # No constituents CSV is configured for the fixtures.
    assert coverage["constituents"] is None


def test_the_stocks_without_a_company_are_the_ones_edges_leaves_unlinked(spark, run):
    """market_coverage names them off the enriched triples, and edges/ holds
    the company links themselves, so the two must agree. #461"""
    config, _ = run
    coverage = _schema(config)["build_metadata"]["market_coverage"]
    stock = "market_quotes_EquitySnapshot"

    symbols = {
        row["uri"]: row["market_quotes_symbol"]
        for row in _rows(spark, config, "snapshots")
        if row["node_type"] == stock
    }
    uris = {
        row["node_id"]: row["uri"]
        for row in _rows(spark, config, "nodes")
        if row["node_type"] == stock
    }
    linked = {
        symbols.get(uris.get(row["src_id"]))
        for row in _rows(spark, config, "edges")
        if row["src_type"] == stock
        and row["relation"] == "bls_enrichment_refersToCompany"
    } - {None}

    assert symbols, "the fixtures carry no stock snapshots"
    assert coverage["stocks_without_company"] == sorted(
        set(symbols.values()) - linked
    )


def test_edge_types_describes_every_edge_type_the_schema_names(spark, run):
    config, _ = run
    schema = _schema(config)

    published = {
        (row["src_type"], row["relation"], row["dst_type"]): row
        for row in _rows(spark, config, "edge_types")
    }
    described = {
        (entry["src_type"], entry["relation"], entry["dst_type"]): entry
        for entry in schema["edge_types"].values()
    }

    assert set(published) == set(described)
    for key, entry in described.items():
        assert published[key]["count"] == entry["count"], key
        assert published[key]["origin"] == entry["origin"], key
        assert published[key]["predicate_uri"] == entry["predicate_uri"], key


def test_the_store_holds_no_snapshot(spark, run):
    """No market SNAPSHOT, which is what "market never enters the store" means.

    Market terms do appear, and that is not the same thing: the vocabulary
    statements -- the derived subClassOf hierarchy, the observed domains and
    ranges, the provenance markers -- have predicate and class URIs as their
    subjects rather than entities, so they are in no node table and belong to
    no source's data. They are the store's schema, and they stay.

    Market's hub NODES appear too, and that is deliberate as well. The sector
    and moneyness nodes are a handful of hubs linking market to the rest of the
    graph -- 14 of them against 10.2M quotes on 2026-09-17 -- and a route
    through a hub is the kind of question the store exists to answer. Only the
    quotes are excluded, on their volume and their shape.
    """
    import pyoxigraph

    config, _ = run
    store = pyoxigraph.Store.read_only(
        table_path(config.query_tables_path, "graph", DAY)
    )

    subjects = {
        quad.subject.value
        for quad in store.quads_for_pattern(None, None, None)
    }
    assert subjects, "the store is empty"

    nodes = _rows(spark, config, "nodes")
    snapshots = {
        row["uri"] for row in nodes
        if row["node_type"].startswith("market_quotes_")
    }
    assert snapshots, "the fixtures carry no snapshot to exclude"
    assert snapshots.isdisjoint(subjects)

    hubs = {
        row["uri"] for row in nodes
        if row["node_type"].startswith("market_enrichment_")
    }
    assert hubs, "the fixtures carry no market hub node to keep"
    assert hubs & subjects, (
        "every market hub node was excluded from the store -- the filter is "
        "reading 'market' again rather than 'snapshot'"
    )


def test_the_flag_off_leaves_the_existing_artifact_set_unchanged(
    spark, tmp_path
):
    """Off, a run produces exactly what it produced before any of this existed
    -- no tables, no store, no failure."""
    from spark_jobs.build_graph import execute_full_pipeline

    config = _config(tmp_path, enable_query_tables="false")
    result = execute_full_pipeline(config, spark, s3_client=None)

    assert result["query_tables"] == {}
    assert not Path(config.query_tables_path).exists()
    assert Path(config.pyg_output_path).exists()
    assert (
        Path(derive_metadata_prefix(config.pyg_output_path))
        / "graph_schema.json"
    ).exists()


def test_a_node_filter_narrows_the_graph_and_not_the_tables(spark, tmp_path):
    """A run may build its .pt over a subset and still has to publish every
    source. Weather is the standing example: it earns little in a model and
    answers real questions in a table."""
    from spark_jobs.build_graph import execute_full_pipeline

    everything = _config(tmp_path / "all")
    execute_full_pipeline(everything, spark, s3_client=None)
    weather_types = {
        row["node_type"]
        for row in _rows(spark, everything, "nodes")
        if row["node_type"].startswith(("weather_", "alert_", "cap_"))
    }
    assert weather_types, "the fixtures carry no weather nodes to exclude"

    kept = sorted(
        node_type
        for node_type in _schema(everything)["node_types"]
        if node_type not in weather_types
    )
    narrowed = _config(
        tmp_path / "narrowed",
        pyg_config=json.dumps({"node_types": kept}),
    )
    execute_full_pipeline(narrowed, spark, s3_client=None)

    assert weather_types.isdisjoint(_schema(narrowed)["node_types"])
    published = {
        row["node_type"]
        for row in _rows(spark, narrowed, "nodes")
    }
    assert weather_types <= published, (
        "a node filter reached the tables; they must cover every source the "
        "run read, whatever the .pt was built over"
    )
