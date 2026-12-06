"""
Unit tests for MetadataCollector and the metadata-writer helpers.

MetadataCollector produces the six JSON metadata files that ship alongside the
``.pt`` graph (graph_schema, feature_spec, normalization, encoding_config,
ontology_schema, slot_mapping). This is almost pure Python — no DataFrame work,
no SparkSession — so it is the cheapest place to pin down *content*: node/edge
counts, type names, feature-segment structure, and the ``.pt``-key → metadata
prefix derivation used by the archive path.

The e2e smoke only asserts these files exist and are non-empty; these tests
assert what is actually *in* them, so a wrong count, a dropped segment, or a
mis-derived prefix fails loudly here instead of shipping silently.

Pure Python: runs under ``pytest -m "not e2e"`` with no Spark fixture.
"""
import hashlib
import json
from datetime import datetime

import numpy as np
import pytest

from spark_jobs import sources
from spark_jobs.pyg_builder import feature_extractor, feature_trim
from spark_jobs.pyg_builder.feature_extractor import FeatureExtractor, VectorLayout
from spark_jobs.pyg_builder.feature_trim import trims_for
from spark_jobs.pyg_builder.edge_feature_extractor import (
    EdgeFeatureExtractor,
    EdgeVectorLayout,
)
from spark_jobs.pyg_builder.metadata_writer import (
    CHECKSUMS_FILE,
    LATEST_ALIAS_FILES,
    MetadataCollector,
    _round_floats,
    _sanitize_config,
    build_checksums,
    derive_metadata_prefix,
    derive_node_index_prefix,
    metadata_dir_name,
    stamp_build_finished,
    write_checksums_to_local,
    write_latest_alias,
    write_metadata_to_local,
    write_metadata_to_s3,
)
from spark_jobs.sources import rates
from spark_jobs.sources.spec import RELATION_CATEGORIES, SourceSpec
from spark_jobs.utils.namespaces import (
    CPI,
    MARKET_QUOTES,
    SEC_COMPANYFACTS,
    SEC_FILINGS,
    SOURCE_TEMPORAL,
)
from spark_jobs.utils.rdf_utils import (
    ONTOLOGY_BASE,
    ONTOLOGY_NAMESPACE_HASH_SEED,
    ONTOLOGY_NAMESPACE_INDICES,
)


# Real layouts so the segment arithmetic in _build_feature_spec is exercised
# against the exact same to_dict() contract the constructor feeds it.
NODE_LAYOUT = VectorLayout(1024).to_dict()
EDGE_LAYOUT = EdgeVectorLayout(64).to_dict()

# The six files to_metadata_files() must always emit.
EXPECTED_FILES = {
    "graph_schema.json",
    "feature_spec.json",
    "normalization.json",
    "encoding_config.json",
    "ontology_schema.json",
    "slot_mapping.json",
}


def _fully_registered_collector(day=""):
    """
    A collector fed a known, self-consistent set of node/edge types, layouts,
    normalization stats, and the three registered sub-builder payloads.

    Two node types (measurement, entity) and two edge types (one with derived
    features, one without) — enough to exercise every summary counter.
    """
    collector = MetadataCollector(
        time_period="2099-01",
        vector_dim=1024,
        edge_vector_dim=64,
        edge_features_enabled=True,
        config={"source": "test", "api_key": "SECRET", "opt": None},
        day=day,
    )

    collector.register_node_types(
        node_counts={"Observation": 12, "Company": 5},
        node_type_uris={
            "Observation": "http://ex/Observation",
            "Company": "http://ex/Company",
        },
        node_type_categories={
            "Observation": "measurement",
            "Company": "entity",
        },
    )

    # Only Observation carries literal values -- Company is a pure entity type,
    # the taxonomy-node shape that makes has_features discriminating. Mirrors
    # the edge types below, where one has features and one does not.
    collector.register_node_literal_features(["Observation"])
    # Step 5's widths. Both full here; the 1.7 tests register a narrower one.
    collector.register_node_feature_widths({"Observation": 1024, "Company": 1024})

    collector.register_edge_types(
        edge_counts={
            ("Company", "reports", "Observation"): 30,
            ("Company", "sameAs", "Company"): 4,
        },
        edge_predicate_uris={
            "reports": "http://ex/reports",
            "sameAs": "http://ex/sameAs",
        },
        edge_origins={
            ("Company", "reports", "Observation"): "raw",
            ("Company", "sameAs", "Company"): "unification",
        },
        edge_feature_flags={"reports": True, "sameAs": False},
        edge_feature_dims={"reports": 64, "sameAs": 0},
    )

    collector.register_node_feature_layout(NODE_LAYOUT)
    collector.register_edge_feature_layout(EDGE_LAYOUT)

    collector.register_normalization_stats(
        stats=[
            {"predicate": "http://ex/value", "mu": 1.5, "sigma": 0.5,
             "count": 12},
            {"predicate": "http://ex/rank", "mu": 0.0, "sigma": 1.0,
             "count": 5},
        ],
        zero_variance_properties=["http://ex/rank"],
    )
    collector.register_edge_normalization_stats(
        {"(Company, reports, Observation)": [
            {"property": "delta", "mu": 2.0, "sigma": 1.0}]}
    )

    collector.register_encoding_config(
        {"version": "1.0", "algorithm": "murmur3", "hash_seed": 42}
    )
    collector.register_ontology_schema(
        {"version": "1.0", "classes": {"Observation": {"parent": "Thing"}}}
    )
    collector.register_slot_mapping(
        {"version": "1.0", "slots": {"http://ex/value": 640}}
    )
    collector.register_edge_feature_classification(
        categories={"reports": "temporal_numeric", "sameAs": "skip"},
        types_with_features=["(Company, reports, Observation)"],
        types_without_features=["(Company, sameAs, Company)"],
    )
    return collector


# ======================================================================
# to_metadata_files — the six-key envelope
# ======================================================================

def test_to_metadata_files_emits_exactly_six_named_files():
    files = _fully_registered_collector().to_metadata_files()
    assert set(files.keys()) == EXPECTED_FILES
    # Every file is a non-empty dict and JSON-serializable.
    for name, content in files.items():
        assert isinstance(content, dict) and content, name
        json.dumps(content, default=str)


# ======================================================================
# graph_schema.json — counts, type names, summary
# ======================================================================

def test_graph_schema_node_types():
    schema = _fully_registered_collector()._build_graph_schema()
    nodes = schema["node_types"]
    assert set(nodes) == {"Observation", "Company"}
    assert nodes["Observation"] == {
        # Assigned by sorted name: Company, then Observation.
        "index": 1,
        "count": 12,
        "source_type_uri": "http://ex/Observation",
        "category": "measurement",
        "has_features": True,
        "stored_dim": 1024,
    }
    assert nodes["Company"]["index"] == 0
    assert nodes["Company"]["category"] == "entity"
    # Company registered no literal features, so the flag distinguishes it.
    assert nodes["Company"]["has_features"] is False


def test_graph_schema_edge_types_keyed_and_detailed():
    schema = _fully_registered_collector()._build_graph_schema()
    edges = schema["edge_types"]
    assert set(edges) == {
        "(Company, reports, Observation)",
        "(Company, sameAs, Company)",
    }
    reports = edges["(Company, reports, Observation)"]
    assert reports == {
        "src_type": "Company",
        "relation": "reports",
        "dst_type": "Observation",
        "count": 30,
        "predicate_uri": "http://ex/reports",
        "origin": "raw",
        "has_features": True,
        "feature_dim": 64,
        "relation_group": "reports",
        # Endpoint indices point into node_types, so a consumer embedding
        # endpoint type does not have to re-derive the vocabulary.
        "src_type_index": 0,
        "dst_type_index": 1,
    }


def test_graph_schema_summary_counts():
    schema = _fully_registered_collector()._build_graph_schema()
    summary = schema["summary"]
    assert summary["total_node_types"] == 2
    assert summary["total_edge_types"] == 2
    assert summary["total_nodes"] == 17          # 12 + 5
    assert summary["total_edges"] == 34          # 30 + 4
    # 1 of 2, not 2 of 2: the counter follows the per-type has_features flag,
    # so it can differ from total_node_types. Through schema 1.0 it was derived
    # from `count > 0` and was therefore always equal to it.
    assert summary["node_types_with_literal_features"] == 1
    assert summary["edge_types_with_features"] == 1
    assert summary["edge_types_without_features"] == 1


def test_graph_schema_build_metadata_and_config_sanitized():
    schema = _fully_registered_collector()._build_graph_schema()
    meta = schema["build_metadata"]
    assert meta["time_period"] == "2099-01"
    assert "build_timestamp" in meta
    # Config is passed through _sanitize_config (None survives, stays JSON-safe).
    cfg = meta["pipeline_config"]
    assert cfg["source"] == "test"
    assert cfg["opt"] is None
    json.dumps(schema, default=str)


def test_graph_schema_records_dataset_and_sources():
    """The graph names what it was built from, by label."""
    c = MetadataCollector(
        "2099-01", 1024, 64, True, {},
        dataset="all-sources", sources=["market", "bls", "sec"],
    )
    meta = c._build_graph_schema()["build_metadata"]
    assert meta["dataset"] == "all-sources"
    # Sorted, so two builds over the same sources compare equal whatever order
    # the paths were passed in.
    assert meta["sources"] == ["bls", "market", "sec"]


def test_graph_schema_sources_absent_is_empty_not_guessed():
    """A build that was told nothing records nothing.

    Enriched output written before the dataset descriptor existed carries no
    source information, and every graph built from it lands here. Empty has to
    stay distinguishable from a real answer -- a consumer that saw a guess
    would have no way to know it was one.
    """
    meta = MetadataCollector(
        "2099-01", 1024, 64, True, {}
    )._build_graph_schema()["build_metadata"]
    assert meta["dataset"] == ""
    assert meta["sources"] == []


def test_graph_schema_records_the_day_the_data_was_cut_from():
    """The day a .pt joins its day's query tables on, by plain equality."""
    meta = MetadataCollector(
        "2026-09", 1024, 64, True, {}, day="2026-09-24"
    )._build_graph_schema()["build_metadata"]
    assert meta["day"] == "2026-09-24"
    # The month is a different date, and stays what it was.
    assert meta["time_period"] == "2026-09"


def test_graph_schema_day_absent_is_empty_not_guessed():
    """A build given no day records "", present rather than absent.

    Absent would read as "a build before 1.5". Nothing fills it in from the
    clock either: a run takes today less a lag, or any day it is given, so when
    a build ran does not say which day it holds.
    """
    meta = MetadataCollector(
        "2099-01", 1024, 64, True, {}
    )._build_graph_schema()["build_metadata"]
    assert "day" in meta
    assert meta["day"] == ""


def _collector_reading_four_sources(config=None, node_type_uris=None):
    """A collector told it read all four sources, whatever its node types say."""
    collector = MetadataCollector(
        "2099-01", 1024, 64, True, config or {},
        dataset="all-sources", sources=["bls", "market", "noaa", "sec"],
    )
    if node_type_uris is not None:
        collector.register_node_types(
            node_counts={name: 1 for name in node_type_uris},
            node_type_uris=node_type_uris,
        )
    return collector


def test_graph_schema_sources_in_graph_leaves_out_a_source_with_no_node_types():
    """The daily run's case: NOAA is read, and none of it reaches the .pt.

    `sources` is what the job opened; `sources_in_graph` is what the node types
    say landed. A consumer asking "is there weather in this graph" wants the
    second, and before 1.4 could only get it by joining `sources` against the
    exclusion list and knowing NOAA has exactly four node types.
    """
    meta = _collector_reading_four_sources(
        config={"exclude_node_types": ["weather_WeatherAlert", "cap_Area"]},
        node_type_uris={
            "cpi_ConsumerPriceIndex": f"{CPI}ConsumerPriceIndex",
            "market_quotes_OptionSnapshot": f"{MARKET_QUOTES}OptionSnapshot",
            "filings_Issuer": f"{SEC_FILINGS}Issuer",
        },
    )._build_graph_schema()["build_metadata"]

    assert meta["sources"] == ["bls", "market", "noaa", "sec"]
    assert meta["sources_in_graph"] == ["bls", "market", "sec"]


def test_graph_schema_sources_in_graph_ignores_the_shared_vocabularies():
    """Temporal, unified and OWL belong to no source, so they name none.

    A graph of nothing but shared types reports no sources rather than
    attributing them to whichever source happened to be read.
    """
    meta = _collector_reading_four_sources(
        node_type_uris={"temporal_SourceDay": f"{SOURCE_TEMPORAL}SourceDay"},
    )._build_graph_schema()["build_metadata"]

    assert meta["sources"] == ["bls", "market", "noaa", "sec"]
    assert meta["sources_in_graph"] == []


@pytest.mark.parametrize("with_facts", [True, False], ids=["facts", "no facts"])
def test_graph_schema_sources_in_graph_names_companyfacts_when_its_nodes_landed(
    with_facts,
):
    """An issuer alone is SEC's. A CompanyFact node also names the feed."""
    node_type_uris = {"filings_Issuer": f"{SEC_FILINGS}Issuer"}
    if with_facts:
        node_type_uris["companyfacts_CompanyFact"] = f"{SEC_COMPANYFACTS}CompanyFact"
    meta = _collector_reading_four_sources(
        node_type_uris=node_type_uris,
    )._build_graph_schema()["build_metadata"]

    assert meta["sources_in_graph"] == (
        ["sec", "sec-companyfacts"] if with_facts else ["sec"]
    )


def test_graph_schema_sources_in_graph_is_empty_before_node_types_are_registered():
    """No node types is no evidence, and no evidence is an empty list."""
    meta = _collector_reading_four_sources()._build_graph_schema()["build_metadata"]
    assert meta["sources_in_graph"] == []


def test_graph_schema_excluded_node_types_is_empty_rather_than_absent():
    """Absent meant two things: nothing excluded, or a build predating the key.

    pipeline_config still omits it, because that field echoes the config the job
    was handed. This one is the report, so it is always there.
    """
    schema = _collector_reading_four_sources()._build_graph_schema()
    assert schema["build_metadata"]["excluded_node_types"] == []
    assert "exclude_node_types" not in schema["build_metadata"]["pipeline_config"]


def test_graph_schema_excluded_node_types_is_sorted():
    """Two runs excluding the same types compare equal whatever order they came in."""
    meta = _collector_reading_four_sources(
        config={"exclude_node_types": ["weather_WeatherAlert", "cap_Area", "cap_Info"]},
    )._build_graph_schema()["build_metadata"]
    assert meta["excluded_node_types"] == [
        "cap_Area", "cap_Info", "weather_WeatherAlert",
    ]


def test_graph_schema_unregistered_literal_features_defaults_to_false():
    """A collector that never reached feature building reports False, not True.

    Was test_graph_schema_zero_count_node_has_no_features, back when
    has_features was `count > 0`. The flag no longer has anything to do with
    the count, so what matters now is the absent-information case: an unknown
    fact must not be published as a positive claim.
    """
    c = MetadataCollector("2099-01", 1024, 64, True, {})
    c.register_node_types(
        node_counts={"Empty": 0, "Populated": 7},
        node_type_uris={"Empty": "http://ex/Empty"},
    )
    nodes = c._build_graph_schema()["node_types"]

    assert nodes["Empty"]["has_features"] is False
    # And a non-zero count does NOT imply features -- the old bug exactly.
    assert nodes["Populated"]["count"] == 7
    assert nodes["Populated"]["has_features"] is False
    assert c._build_graph_schema()["summary"][
        "node_types_with_literal_features"
    ] == 0
    # Default category when none registered.
    assert nodes["Empty"]["category"] == "entity"


def test_graph_schema_literal_features_are_independent_of_node_count():
    """The regression guard: has_features must track features, not counts.

    Through schema 1.0 this field was `count > 0`, so every type with nodes
    claimed features and summary.node_types_with_literal_features was identical
    to total_node_types by construction (observed: 100 and 100 on a real
    build). Pins the two apart -- the type with FEWER nodes is the one with
    features here, so any reintroduction of a count-derived flag fails.
    """
    c = MetadataCollector("2099-01", 1024, 64, True, {})
    c.register_node_types(
        node_counts={"Taxonomy": 500, "Measurement": 3},
        node_type_uris={},
    )
    c.register_node_literal_features(["Measurement"])

    schema = c._build_graph_schema()
    nodes = schema["node_types"]
    assert nodes["Taxonomy"]["has_features"] is False
    assert nodes["Measurement"]["has_features"] is True
    assert schema["summary"]["node_types_with_literal_features"] == 1
    assert schema["summary"]["total_node_types"] == 2


def test_graph_schema_version_is_bumped_for_the_new_semantics():
    """1.1 signals the changed meaning of node-type has_features.

    A consumer reading 1.0 and 1.1 gets different values from the same field,
    so the version is the only way to tell the two apart.

    1.2 adds relation_groups and the index fields. Additive, but a consumer
    that ties weights needs to know whether the grouping is there at all --
    absent it must fall back to one weight matrix per edge type.

    1.3 adds build_metadata.dataset and build_metadata.sources. Also additive,
    and also load-bearing for a consumer: at 1.2 and below a graph cannot say
    what it was built from, so an empty sources list means "this build did not
    record it", not "no sources".

    1.4 adds build_metadata.sources_in_graph and .excluded_node_types. Additive
    again, and again load-bearing: at 1.3 `sources` is the read set, and a
    consumer taking it for what the .pt holds is wrong whenever a node type was
    filtered. The version is what tells it whether the honest answer is there.

    1.5 adds build_metadata.day. Additive: at 1.4 a consumer matching a .pt to
    its day's tables has only the month and the build time, and neither is the
    day the data was cut from. The version tells it whether to look for one.

    1.6 lets sources and sources_in_graph name a feed beside its source. No
    field changes, but a consumer matching names against the registered
    sources has to know a name may be a feed's.

    1.7 adds each node type's stored_dim and build_metadata.node_feature_dim.
    Additive: at 1.6 the only node width in the file is pipeline_config's
    vector_dim, which since #443 is not the width of the option type's x, 98%
    of the nightly's nodes. The version tells a consumer whether to read a
    type's width here or go to feature_spec.json for it.

    1.8 adds build_metadata.market_coverage. Additive: at 1.7 a day whose
    options covered a fraction of its stocks reads like one where the rest had
    none, and the version tells a consumer whether the counts are there to
    tell them apart.

    1.9 adds build_metadata.market_coverage.stocks_without_company. Additive:
    at 1.8 a stock whose ticker the company map could not resolve, as BRK/B's
    and BF/B's could not, shows nowhere, and the version tells a consumer
    whether an absent list means none or not measured.

    1.10 adds build_metadata.build_finished_timestamp. Additive: at 1.9 the
    only time in the file is build_timestamp, the start, and the version tells
    a consumer whether a finish was recorded. It is the first two-digit minor
    version, so it has to compare as 1.10 > 1.9 a part at a time, not as text.
    """
    version = _fully_registered_collector()._build_graph_schema()["version"]
    assert version == "1.10"
    assert tuple(int(part) for part in version.split(".")) > (1, 9)


# ======================================================================
# graph_schema.json — when the build finished (1.10)
# ======================================================================

def test_graph_schema_build_finished_timestamp_waits_for_the_stamp():
    """The files are built before the .pt is written, so the finish is not
    known yet. The key is there, after build_timestamp, holding None until
    save_final_artifacts stamps it."""
    meta = _fully_registered_collector()._build_graph_schema()["build_metadata"]
    keys = list(meta)

    assert meta["build_finished_timestamp"] is None
    assert keys.index("build_finished_timestamp") == keys.index("build_timestamp") + 1


def test_stamp_build_finished_records_a_finish_with_its_offset():
    """Written the way build_timestamp is, with its UTC offset, and never
    before it: the build cannot finish before it starts."""
    files = _fully_registered_collector().to_metadata_files()

    stamped = stamp_build_finished(files)

    meta = files["graph_schema.json"]["build_metadata"]
    assert meta["build_finished_timestamp"] == stamped
    finished = datetime.fromisoformat(stamped)
    assert finished.utcoffset() is not None
    assert finished.utcoffset().total_seconds() == 0
    assert finished >= datetime.fromisoformat(meta["build_timestamp"])


# ======================================================================
# graph_schema.json — each node type's width (1.7)
# ======================================================================

def test_graph_schema_stored_dim_is_the_width_registered_for_each_type():
    """A type registered narrower than vector_dim keeps its own width: the
    nightly's option type is 173 wide in a 1024 layout."""
    c = _fully_registered_collector()
    c.register_node_feature_widths({"Observation": 173, "Company": 1024})

    nodes = c._build_graph_schema()["node_types"]
    assert nodes["Observation"]["stored_dim"] == 173
    assert nodes["Company"]["stored_dim"] == 1024


def test_graph_schema_stored_dim_is_zero_when_no_width_was_registered():
    """Present, and 0, for a collector that never reached Step 5: an unknown
    width is not guessed as vector_dim, as has_features is not guessed True."""
    c = MetadataCollector("2099-01", 1024, 64, True, {})
    c.register_node_types(
        node_counts={"Empty": 0, "Populated": 7},
        node_type_uris={"Empty": "http://ex/Empty"},
    )
    c.register_node_feature_widths({"Populated": 1024})

    nodes = c._build_graph_schema()["node_types"]
    assert nodes["Empty"]["stored_dim"] == 0
    assert nodes["Populated"]["stored_dim"] == 1024
    assert all(
        entry["stored_dim"] == 0
        for entry in _collector_reading_four_sources(
            node_type_uris={"cpi_Index": f"{CPI}Index"},
        )._build_graph_schema()["node_types"].values()
    )


@pytest.mark.parametrize("vector_dim", [1024, 512])
def test_graph_schema_node_feature_dim_is_the_layouts_width(vector_dim):
    """feature_spec.json's total_dim, whatever a trimmed type stores."""
    c = MetadataCollector("2099-01", vector_dim, 64, True, {})
    c.register_node_types(node_counts={"A": 1}, node_type_uris={})
    c.register_node_feature_widths({"A": 173})

    meta = c._build_graph_schema()["build_metadata"]
    assert meta["node_feature_dim"] == vector_dim
    assert meta["node_feature_dim"] == c._build_feature_spec()["node_features"]["total_dim"]


def test_graph_schema_records_the_market_coverage_it_is_given():
    """As the enriched output's dataset.json recorded it, unchanged, the
    stocks that reached no company included (1.9). #452 #461"""
    coverage = {
        "constituents": 503,
        "snapshots": 2,
        "stocks": 503,
        "stocks_with_options": 138,
        "option_rows": 161232,
        "stocks_without_company": ["BF/B", "BRK/B"],
        "by_snapshot": [
            {"capture_time": "2026-10-16T13:40:40.100Z", "stocks": 503,
             "stocks_with_options": 138, "option_rows": 161232},
            {"capture_time": "2026-10-16T14:00:40.100Z", "stocks": 503,
             "stocks_with_options": 138, "option_rows": 161232},
        ],
    }
    c = MetadataCollector(
        "2026-10", 1024, 64, True, {}, market_coverage=coverage
    )

    meta = c._build_graph_schema()["build_metadata"]
    assert meta["market_coverage"] == coverage
    json.dumps(meta)


def test_graph_schema_market_coverage_absent_is_null_not_guessed():
    """A build given none records null, present rather than absent, as `day`
    is: absent would read as a build before 1.8. #452"""
    meta = MetadataCollector(
        "2099-01", 1024, 64, True, {}
    )._build_graph_schema()["build_metadata"]
    assert "market_coverage" in meta
    assert meta["market_coverage"] is None


# ======================================================================
# graph_schema.json — relation groups (weight tying)
# ======================================================================

def test_relation_groups_collapse_edge_types_sharing_a_relation():
    """The grouping a consumer builds one weight matrix per.

    A PyG edge type is (src, relation, dst) and a heterogeneous conv allocates
    one weight matrix per edge type, so a relation spanning many endpoint pairs
    multiplies out -- 69 relations became 770 edge types on the e2e fixtures.
    The .pt cannot collapse them (edge_index values are node IDs local to their
    node type), so the pipeline publishes which keys are the same relation
    instead.
    """
    c = _fully_registered_collector()
    c.register_edge_types(
        edge_counts={
            ("Company", "reports", "Observation"): 30,
            # Same relation, different source type -- the shape that explodes.
            ("Observation", "reports", "Observation"): 5,
            ("Company", "sameAs", "Company"): 3,
        },
        edge_predicate_uris={
            "reports": "http://ex/reports",
            "sameAs": "http://ex/sameAs",
        },
        edge_origins={
            ("Company", "reports", "Observation"): "raw",
            ("Observation", "reports", "Observation"): "raw",
            ("Company", "sameAs", "Company"): "unification",
        },
        edge_feature_flags={"reports": True, "sameAs": False},
        edge_feature_dims={"reports": 64, "sameAs": 0},
    )
    schema = c._build_graph_schema()
    groups = schema["relation_groups"]

    assert set(groups) == {"reports", "sameAs"}
    assert groups["reports"]["edge_types"] == [
        "(Company, reports, Observation)",
        "(Observation, reports, Observation)",
    ]
    assert groups["reports"]["edge_type_count"] == 2
    # Edge counts sum across the group.
    assert groups["reports"]["count"] == 35
    assert groups["reports"]["predicate_uri"] == "http://ex/reports"
    assert groups["reports"]["has_features"] is True
    assert groups["reports"]["feature_dim"] == 64
    assert groups["sameAs"]["has_features"] is False

    assert schema["summary"]["total_relation_groups"] == 2
    assert schema["summary"]["total_edge_types"] == 3


def test_every_edge_type_belongs_to_exactly_one_relation_group():
    """The grouping must partition the edge types, or a consumer drops some.

    A trainer iterates the groups to build its weight matrices, then looks each
    edge type up. An edge type in no group gets no weights; one in two groups
    gets its messages counted twice.
    """
    schema = _fully_registered_collector()._build_graph_schema()
    grouped = [
        key
        for group in schema["relation_groups"].values()
        for key in group["edge_types"]
    ]

    assert sorted(grouped) == sorted(schema["edge_types"])
    assert len(grouped) == len(set(grouped)), "an edge type is in two groups"


def test_endpoint_indices_resolve_against_the_node_type_table():
    """src/dst_type_index must address a real node type entry."""
    schema = _fully_registered_collector()._build_graph_schema()
    by_index = {
        entry["index"]: name
        for name, entry in schema["node_types"].items()
    }

    for key, entry in schema["edge_types"].items():
        assert by_index[entry["src_type_index"]] == entry["src_type"], key
        assert by_index[entry["dst_type_index"]] == entry["dst_type"], key


# ======================================================================
# feature_spec.json — segment structure
# ======================================================================

def test_feature_spec_node_segments_shape():
    spec = _fully_registered_collector()._build_feature_spec()
    node = spec["node_features"]
    assert node["total_dim"] == 1024
    segs = node["segments"]
    assert [s["name"] for s in segs] == [
        "ontology_structure", "property_schema", "literal_values",
    ]
    # First segment mirrors the VectorLayout(1024) boundaries exactly.
    seg1 = segs[0]
    assert seg1["start"] == NODE_LAYOUT["seg1_start"]
    assert seg1["dim"] == NODE_LAYOUT["seg1_total"]
    assert seg1["end"] == NODE_LAYOUT["seg1_start"] + NODE_LAYOUT["seg1_total"] - 1
    assert [ss["name"] for ss in seg1["sub_segments"]] == [
        "class_identity", "class_hierarchy", "ontology_source",
    ]


def test_feature_spec_node_segments_are_contiguous():
    spec = _fully_registered_collector()._build_feature_spec()
    subs = [
        ss
        for seg in spec["node_features"]["segments"]
        for ss in seg["sub_segments"]
    ]
    cursor = 0
    for ss in subs:
        assert ss["start"] == cursor
        assert ss["end"] == ss["start"] + ss["dim"] - 1
        cursor = ss["end"] + 1
    assert cursor == 1024


def test_feature_spec_sub_segments_default_to_claiming_features():
    # No status registered — every sub-segment claims features, so the e2e
    # vacuity guard checks them all rather than silently exempting any.
    spec = _fully_registered_collector()._build_feature_spec()
    subs = [s for seg in spec["node_features"]["segments"]
            for s in seg["sub_segments"]]
    assert subs, "node segments carry no sub-segments"
    assert all(s["populated"] is True for s in subs)
    assert all("empty_reason" not in s for s in subs)


def test_feature_spec_records_why_a_sub_segment_is_empty():
    c = _fully_registered_collector()
    c.register_sub_segment_status(
        {"class_hierarchy": "no rdfs:subClassOf in source data"}
    )
    subs = {s["name"]: s for seg in c._build_feature_spec()[
        "node_features"]["segments"] for s in seg["sub_segments"]}

    dead = subs["class_hierarchy"]
    assert dead["populated"] is False
    assert dead["empty_reason"] == "no rdfs:subClassOf in source data"
    # Its dims are still declared — the slice exists in the vector, it just
    # carries nothing. Reclaiming them is a layout change, not a spec edit.
    assert dead["dim"] > 0
    # Siblings are unaffected.
    assert subs["class_identity"]["populated"] is True


def test_feature_spec_edge_segments_present_when_enabled():
    spec = _fully_registered_collector()._build_feature_spec()
    edge = spec["edge_features"]
    assert edge["enabled"] is True
    assert edge["total_dim"] == 64
    assert [s["name"] for s in edge["segments"]] == [
        "temporal_signals", "numeric_contrast", "relational_context",
    ]
    assert edge["edge_types_with_features"] == [
        "(Company, reports, Observation)"]
    assert edge["edge_types_without_features"] == ["(Company, sameAs, Company)"]
    # "skip" categories are filtered out of derivation_methods.
    assert edge["derivation_methods"] == {"reports": "temporal_numeric"}


def test_feature_spec_edge_disabled_zeros_dim_and_drops_segments():
    c = _fully_registered_collector()
    c._edge_features_enabled = False
    edge = c._build_feature_spec()["edge_features"]
    assert edge["enabled"] is False
    assert edge["total_dim"] == 0
    assert edge["segments"] == []
    assert edge["derivation_methods"] == {}


# ======================================================================
# feature_spec.json — node types whose x keeps only some positions (#443)
# ======================================================================

OPTIONS = "market_quotes_OptionSnapshot"


def _options_spec():
    """The committed list, as the nightly's layout builds it."""
    return trims_for(VectorLayout(1024, class_identity_dim=192))[OPTIONS]


def _trimmed_entry(spec, violations=()):
    return {
        **spec.to_dict(),
        "check": {
            "rows_checked": 6,
            "positions_checked": spec.vector_dim - spec.width,
            "violations": list(violations),
        },
    }


def _full_x(spec, rows=6, seed=443):
    """An untrimmed x the list describes: random where kept, 0, a constant or
    a copy everywhere else."""
    rng = np.random.default_rng(seed)
    full = np.zeros((rows, spec.vector_dim), dtype=np.float32)
    full[:, list(spec.kept)] = rng.standard_normal(
        (rows, spec.width)
    ).astype(np.float32)
    for p, v in spec.constant.items():
        full[:, p] = v
    for p, twin in spec.copy_of.items():
        full[:, p] = full[:, twin]
    return full


def _rebuild(x, entry, total_dim):
    """A consumer's rebuild of the full vector, from x and feature_spec.json
    alone -- the recipe documentation/reference/outputs.md gives."""
    full = np.zeros((x.shape[0], total_dim), dtype=x.dtype)
    full[:, entry["kept_positions"]] = x
    for position, value in entry["constant_positions"]:
        full[:, position] = value
    for position, twin in entry["copied_positions"]:
        full[:, position] = full[:, twin]
    return full


def test_feature_spec_lists_no_trimmed_type_when_none_is_trimmed():
    spec = _fully_registered_collector()._build_feature_spec()
    assert spec["version"] == "1.1"
    assert spec["node_features"]["trimmed_node_types"] == {}


def test_feature_spec_lists_the_kept_positions_and_every_dropped_value():
    options = _options_spec()
    c = _fully_registered_collector()
    c.register_trimmed_node_types({OPTIONS: _trimmed_entry(options)})

    entry = c._build_feature_spec()["node_features"]["trimmed_node_types"][
        OPTIONS
    ]
    assert entry["stored_dim"] == 173
    assert entry["kept_positions"] == list(options.kept)
    dropped = (
        entry["zero_positions"]
        + [p for p, _ in entry["constant_positions"]]
        + [p for p, _ in entry["copied_positions"]]
    )
    assert len(dropped) == 851
    assert sorted(dropped + entry["kept_positions"]) == list(range(1024))
    assert [341, 278] in entry["copied_positions"]
    assert entry["check"]["violations"] == []


def test_rebuilding_from_x_and_feature_spec_gives_the_untrimmed_x():
    options = _options_spec()
    full = _full_x(options)
    x = full[:, list(options.kept)]

    c = _fully_registered_collector()
    c.register_trimmed_node_types({OPTIONS: _trimmed_entry(options)})
    # Through the bytes a consumer reads, not the dict in memory.
    spec = json.loads(json.dumps(c._build_feature_spec()))
    node = spec["node_features"]

    rebuilt = _rebuild(x, node["trimmed_node_types"][OPTIONS], node["total_dim"])
    np.testing.assert_array_equal(rebuilt, full)


def test_a_check_with_violations_reaches_feature_spec_as_recorded():
    options = _options_spec()
    broken = [{"position": 18, "expected": 1.0, "rows_affected": 2}]
    c = _fully_registered_collector()
    c.register_trimmed_node_types({OPTIONS: _trimmed_entry(options, broken)})
    entry = c._build_feature_spec()["node_features"]["trimmed_node_types"][
        OPTIONS
    ]
    assert entry["check"]["violations"] == broken


# ======================================================================
# normalization.json
# ======================================================================

def test_normalization_maps_stat_keys():
    norm = _fully_registered_collector()._build_normalization()
    assert norm["method"] == "z-score"
    node = norm["node_properties"]
    assert node["total_properties_normalized"] == 2
    assert node["zero_variance_properties"] == ["http://ex/rank"]
    # Internal (predicate/mu/sigma) → documented (predicate_uri/mean/std).
    assert node["per_property"][0] == {
        "predicate_uri": "http://ex/value",
        "mean": 1.5,
        "std": 0.5,
        "count": 12,
    }
    assert norm["edge_derived_features"] == {
        "(Company, reports, Observation)": [
            {"property": "delta", "mu": 2.0, "sigma": 1.0}]
    }


def test_normalization_empty_when_unregistered():
    norm = MetadataCollector("2099-01", 1024, 64, True, {})._build_normalization()
    assert norm["node_properties"]["total_properties_normalized"] == 0
    assert norm["node_properties"]["per_property"] == []
    assert norm["edge_derived_features"] == {}


# ======================================================================
# encoding_config / ontology_schema / slot_mapping — passthrough + fallback
# ======================================================================

def test_registered_sub_builders_pass_through():
    c = _fully_registered_collector()
    assert c._build_encoding_config()["hash_seed"] == 42
    assert c._build_ontology_schema()["classes"] == {
        "Observation": {"parent": "Thing"}}
    assert c._build_slot_mapping()["slots"] == {"http://ex/value": 640}


def test_sub_builders_fallback_when_unregistered():
    c = MetadataCollector("2099-01", 1024, 64, True, {})
    for content in (
        c._build_encoding_config(),
        c._build_ontology_schema(),
        c._build_slot_mapping(),
    ):
        assert content["version"] == "1.0"
        assert "not explicitly registered" in content["note"]


# ======================================================================
# derive_metadata_prefix — .pt key → metadata dir
# ======================================================================

@pytest.mark.parametrize("key,expected", [
    ("pyg/2099-01/hetero_data.pt", "pyg/2099-01/metadata/"),
    ("pyg/2024-12/hetero_data.pt", "pyg/2024-12/metadata/"),
    # Hive-partitioned parent: the helper splits the parent off the key rather
    # than parsing it, so the partition directories carry through untouched and
    # a period's artifacts stay together. This is what production keys look like.
    (
        "pyg/year=2024/month=12/hetero_data.pt",
        "pyg/year=2024/month=12/metadata/",
    ),
    (
        "pyg/year=2024/month=12/hetero_data_512d.pt",
        "pyg/year=2024/month=12/hetero_data_512d_metadata/",
    ),
    ("pyg/2099-01/hetero_data_512d.pt", "pyg/2099-01/hetero_data_512d_metadata/"),
    ("hetero_data.pt", "metadata/"),
    ("experiment_a.pt", "experiment_a_metadata/"),
    # No .pt extension: stem is still exactly "hetero_data" → "metadata/".
    ("pyg/2099-01/hetero_data", "pyg/2099-01/metadata/"),
    # A non-default stem without extension keeps the "{stem}_metadata/" form.
    ("pyg/2099-01/experiment_a", "pyg/2099-01/experiment_a_metadata/"),
])
def test_derive_metadata_prefix(key, expected):
    assert derive_metadata_prefix(key) == expected


@pytest.mark.parametrize("key,expected", [
    ("pyg/2099-01/hetero_data.pt", "pyg/2099-01/node_index/"),
    ("pyg/2099-01/hetero_data_512d.pt", "pyg/2099-01/hetero_data_512d_node_index/"),
    (
        "pyg/year=2024/month=12/hetero_data.pt",
        "pyg/year=2024/month=12/node_index/",
    ),
    ("hetero_data.pt", "node_index/"),
    ("experiment_a.pt", "experiment_a_node_index/"),
    ("pyg/2099-01/hetero_data", "pyg/2099-01/node_index/"),
])
def test_derive_node_index_prefix(key, expected):
    assert derive_node_index_prefix(key) == expected


def test_node_index_and_metadata_prefixes_are_siblings():
    """The identity map sits beside the metadata it belongs to, not inside it.

    Both share _derive_sibling_prefix, so experiment variants keep their
    artifacts separated the same way rather than colliding in one directory.
    """
    key = "pyg/2099-01/hetero_data_512d.pt"
    meta = derive_metadata_prefix(key)
    index = derive_node_index_prefix(key)

    assert meta.rsplit("/", 2)[0] == index.rsplit("/", 2)[0]
    assert meta != index
    assert not index.startswith(meta)


# ======================================================================
# _sanitize_config — secrets/None handling, JSON-serializable output
# ======================================================================

def test_sanitize_config_preserves_scalars_and_none():
    out = _sanitize_config({"s": "x", "i": 1, "f": 1.5, "b": True, "n": None})
    assert out == {"s": "x", "i": 1, "f": 1.5, "b": True, "n": None}


def test_sanitize_config_recurses_and_sorts_sets():
    out = _sanitize_config({
        "nested": {"deep": {"k": None}},
        "items": ["a", {"k": "v"}],
        "tags": {"z", "a", "m"},
    })
    assert out["nested"] == {"deep": {"k": None}}
    assert out["items"] == ["a", {"k": "v"}]
    assert out["tags"] == ["a", "m", "z"]          # set → sorted list


def test_sanitize_config_stringifies_non_serializable():
    class Weird:
        def __str__(self):
            return "weird-value"

    out = _sanitize_config({"obj": Weird()})
    assert out["obj"] == "weird-value"
    # Whole result must be JSON-serializable without a custom encoder.
    json.dumps(out)


# ======================================================================
# write_metadata_to_local — six files land on disk, round-trip as JSON
# ======================================================================

def test_write_metadata_to_local_writes_all_six(tmp_path):
    files = _fully_registered_collector().to_metadata_files()
    dest = tmp_path / "meta"
    write_metadata_to_local(files, str(dest))

    written = {p.name for p in dest.iterdir()}
    assert written == EXPECTED_FILES

    # Each file is non-empty and round-trips to the same content.
    for name, content in files.items():
        path = dest / name
        assert path.stat().st_size > 0
        assert json.loads(path.read_text()) == content


def test_write_metadata_to_local_creates_missing_dir(tmp_path):
    dest = tmp_path / "a" / "b" / "metadata"
    write_metadata_to_local({"graph_schema.json": {"version": "1.0"}}, str(dest))
    assert (dest / "graph_schema.json").exists()


# ======================================================================
# write_latest_alias — the fixed key a consumer can fetch without listing
# ======================================================================

def test_latest_alias_is_byte_identical_to_the_period_copy(tmp_path):
    """The alias must be the same bytes, not merely the same content.

    A consumer that caches on ETag or compares checksums against the period
    copy sees a spurious change if the two are serialized differently -- same
    JSON, different separators or key order is still a different object. Both
    paths therefore go through one serializer.
    """
    files = _fully_registered_collector().to_metadata_files()
    period = tmp_path / "year=2099" / "month=01" / "metadata"
    latest = tmp_path / "latest" / "metadata"

    write_metadata_to_local(files, str(period))
    write_latest_alias(files, str(latest))

    assert (latest / "graph_schema.json").read_bytes() == (
        period / "graph_schema.json"
    ).read_bytes()


def test_latest_alias_carries_only_the_consumer_facing_schema(tmp_path):
    """The alias is a pointer, not a mirror of the build.

    Copying all six would advertise `latest/` as a complete build, which it is
    not -- there is no .pt and no node index there.
    """
    files = _fully_registered_collector().to_metadata_files()
    latest = tmp_path / "latest" / "metadata"

    write_latest_alias(files, str(latest))

    assert {p.name for p in latest.iterdir()} == set(LATEST_ALIAS_FILES)


def test_latest_alias_carries_the_day(tmp_path):
    """The alias is the one schema a consumer can fetch without listing, so a
    consumer picking builds by day reads the day there."""
    files = _fully_registered_collector(day="2026-09-24").to_metadata_files()
    latest = tmp_path / "latest" / "metadata"

    write_latest_alias(files, str(latest))

    written = json.loads((latest / "graph_schema.json").read_text())
    assert written["build_metadata"]["day"] == "2026-09-24"


def test_latest_alias_carries_the_widths(tmp_path):
    """The one file the site reads tells it the option type is stored narrower."""
    collector = _fully_registered_collector()
    collector.register_node_feature_widths({"Observation": 173, "Company": 1024})
    latest = tmp_path / "latest" / "metadata"

    write_latest_alias(collector.to_metadata_files(), str(latest))

    written = json.loads((latest / "graph_schema.json").read_text())
    assert written["build_metadata"]["node_feature_dim"] == 1024
    assert {name: entry["stored_dim"] for name, entry in written["node_types"].items()} == {
        "Observation": 173, "Company": 1024,
    }


def test_latest_alias_overwrites_so_the_pointer_tracks_the_newest_build(
    tmp_path,
):
    """A rebuild replaces the alias rather than appending or erroring.

    This is the property the whole feature rests on: the fixed key must name
    the most recent build, so the second write has to win.
    """
    latest = tmp_path / "latest" / "metadata"

    write_latest_alias({"graph_schema.json": {"version": "1.0"}}, str(latest))
    write_latest_alias({"graph_schema.json": {"version": "1.2"}}, str(latest))

    written = json.loads((latest / "graph_schema.json").read_text())
    assert written == {"version": "1.2"}


def test_latest_alias_without_a_schema_is_a_noop_not_a_failure(tmp_path):
    """Partial metadata must not take down an otherwise good build.

    to_metadata_files() always emits all six, but write_latest_alias() is a
    public helper and a caller holding a subset is a legitimate state. The
    alias has no consumer yet in that case, which is not worth an exception.
    """
    latest = tmp_path / "latest" / "metadata"

    write_latest_alias({"feature_spec.json": {"version": "1.0"}}, str(latest))

    assert not latest.exists()


def test_latest_alias_uri_without_spark_raises_instead_of_localizing(
    tmp_path, monkeypatch
):
    """The alias inherits the scheme-aware write, so it fails loudly.

    Delegating to write_metadata_to_local() is what buys this. A hand-rolled
    open() here would reintroduce exactly the defect fs_utils exists to
    prevent -- logging a successful write while the bytes land in a junk
    ./s3a:/... tree on the driver.
    """
    monkeypatch.chdir(tmp_path)

    with pytest.raises(ValueError) as excinfo:
        write_latest_alias(
            {"graph_schema.json": {"version": "1.2"}},
            "s3a://bucket/pyg/latest/metadata",
            spark=None,
        )

    assert "s3a://bucket/pyg/latest/metadata" in str(excinfo.value)
    assert not (tmp_path / "s3a:").exists()


def test_latest_alias_prefix_separates_experiment_variants():
    """Two variants must not overwrite each other's alias.

    `latest/` collapses the period dimension, so if the variant dimension also
    collapsed, a 512d build and a default build would fight over one key and
    the pointer would name whichever ran last regardless of which graph the
    consumer wanted.
    """
    default = derive_metadata_prefix("pyg/latest/hetero_data.pt")
    variant = derive_metadata_prefix("pyg/latest/hetero_data_512d.pt")

    assert default == "pyg/latest/metadata/"
    assert variant == "pyg/latest/hetero_data_512d_metadata/"


# ======================================================================
# checksums.json — the integrity record beside the artifacts
# ======================================================================

class _FakeS3:
    """Captures put_object bodies so the mirror can be digested like a file."""

    def __init__(self):
        self.objects = {}

    def put_object(self, Bucket, Key, Body, **kwargs):
        self.objects[Key] = Body


def test_metadata_digest_is_over_the_exact_bytes_written(tmp_path):
    """Hash the buffer, not the dict.

    Digesting the dict would mean re-serializing to check it, and a
    re-serialization that drifted — different indent, different key order —
    would produce a record that is true of nothing on disk.
    """
    files = _fully_registered_collector().to_metadata_files()
    dest = tmp_path / "meta"

    records = write_metadata_to_local(files, str(dest))

    assert set(records) == EXPECTED_FILES
    for name, record in records.items():
        body = (dest / name).read_bytes()
        assert record["bytes"] == len(body)
        assert record["sha256"] == hashlib.sha256(body).hexdigest()


def test_metadata_digest_is_stable_across_repeated_serialization(tmp_path):
    """The same content must digest the same, or nothing downstream can compare."""
    files = _fully_registered_collector().to_metadata_files()

    first = write_metadata_to_local(files, str(tmp_path / "one"))
    second = write_metadata_to_local(files, str(tmp_path / "two"))

    assert first == second


def test_the_s3_mirror_digests_to_the_same_value_as_the_local_copy(tmp_path):
    """One serializer for both, so one digest describes both copies.

    Two json.dumps() call sites would let the mirror and the period copy drift
    into different bytes for the same content — same JSON, different object.
    """
    files = _fully_registered_collector().to_metadata_files()
    s3 = _FakeS3()

    local = write_metadata_to_local(files, str(tmp_path / "meta"))
    mirrored = write_metadata_to_s3(s3, files, "bucket", "pyg/2099-01/metadata/")

    assert local == mirrored
    for name, record in mirrored.items():
        body = s3.objects[f"pyg/2099-01/metadata/{name}"]
        assert record["sha256"] == hashlib.sha256(body).hexdigest()


def test_checksums_names_every_artifact_and_sorts_them():
    """Sorted, so a diff of two runs shows what changed rather than key order."""
    artifacts = {
        "metadata/graph_schema.json": {"bytes": 12, "sha256": "b"},
        "hetero_data.pt": {"bytes": 34, "sha256": "a"},
    }

    content = build_checksums(artifacts)

    assert content["algorithm"] == "sha256"
    assert list(content["artifacts"]) == [
        "hetero_data.pt", "metadata/graph_schema.json"
    ]
    assert content["artifacts"]["hetero_data.pt"] == {"bytes": 34, "sha256": "a"}
    # Parseable as a timestamp, not just a string that looks like one.
    assert datetime.fromisoformat(content["written"].replace("Z", "+00:00"))


def test_checksums_is_written_as_its_own_file_not_added_to_the_six(tmp_path):
    """It is an integrity record about bytes, not metadata derived from the graph.

    Keeping it out of to_metadata_files() is also what keeps the docs' split
    true: seven files per build, six of them schema-level and this one last.
    """
    dest = tmp_path / "meta"
    files = _fully_registered_collector().to_metadata_files()

    assert CHECKSUMS_FILE not in files

    write_metadata_to_local(files, str(dest))
    write_checksums_to_local({"hetero_data.pt": {"bytes": 1, "sha256": "x"}}, str(dest))

    assert {p.name for p in dest.iterdir()} == EXPECTED_FILES | {CHECKSUMS_FILE}


def test_checksums_writer_returns_what_it_wrote(tmp_path):
    """The caller puts the same block in the job manifest without rebuilding it."""
    dest = tmp_path / "meta"
    artifacts = {"hetero_data.pt": {"bytes": 7, "sha256": "abc"}}

    returned = write_checksums_to_local(artifacts, str(dest))

    assert json.loads((dest / CHECKSUMS_FILE).read_text()) == returned


def test_checksums_writer_refuses_a_uri_without_spark(tmp_path, monkeypatch):
    """It inherits the scheme-aware write, so it fails loudly.

    A record silently written to a junk ./s3a:/... tree on the driver is worse
    than none: the build reports success and the artifacts it describes have
    nothing beside them to check.
    """
    monkeypatch.chdir(tmp_path)

    with pytest.raises(ValueError):
        write_checksums_to_local(
            {"hetero_data.pt": {"bytes": 1, "sha256": "x"}},
            "s3a://bucket/pyg/year=2099/metadata/",
        )

    assert not (tmp_path / "s3a:").exists()


@pytest.mark.parametrize("key,expected", [
    ("pyg/year=2024/month=12/hetero_data.pt", "metadata"),
    ("pyg/year=2024/month=12/hetero_data_512d.pt", "hetero_data_512d_metadata"),
    ("hetero_data.pt", "metadata"),
])
def test_metadata_dir_name_is_the_prefix_paths_are_recorded_under(key, expected):
    """checksums.json names artifacts relative to the PERIOD root, not itself.

    So the metadata half of each path is the directory's own name, which is
    derived per variant — two variants in one period cannot collide.
    """
    assert metadata_dir_name(key) == expected


# ======================================================================
# Encoding contract digest (encoding_config.checksum)
# ======================================================================

def _encoding_config(**overrides):
    """A minimal but realistic merged node+edge encoding config."""
    config = {
        "version": "1.0",
        "hash_algorithm": "spark_murmur3",
        "node_features": {
            "total_dim": 1024,
            "class_identity": {"dim": 256, "seeds": [0, 7, 13, 31]},
        },
        "edge_features": {
            "total_dim": 32,
            "temporal_signals": {"time_delta_seed": 0},
        },
    }
    config.update(overrides)
    return config


def _digest_of(config):
    collector = MetadataCollector("2099-01", 1024, 32, True, {})
    collector.register_encoding_config(config)
    written = collector.to_metadata_files()["encoding_config.json"]
    return written["checksum"]["contract_digest"]


def test_encoding_digest_is_stable_for_identical_config():
    """Same contract in, same digest out — it must not depend on dict order."""
    assert _digest_of(_encoding_config()) == _digest_of(_encoding_config())


def test_encoding_digest_changes_when_a_seed_changes():
    """A different hash seed invalidates a trained model, so it must be detected.

    This is the case the old "checksum" could not see: it recorded only the
    total vector dimension, which is unchanged here.
    """
    baseline = _encoding_config()
    reseeded = _encoding_config()
    reseeded["node_features"]["class_identity"]["seeds"] = [1, 7, 13, 31]

    assert (
        baseline["node_features"]["total_dim"]
        == reseeded["node_features"]["total_dim"]
    ), "fixture must hold dimensions constant, or it proves nothing"
    assert _digest_of(baseline) != _digest_of(reseeded)


def test_encoding_digest_changes_when_a_layout_dim_changes():
    changed = _encoding_config()
    changed["node_features"]["class_identity"]["dim"] = 512
    assert _digest_of(_encoding_config()) != _digest_of(changed)


def test_encoding_digest_covers_the_edge_side_too():
    """Both halves are merged before hashing.

    The old per-extractor checksums collided on the same top-level key, so the
    shallow merge in constructor.py dropped the node one entirely.
    """
    changed = _encoding_config()
    changed["edge_features"]["temporal_signals"]["time_delta_seed"] = 99
    assert _digest_of(_encoding_config()) != _digest_of(changed)


def test_encoding_digest_ignores_a_previous_checksum_field():
    """Re-stamping a config that already carries a checksum is a no-op.

    The digest is computed over the contract with any existing checksum
    removed, so it does not hash its own previous output.
    """
    stamped = _encoding_config()
    stamped["checksum"] = {"algorithm": "sha256", "contract_digest": "stale"}
    assert _digest_of(stamped) == _digest_of(_encoding_config())


def _node_encoding_config(specs=None):
    """The node half of the encoding config a build records. No Spark needed."""
    return FeatureExtractor(None, {}, specs=specs).get_encoding_config()


def test_the_encoding_config_records_the_frozen_slots_and_the_seed():
    recorded = _node_encoding_config()["node_features"]["ontology_source"]
    assert recorded["frozen_indices"] == [
        [namespace, index] for namespace, index in ONTOLOGY_NAMESPACE_INDICES
    ]
    assert recorded["hash_seed"] == ONTOLOGY_NAMESPACE_HASH_SEED


def test_moving_a_frozen_namespace_changes_the_digest(monkeypatch):
    """Swapping two of the 26 moves two slots, which the digest exists to catch."""
    before = _digest_of(_node_encoding_config())
    (first, _), (second, _) = ONTOLOGY_NAMESPACE_INDICES[:2]
    monkeypatch.setattr(
        feature_extractor,
        "ONTOLOGY_NAMESPACE_INDICES",
        [(second, 0), (first, 1), *ONTOLOGY_NAMESPACE_INDICES[2:]],
    )
    assert _digest_of(_node_encoding_config()) != before


def test_the_registered_sources_do_not_change_the_digest():
    """A toy source adds a namespace and a registry without SEC lacks three.
    Neither moves a slot, so neither may read as another contract. (A run's
    pick never reaches the feature extractor at all.)"""
    toy_namespace = f"{ONTOLOGY_BASE}toy/"
    toy = SourceSpec(
        name="toy",
        path_fragments=("source=toy",),
        namespaces=((toy_namespace, "toy"),),
        enrichment_namespace=toy_namespace,
    )
    without_sec = tuple(s for s in sources.REGISTERED if s.name != "sec")

    today = _digest_of(_node_encoding_config())
    assert _digest_of(_node_encoding_config((*sources.REGISTERED, toy))) == today
    assert _digest_of(_node_encoding_config(without_sec)) == today


def test_registering_the_rate_feeds_does_not_change_the_digest():
    """The rates spec adds seven namespaces and no relation fragments (#481).

    None of the seven is among the 26 frozen slots, and the node half records
    the rule that places any other namespace, not where each one lands. The
    edge half records each category's relation fragments, the one part of it
    built from the registry. So the pt models trained before rates were
    registered still load.
    """
    assert rates.SPEC in sources.REGISTERED
    without_rates = tuple(s for s in sources.REGISTERED if s is not rates.SPEC)

    node = _node_encoding_config()
    frozen = {
        namespace
        for namespace, _index
        in node["node_features"]["ontology_source"]["frozen_indices"]
    }
    assert not frozen & {namespace for namespace, _prefix in rates.SPEC.namespaces}
    assert _digest_of(_node_encoding_config(without_rates)) == _digest_of(node)

    edge = EdgeFeatureExtractor(None, {}).get_encoding_config()
    assert edge["edge_features"]["classification_fragments"] == {
        category: list(sources.relation_fragments(category, without_rates))
        for category in RELATION_CATEGORIES
    }


# The nightly's layout: the one the trimmed list was measured on (#443).
NIGHTLY_FEATURES = {"feature_config": {"class_identity_dim": 192}}


def _nightly_encoding_config(**feature_config):
    config = {
        "feature_config": {**NIGHTLY_FEATURES["feature_config"], **feature_config}
    }
    return FeatureExtractor(None, config).get_encoding_config()


def test_the_encoding_config_carries_the_trimmed_list():
    recorded = _nightly_encoding_config()["node_features"]["trimmed_node_types"]
    assert recorded == {OPTIONS: _options_spec().to_dict()}


def test_trimming_changes_the_contract_digest():
    """A model sized to 173 columns must not load a 1024-wide option x."""
    trimmed = _nightly_encoding_config()
    untrimmed = _nightly_encoding_config(trim_node_features=False)
    assert "trimmed_node_types" not in untrimmed["node_features"]
    assert _digest_of(trimmed) != _digest_of(untrimmed)


def test_changing_the_list_changes_the_contract_digest(monkeypatch):
    before = _digest_of(_nightly_encoding_config())
    entry = feature_trim.TRIMMED_NODE_TYPES[OPTIONS]
    moved = dict(entry["constant"])
    del moved[18]                          # position 18 now reads as 0
    monkeypatch.setattr(feature_trim, "TRIMMED_NODE_TYPES", {
        OPTIONS: {**entry, "constant": moved},
    })
    assert _digest_of(_nightly_encoding_config()) != before


def test_a_layout_the_list_was_not_measured_on_keeps_todays_digest():
    """vector_dim 1024 at the default class_identity width trims nothing, so
    its contract is exactly what it was before trimming existed."""
    config = FeatureExtractor(None, {}).get_encoding_config()
    assert "trimmed_node_types" not in config["node_features"]


# ======================================================================
# Edge origin — raw vs pipeline-minted
# ======================================================================

def test_edge_origin_is_populated_not_unknown():
    """graph_schema.json must say where each edge came from.

    Every edge type used to report "unknown": the field was plumbed and
    documented but constructor.py never passed edge_origins. A consumer could
    not tell a reported fact from a link the enrichment pipeline inferred, which
    are worth very different trust to a model.
    """
    c = MetadataCollector("2099-01", 1024, 64, True, {})
    c.register_edge_types(
        edge_counts={
            ("Company", "reports", "Observation"): 3,
            ("Sector", "correlatesWith", "Sector"): 2,
        },
        edge_predicate_uris={
            "reports": "https://jefflevesque.com/ontology/bls/cpi/reports",
            "correlatesWith": (
                "https://jefflevesque.com/ontology/bls/enrichment/correlatesWith"
            ),
        },
        edge_origins={
            ("Company", "reports", "Observation"): "raw",
            ("Sector", "correlatesWith", "Sector"): "enrichment",
        },
    )
    edges = c._build_graph_schema()["edge_types"]

    origins = {v["relation"]: v["origin"] for v in edges.values()}
    assert origins == {"reports": "raw", "correlatesWith": "enrichment"}
    assert "unknown" not in origins.values()


def test_edge_origin_falls_back_to_unknown_when_not_supplied():
    """The fallback still exists — this pins that it is the ONLY way to get it.

    If a future caller forgets edge_origins, "unknown" reappears; that is the
    signal something regressed, not a normal value.
    """
    c = MetadataCollector("2099-01", 1024, 64, True, {})
    c.register_edge_types(
        edge_counts={("A", "rel", "B"): 1},
        edge_predicate_uris={"rel": "http://ex/rel"},
    )
    edges = c._build_graph_schema()["edge_types"]
    assert next(iter(edges.values()))["origin"] == "unknown"


def test_one_relation_keeps_a_separate_origin_per_endpoint_pair():
    """A relation's origin is per edge type, not shared across the name.

    edge_origins used to be keyed by relation name while the caller iterated
    (src, rel, dst), so a relation spanning several endpoint pairs kept only
    whichever origin was built last and every edge type published it. On the e2e
    fixtures that stamped 3 edge types (90 edges) `raw` for links the pipeline
    inferred -- jolts:hasIndustry leaving the minted bls_enrichment_RateMeasurement,
    overwritten by its 21 raw siblings. Presenting an inference as an observed
    fact is the mislabelling the origin field exists to prevent, so the two
    endpoint pairs below must survive as different origins.
    """
    c = MetadataCollector("2099-01", 1024, 64, True, {})
    c.register_edge_types(
        edge_counts={
            ("jolts_HiresLevel", "hasIndustry", "jolts_Industry"): 30,
            ("bls_enrichment_RateMeasurement", "hasIndustry", "jolts_Industry"): 30,
        },
        edge_predicate_uris={"hasIndustry": "https://www.bls.gov/jolts/hasIndustry"},
        edge_origins={
            ("jolts_HiresLevel", "hasIndustry", "jolts_Industry"): "raw",
            ("bls_enrichment_RateMeasurement", "hasIndustry", "jolts_Industry"):
                "enrichment",
        },
    )
    schema = c._build_graph_schema()

    origins = {k: v["origin"] for k, v in schema["edge_types"].items()}
    assert origins == {
        "(jolts_HiresLevel, hasIndustry, jolts_Industry)": "raw",
        "(bls_enrichment_RateMeasurement, hasIndustry, jolts_Industry)": "enrichment",
    }

    # The group spans both, so it cannot honestly name one origin. "mixed" says
    # "ask the edge types" -- naming either would restate the same defect one
    # level up, and it is not an origin value a consumer can mistake for a
    # trust level.
    assert schema["relation_groups"]["hasIndustry"]["origin"] == "mixed"


def test_relation_group_keeps_the_origin_its_edge_types_agree_on():
    """"mixed" is reserved for genuine disagreement, not applied to every group.

    Guards the obvious over-correction of the test above: if `mixed` leaked onto
    agreeing groups, the field would stop distinguishing anything at all.
    """
    c = MetadataCollector("2099-01", 1024, 64, True, {})
    c.register_edge_types(
        edge_counts={
            ("cpi_Index", "hasMonth", "temporal_SourceMonth"): 4,
            ("cpi_Series", "hasMonth", "temporal_SourceMonth"): 2,
        },
        edge_predicate_uris={"hasMonth": "https://www.bls.gov/cpi/hasMonth"},
        edge_origins={
            ("cpi_Index", "hasMonth", "temporal_SourceMonth"): "raw",
            ("cpi_Series", "hasMonth", "temporal_SourceMonth"): "raw",
        },
    )
    groups = c._build_graph_schema()["relation_groups"]
    assert groups["hasMonth"]["edge_type_count"] == 2
    assert groups["hasMonth"]["origin"] == "raw"


# ======================================================================
# _round_floats — keeps normalization.json byte-reproducible
# ======================================================================

def test_round_floats_collapses_last_ulp_drift():
    """The two std values actually observed drifting between twin runs.

    stddev is a parallel reduction and parallel float reductions are not
    order-deterministic, so two runs over identical data produced statistics
    differing in the final ULP. The node tensors still compared equal (they are
    float32; both values round to the same float32), but normalization.json did
    not — which broke the byte-reproducibility the e2e tests assert. Pinned with
    the real values so the guard cannot be weakened without noticing.
    """
    a, b = 265.6434939473693, 265.64349394736934
    assert a != b
    assert _round_floats(a) == _round_floats(b)
    assert json.dumps(_round_floats(a)) == json.dumps(_round_floats(b))


def test_round_floats_preserves_meaningful_precision():
    # Differences well inside 12 significant digits must survive — the rounding
    # discards noise, not signal.
    assert _round_floats(1.23456789012) != _round_floats(1.23456789013)


def test_round_floats_recurses_and_leaves_non_floats_alone():
    out = _round_floats(
        {"per_property": [{"std": 265.64349394736934, "count": 438}],
         "flag": True, "name": "x", "none": None}
    )
    assert out["per_property"][0]["std"] == _round_floats(265.6434939473693)
    # count must stay an int, not become a float
    assert out["per_property"][0]["count"] == 438
    assert isinstance(out["per_property"][0]["count"], int)
    # bool is an int subclass — it must not be rounded into a number
    assert out["flag"] is True
    assert out["name"] == "x" and out["none"] is None


@pytest.mark.parametrize("value", [0.0, float("inf"), float("-inf")])
def test_round_floats_handles_non_finite_and_zero(value):
    # log10 of these is undefined or -inf; they must pass through untouched.
    assert _round_floats(value) == value or value != value
