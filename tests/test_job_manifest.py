"""Regression tests for job-manifest writing (spark_jobs.build_graph.save_job_manifest).

The manifest is written to ``config.local_work_dir``, which on a real cluster is a
shared-storage URI (``s3a://bucket/prefix``), not a POSIX path. The original
implementation wrote it with a bare ``open()``, so a URI work dir produced a junk
``./s3a:/...`` directory tree on the driver's local disk and the manifest never
reached shared storage -- while every cluster test still passed (none asserted on the
manifest). These tests pin the routing: a URI must resolve through the Hadoop
FileSystem to its real location, never to a literal ``<scheme>:`` directory.

A ``file://`` URI exercises the exact same non-local code path as ``s3a://`` (any
scheme that isn't a bare local path) but resolves through the local Spark session's
LocalFileSystem, so the assertion runs in the fast CPU suite with no cluster or S3.
"""

import glob
import json
import os
from types import SimpleNamespace

import pytest

from spark_jobs.graph.persistence import save_job_manifest


def _config(work_dir: str, mode: str = "enrichment_only") -> SimpleNamespace:
    """Minimal stand-in for JobConfig: save_job_manifest only reads these fields."""
    return SimpleNamespace(
        mode=mode,
        time_period="2099-01",
        source_paths=["s3a://bucket/raw/sec"],
        input_mode="s3",
        source_format="turtle_parquet",
        turtle_column="triples",
        local_work_dir=work_dir.rstrip("/"),
        period_partition="year=2099/month=01",
        enriched_parquet_path=(
            f"{work_dir}/enriched/year=2099/month=01/triples"
        ),
        pyg_output_path=(
            f"{work_dir}/pyg/year=2099/month=01/hetero_data.pt"
        ),
        latest_pyg_path=f"{work_dir}/pyg/latest/hetero_data.pt",
        s3_archive_bucket="",
        s3_pyg_key="",
        enable_ontology_mapping=False,
        enable_query_tables=True,
        source_data_day="2099-01-15",
        stock_splits_bucket="",
        stock_splits_prefix="",
        companyfacts_history_bucket="",
        companyfacts_history_prefix="",
        minute_quotes_bucket="",
        minute_quotes_prefix="",
        housing_prefixes=[],
        pyg_config={},
        parquet_partitions=2,
        archive_to_s3=False,
    )


def _find_manifest(base_dir) -> str:
    matches = glob.glob(
        os.path.join(
            str(base_dir), "manifests", "year=2099", "month=01", "*.json"
        )
    )
    assert matches, (
        f"no manifest written under "
        f"{base_dir}/manifests/year=2099/month=01/"
    )
    return matches[0]


def test_manifest_uri_workdir_does_not_create_literal_scheme_dir(spark, tmp_path, monkeypatch):
    """A URI work dir must resolve to its real path, not a ``./<scheme>:`` dir in CWD."""
    # Run from tmp_path so any stray literal directory is easy to detect and can't
    # pollute the repo checkout (the original bug wrote ./s3a:/... into the driver CWD).
    monkeypatch.chdir(tmp_path)
    work = tmp_path / "work"
    work_uri = f"file://{work}"

    save_job_manifest(spark, None, _config(work_uri), {"mode": "enrichment_only"}, 1.23)

    # The manifest landed at the resolved path...
    manifest = _find_manifest(work)
    payload = json.loads(open(manifest, "rb").read())
    assert payload["mode"] == "enrichment_only"
    assert payload["config"]["local_work_dir"] == work_uri
    # ...and NOT under a literal directory named after the scheme.
    assert not os.path.exists(tmp_path / "file:"), "wrote to a literal ./file: dir"


def test_manifest_plain_local_workdir_still_writes(spark, tmp_path):
    """A bare POSIX work dir keeps writing directly to that path (no regression)."""
    work = tmp_path / "local_work"
    save_job_manifest(spark, None, _config(str(work)), {"mode": "enrichment_only"}, 0.5)

    manifest = _find_manifest(work)
    assert json.loads(open(manifest, "rb").read())["time_period"] == "2099-01"


def test_manifest_records_the_ontology_flag_where_it_applies(spark, tmp_path):
    """An enriching mode's manifest states the flag it actually honored."""
    work = tmp_path / "enriching"
    config = _config(str(work), mode="enrichment_only")
    config.enable_ontology_mapping = True
    save_job_manifest(spark, None, config, {"mode": "enrichment_only"}, 0.5)

    payload = json.loads(open(_find_manifest(work), "rb").read())
    assert payload["config"]["enable_ontology_mapping"] is True


@pytest.mark.parametrize("mode", ["pyg_only", "parse_only"])
def test_manifest_does_not_claim_an_ontology_flag_the_mode_never_used(
    spark, tmp_path, mode
):
    """A mode that never enriches must not report a flag for that phase.

    pyg_only enriches nothing -- it reads a Parquet some earlier job wrote --
    so its own --enable_ontology_mapping is inert. Written verbatim it reads
    as a claim about that Parquet, and the 2026-07-29 build's empty class
    hierarchy was diagnosed off exactly that misreading. null says "not
    applicable"; ontology_schema.json's ontology_mapping_enabled carries the
    verdict that is actually derived from the triples.

    parse_only stops at the count that materialises the parse, so the same
    holds and for the same reason. Its manifests are the per-trial record of a
    stall hunt (#388), which is exactly the setting where a field that quietly
    describes a phase the job never ran costs a day.
    """
    work = tmp_path / mode
    config = _config(str(work), mode=mode)
    config.enable_ontology_mapping = False
    save_job_manifest(spark, None, config, {"mode": mode}, 0.5)

    payload = json.loads(open(_find_manifest(work), "rb").read())
    assert payload["config"]["enable_ontology_mapping"] is None, (
        f"{mode} manifest states an enrichment flag it never honored"
    )


def test_manifest_records_the_query_tables_flag_and_the_day(spark, tmp_path):
    """Both, because neither answers the question alone.

    The tables are day-partitioned, so a run with the flag on and no day
    writes none. And the day is worth recording on its own: it names the
    constituents CSV the run read, which is rewritten daily, so it is the only
    thing separating two runs over identical sources that built different
    graphs.
    """
    work = tmp_path / "tables"
    config = _config(str(work), mode="full")
    save_job_manifest(spark, None, config, {"mode": "full"}, 0.5)

    payload = json.loads(open(_find_manifest(work), "rb").read())
    assert payload["config"]["enable_query_tables"] is True
    assert payload["config"]["source_data_day"] == "2099-01-15"


def test_manifest_records_where_the_splits_were_read_from(spark, tmp_path):
    """The location only. Whether the feed was read for the day is the result's
    query_tables, which names splits only when it was."""
    work = tmp_path / "splits"
    config = _config(str(work), mode="full")
    config.stock_splits_bucket = "b"
    config.stock_splits_prefix = "feed"
    save_job_manifest(spark, None, config, {"mode": "full"}, 0.5)

    payload = json.loads(open(_find_manifest(work), "rb").read())
    assert payload["config"]["stock_splits_bucket"] == "b"
    assert payload["config"]["stock_splits_prefix"] == "feed"


def test_manifest_records_where_the_company_facts_history_was_read_from(
    spark, tmp_path,
):
    """As for the splits: the location only, and query_tables says whether
    companyfacts/ was written for the day."""
    work = tmp_path / "companyfacts"
    config = _config(str(work), mode="full")
    config.companyfacts_history_bucket = "b"
    config.companyfacts_history_prefix = "raw/source=sec/feed=companyfacts"
    save_job_manifest(spark, None, config, {"mode": "full"}, 0.5)

    payload = json.loads(open(_find_manifest(work), "rb").read())
    assert payload["config"]["companyfacts_history_bucket"] == "b"
    assert payload["config"]["companyfacts_history_prefix"] == (
        "raw/source=sec/feed=companyfacts"
    )


def test_manifest_records_where_the_minute_quotes_were_read_from(spark, tmp_path):
    """As for the splits: the location only, and query_tables says whether
    minute_quotes/ was written for the day."""
    work = tmp_path / "minute_quotes"
    config = _config(str(work), mode="full")
    config.minute_quotes_bucket = "b"
    config.minute_quotes_prefix = "minute-quotes"
    save_job_manifest(spark, None, config, {"mode": "full"}, 0.5)

    payload = json.loads(open(_find_manifest(work), "rb").read())
    assert payload["config"]["minute_quotes_bucket"] == "b"
    assert payload["config"]["minute_quotes_prefix"] == "minute-quotes"


@pytest.mark.parametrize("folders", [
    [],
    ["s3a://b/raw/housing/feed=rent/", "s3a://b/raw/housing/feed=home_value/"],
], ids=["none named", "two feeds"])
def test_manifest_records_the_housing_feeds_folders(spark, tmp_path, folders):
    """As for the splits: the folders only, and query_tables says whether
    housing/ was written for the day. Kept a list, one folder a feed, so a
    reader need not split it."""
    work = tmp_path / "housing"
    config = _config(str(work), mode="full")
    config.housing_prefixes = folders
    save_job_manifest(spark, None, config, {"mode": "full"}, 0.5)

    payload = json.loads(open(_find_manifest(work), "rb").read())
    assert payload["config"]["housing_prefixes"] == folders


@pytest.mark.parametrize("mode", ["pyg_only", "parse_only"])
def test_manifest_does_not_claim_a_tables_flag_the_mode_never_used(
    spark, tmp_path, mode
):
    """Neither mode reaches the phase that writes tables, so neither can
    report on it -- the same reasoning as the ontology flag above."""
    work = tmp_path / f"{mode}-tables"
    config = _config(str(work), mode=mode)
    save_job_manifest(spark, None, config, {"mode": mode}, 0.5)

    payload = json.loads(open(_find_manifest(work), "rb").read())
    assert payload["config"]["enable_query_tables"] is None


def test_manifest_carries_the_digests_of_what_the_run_produced(spark, tmp_path):
    """The manifest answers what a run produced, which needs the digests.

    They live in two places on purpose. checksums.json travels with the
    period directory, which is what a consumer holds; the manifest is the
    per-run record, and it is the right home for input digests too. This pins
    the second half — that the block reaches the manifest, and that the two
    agree — since save_final_artifacts is the only thing that puts it there.
    """
    import torch
    from torch_geometric.data import HeteroData

    from spark_jobs.graph.persistence import save_final_artifacts
    from spark_jobs.pyg_builder.metadata_writer import (
        CHECKSUMS_FILE, derive_metadata_prefix,
    )

    work = tmp_path / "produced"
    config = _config(str(work), mode="pyg_only")

    class _Metadata:
        def to_metadata_files(self):
            # build_metadata as the collector leaves it, for the save to stamp.
            return {"graph_schema.json": {
                "version": "1.2",
                "build_metadata": {"build_finished_timestamp": None},
            }}

    data = HeteroData()
    data["thing"].x = torch.zeros(2, 3)
    result = {"mode": "pyg_only", **save_final_artifacts(config, None, data, _Metadata())}

    save_job_manifest(spark, None, config, result, 12.5)

    payload = json.loads(open(_find_manifest(work), "rb").read())
    recorded = json.loads(
        open(
            os.path.join(
                derive_metadata_prefix(config.pyg_output_path), CHECKSUMS_FILE
            )
        ).read()
    )

    assert payload["result"]["artifacts"] == recorded["artifacts"]
    assert "hetero_data.pt" in payload["result"]["artifacts"]
