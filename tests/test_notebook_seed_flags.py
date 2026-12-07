"""Pin the two seed flags in notebook/multi_experiment.ipynb, and the name it
puts on every leg.

`PYG_SEED_ONLY` stops after the seed; `PYG_SKIP_SEED` starts after it. They decide
which half of a multi-hour run happens, and a notebook is not covered by anything
else in this suite, so the failure mode is a scheduling experiment that quietly
re-derives its own input for a hundred minutes -- or worse, one that submits an
assembly leg over a Parquet that was never written.

The cells are extracted and executed against stubs rather than run for real. That
keeps the assertions on the branching, which is the part that decides how a run
spends its afternoon.
"""
import json
from pathlib import Path

import pytest

NOTEBOOK = (Path(__file__).resolve().parent.parent
            / "notebook" / "multi_experiment.ipynb")


def _cell(cell_id: str) -> str:
    """Source of one cell, by the id nbformat stores."""
    nb = json.loads(NOTEBOOK.read_text())
    for cell in nb["cells"]:
        if cell["id"] == cell_id:
            return "".join(cell["source"])
    raise AssertionError(f"no cell {cell_id} in {NOTEBOOK.name}")


@pytest.fixture(scope="module")
def flag_set():
    """The helper itself, lifted out of the function cell."""
    src = _cell("cell-06")
    start = src.index("def flag_set(")
    end = src.index("def period_partition(")
    ns: dict = {"os": __import__("os")}
    exec(src[start:end], ns)
    return ns["flag_set"]


@pytest.mark.parametrize("value", ["1", "true", "TRUE", "yes", "on", "y"])
def test_flag_set_reads_anything_not_an_off_switch_as_on(flag_set, monkeypatch, value):
    monkeypatch.setenv("PYG_TEST_FLAG", value)
    assert flag_set("PYG_TEST_FLAG") is True


@pytest.mark.parametrize("value", ["", "0", "false", "FALSE", "no", "  ", " no "])
def test_flag_set_reads_the_off_spellings_as_off(flag_set, monkeypatch, value):
    monkeypatch.setenv("PYG_TEST_FLAG", value)
    assert flag_set("PYG_TEST_FLAG") is False


def test_flag_set_unset_is_off(flag_set, monkeypatch):
    monkeypatch.delenv("PYG_TEST_FLAG", raising=False)
    assert flag_set("PYG_TEST_FLAG") is False


def _run_seed_cell(tmp_path, monkeypatch, *, skip=None, seed_only=None,
                   success=True, enriched=None):
    """Execute the seed cell against stubs and hand back its namespace.

    `submitted` records whether the real submission would have gone out, which is
    the whole point of the flag.
    """
    for name, value in (("PYG_SKIP_SEED", skip), ("PYG_SEED_ONLY", seed_only)):
        if value is None:
            monkeypatch.delenv(name, raising=False)
        else:
            monkeypatch.setenv(name, value)

    if enriched is None:
        enriched = tmp_path / "enriched"
        enriched.mkdir()
        (enriched / "part-00000.parquet").write_bytes(b"")
        if success:
            (enriched / "_SUCCESS").write_bytes(b"")
        enriched = str(enriched)

    submitted = []
    ns = {
        "os": __import__("os"),
        "Path": Path,
        "show": lambda *a, **k: None,
        "flag_set": (lambda name: __import__("os").environ.get(name, "")
                     .strip().lower() not in {"", "0", "false", "no"}),
        "enriched_parquet_path": lambda: enriched,
        "submit": lambda **kw: submitted.append(kw) or {"returncode": 0},
        "SEED_TIMEOUT_S": 1,
        "SEED_PROFILE": "profile.env",
        "PREFLIGHT_OK": True,
        "TIME_PERIOD": "2026-09",
    }
    error = None
    try:
        exec(_cell("cell-08"), ns)
    except RuntimeError as exc:      # the cell raises on a setup mistake
        error = exc
    ns["_submitted"] = submitted
    ns["_error"] = error
    return ns


def test_without_the_flag_the_seed_still_runs(tmp_path, monkeypatch):
    """The default path is untouched -- this flag is opt-in only."""
    ns = _run_seed_cell(tmp_path, monkeypatch)
    assert len(ns["_submitted"]) == 1
    assert ns["_submitted"][0]["mode"] == "enrichment_only"
    assert ns["ENRICHED_OK"] is True
    assert ns["_error"] is None


def test_skip_seed_submits_nothing_when_the_parquet_is_complete(tmp_path, monkeypatch):
    """The point of #373's A/B: both arms read bytes that already exist."""
    ns = _run_seed_cell(tmp_path, monkeypatch, skip="1")
    assert ns["_submitted"] == []
    assert ns["seed"] is None
    assert ns["ENRICHED_OK"] is True
    assert ns["_error"] is None


def test_skip_seed_refuses_a_directory_with_no_success_marker(tmp_path, monkeypatch):
    """Part files without _SUCCESS are a half-written Parquet, not an input.

    This is the case worth catching: it looks like data on an `ls`, and a
    pyg_only submission over it dies deep in the load phase with an error that
    reads like a code fault.
    """
    ns = _run_seed_cell(tmp_path, monkeypatch, skip="1", success=False)
    assert ns["_submitted"] == []
    assert ns["ENRICHED_OK"] is False
    assert isinstance(ns["_error"], RuntimeError)
    assert "no completed write" in str(ns["_error"])


def test_skip_seed_refuses_a_path_that_is_not_there(tmp_path, monkeypatch):
    ns = _run_seed_cell(tmp_path, monkeypatch, skip="1",
                        enriched=str(tmp_path / "absent"))
    assert ns["ENRICHED_OK"] is False
    assert isinstance(ns["_error"], RuntimeError)


def test_skip_seed_does_not_claim_to_have_checked_object_storage(tmp_path, monkeypatch):
    """A remote path cannot be listed from the kernel, so it is not verified.

    It still proceeds -- the flag was set deliberately -- but ENRICHED_OK being
    True here means "not checked", not "checked and present".
    """
    ns = _run_seed_cell(tmp_path, monkeypatch, skip="1",
                        enriched="s3a://example-bucket/run/enriched/triples")
    assert ns["_submitted"] == []
    assert ns["ENRICHED_OK"] is True
    assert ns["_error"] is None


def test_both_flags_together_is_refused(tmp_path, monkeypatch):
    """Skip the seed and stop before the legs and the run does nothing at all."""
    ns = _run_seed_cell(tmp_path, monkeypatch, skip="1", seed_only="1")
    assert ns["_submitted"] == []
    assert isinstance(ns["_error"], RuntimeError)
    assert "both set" in str(ns["_error"])


def test_the_legs_are_gated_on_enriched_ok():
    """A raise alone does not stop section 4 -- the runner sets allow_errors.

    So the gate has to be in the submit call. Pinned at the source level because
    executing that cell means standing up the whole experiment loop.
    """
    assert "dry_run=not (PREFLIGHT_OK and ENRICHED_OK)" in _cell("cell-11")


def test_seed_only_reads_through_the_shared_helper():
    """Both flags must read a value the same way, or '0' means opposite things."""
    src = _cell("cell-10")
    assert 'flag_set("PYG_SEED_ONLY")' in src
    assert "os.environ.get(\"PYG_SEED_ONLY\"" not in src


# --------------------------------------------------------------------------- #
# The dataset name (#419)
#
# submit() is where a leg's command line is decided, and with dry_run it hands
# the command back without starting anything.
# --------------------------------------------------------------------------- #

def _submit(**overrides):
    """The notebook's submit(), lifted out of the function cell with stubs."""
    src = _cell("cell-06")
    start, end = src.index("def submit("), src.index("def flag_set(")
    ns = {
        "json": json,
        "Path": Path,
        "show": lambda *a, **k: None,
        "profile_env": lambda profile: {},
        "EXPERIMENT_TIMEOUT_S": 1,          # a default argument, read at def time
        "LAUNCHER": "bin/submit_spark_job.sh",
        "LOCAL_WORK_DIR": "/work",
        "TIME_PERIOD": "2026-09",
        "SOURCE_PATHS": "s3a://bucket/raw/source=bls/",
        "SOURCE_FORMAT": "ntriples",
        "PARQUET_PARTITIONS": 200,
        "TURTLE_COLUMN": "",
        "SECTOR_DEFINITIONS_BUCKET": "",
        "SECTOR_DEFINITIONS_KEY": "",
        "SPLITS_BUCKET": "",
        "SPLITS_PREFIX": "",
        "COMPANYFACTS_HISTORY_BUCKET": "",
        "COMPANYFACTS_HISTORY_PREFIX": "",
        "MINUTE_QUOTES_BUCKET": "",
        "MINUTE_QUOTES_PREFIX": "",
        "HOUSING_PREFIXES": "",
        "S3_ARCHIVE_BUCKET": "",
        "DATASET": "",
        "SOURCE_DATA_DAY": "",
    }
    ns.update(overrides)
    exec(src[start:end], ns)
    return ns["submit"]


@pytest.mark.parametrize("mode", ["full", "enrichment_only", "pyg_only"])
def test_every_leg_carries_the_dataset_name(mode):
    """The seed alone is not enough.

    The seed writes the name into the dataset descriptor, but an assembly leg
    reading a descriptor written before that existed has nothing else to name
    its graph by, and its graph_schema.json records "" while the published
    index.json names the dataset anyway -- two files from one run disagreeing
    about what the run is.
    """
    cmd = _submit(DATASET="all-sources")(mode=mode, dry_run=True)["cmd"]
    assert cmd[cmd.index("--dataset") + 1] == "all-sources"


def test_an_unnamed_dataset_passes_no_flag():
    """Unset, the run behaves as it did: the job records "" rather than a
    flag with an empty value."""
    assert "--dataset" not in _submit()(mode="pyg_only", dry_run=True)["cmd"]


# --------------------------------------------------------------------------- #
# The stock split feed (#429)
# --------------------------------------------------------------------------- #

@pytest.mark.parametrize("mode", ["full", "enrichment_only"])
def test_the_seed_leg_carries_the_split_feed(mode):
    cmd = _submit(SPLITS_BUCKET="b", SPLITS_PREFIX="feed")(
        mode=mode, dry_run=True
    )["cmd"]
    assert cmd[cmd.index("--stock_splits_bucket") + 1] == "b"
    assert cmd[cmd.index("--stock_splits_prefix") + 1] == "feed"


def test_a_feed_at_the_buckets_root_passes_no_prefix():
    cmd = _submit(SPLITS_BUCKET="b")(mode="full", dry_run=True)["cmd"]
    assert "--stock_splits_bucket" in cmd
    assert "--stock_splits_prefix" not in cmd


@pytest.mark.parametrize("mode", ["pyg_only", "parse_only"])
def test_legs_that_write_no_tables_pass_no_split_feed(mode):
    cmd = _submit(SPLITS_BUCKET="b", SPLITS_PREFIX="feed")(
        mode=mode, dry_run=True
    )["cmd"]
    assert "--stock_splits_bucket" not in cmd


def test_an_unset_split_feed_passes_no_flag():
    cmd = _submit()(mode="full", dry_run=True)["cmd"]
    assert "--stock_splits_bucket" not in cmd


# --------------------------------------------------------------------------- #
# The SEC company facts history (#437)
# --------------------------------------------------------------------------- #

HISTORY = {
    "COMPANYFACTS_HISTORY_BUCKET": "b",
    "COMPANYFACTS_HISTORY_PREFIX": "raw/source=sec/feed=companyfacts",
}


@pytest.mark.parametrize("mode", ["full", "enrichment_only"])
def test_the_seed_leg_carries_the_company_facts_history(mode):
    cmd = _submit(**HISTORY)(mode=mode, dry_run=True)["cmd"]
    assert cmd[cmd.index("--companyfacts_history_bucket") + 1] == "b"
    assert cmd[cmd.index("--companyfacts_history_prefix") + 1] == (
        "raw/source=sec/feed=companyfacts"
    )


def test_a_history_at_the_buckets_root_passes_no_prefix():
    cmd = _submit(COMPANYFACTS_HISTORY_BUCKET="b")(mode="full", dry_run=True)["cmd"]
    assert "--companyfacts_history_bucket" in cmd
    assert "--companyfacts_history_prefix" not in cmd


@pytest.mark.parametrize("mode", ["pyg_only", "parse_only"])
def test_legs_that_write_no_tables_pass_no_history(mode):
    cmd = _submit(**HISTORY)(mode=mode, dry_run=True)["cmd"]
    assert "--companyfacts_history_bucket" not in cmd


def test_an_unset_history_passes_no_flag():
    cmd = _submit()(mode="full", dry_run=True)["cmd"]
    assert "--companyfacts_history_bucket" not in cmd


def test_the_history_is_read_from_the_variables_env_sh_sets():
    src = _cell("cell-02")
    assert (
        'COMPANYFACTS_HISTORY_BUCKET = os.environ.get("PYG_COMPANYFACTS_HISTORY_BUCKET", "")'
        in src
    )
    assert (
        'COMPANYFACTS_HISTORY_PREFIX = os.environ.get("PYG_COMPANYFACTS_HISTORY_PREFIX", "")'
        in src
    )


# --------------------------------------------------------------------------- #
# The one-minute quote feed (#479)
# --------------------------------------------------------------------------- #

MINUTES = {"MINUTE_QUOTES_BUCKET": "b", "MINUTE_QUOTES_PREFIX": "minute-quotes"}


@pytest.mark.parametrize("mode", ["full", "enrichment_only"])
def test_the_seed_leg_carries_the_minute_feed(mode):
    cmd = _submit(**MINUTES)(mode=mode, dry_run=True)["cmd"]
    assert cmd[cmd.index("--minute_quotes_bucket") + 1] == "b"
    assert cmd[cmd.index("--minute_quotes_prefix") + 1] == "minute-quotes"


def test_a_minute_feed_at_the_buckets_root_passes_no_prefix():
    cmd = _submit(MINUTE_QUOTES_BUCKET="b")(mode="full", dry_run=True)["cmd"]
    assert "--minute_quotes_bucket" in cmd
    assert "--minute_quotes_prefix" not in cmd


@pytest.mark.parametrize("mode", ["pyg_only", "parse_only"])
def test_legs_that_write_no_tables_pass_no_minute_feed(mode):
    cmd = _submit(**MINUTES)(mode=mode, dry_run=True)["cmd"]
    assert "--minute_quotes_bucket" not in cmd


def test_an_unset_minute_feed_passes_no_flag():
    cmd = _submit()(mode="full", dry_run=True)["cmd"]
    assert "--minute_quotes_bucket" not in cmd


def test_the_minute_feed_is_read_from_the_variables_env_sh_sets():
    src = _cell("cell-02")
    assert 'MINUTE_QUOTES_BUCKET = os.environ.get("PYG_MINUTE_QUOTES_BUCKET", "")' in src
    assert 'MINUTE_QUOTES_PREFIX = os.environ.get("PYG_MINUTE_QUOTES_PREFIX", "")' in src


# --------------------------------------------------------------------------- #
# The housing feeds (#482)
# --------------------------------------------------------------------------- #

HOUSING = "s3a://b/raw/housing/feed=rent/,s3a://b/raw/housing/feed=home_value/"


@pytest.mark.parametrize("mode", ["full", "enrichment_only"])
def test_the_seed_leg_carries_the_housing_feeds_whole(mode):
    """One flag holding the comma list as env.sh set it. The job splits it."""
    cmd = _submit(HOUSING_PREFIXES=HOUSING)(mode=mode, dry_run=True)["cmd"]
    assert cmd.count("--housing_prefixes") == 1
    assert cmd[cmd.index("--housing_prefixes") + 1] == HOUSING


@pytest.mark.parametrize("mode", ["pyg_only", "parse_only"])
def test_legs_that_write_no_tables_pass_no_housing_feeds(mode):
    cmd = _submit(HOUSING_PREFIXES=HOUSING)(mode=mode, dry_run=True)["cmd"]
    assert "--housing_prefixes" not in cmd


def test_unset_housing_feeds_pass_no_flag():
    cmd = _submit()(mode="full", dry_run=True)["cmd"]
    assert "--housing_prefixes" not in cmd


def test_the_housing_feeds_are_read_from_the_variable_env_sh_sets():
    src = _cell("cell-02")
    assert 'HOUSING_PREFIXES = os.environ.get("PYG_HOUSING_PREFIXES", "")' in src


# --------------------------------------------------------------------------- #
# The day the sources describe (#434)
# --------------------------------------------------------------------------- #

@pytest.mark.parametrize("mode", ["full", "enrichment_only"])
def test_the_seed_leg_carries_the_day(mode):
    """A snapshot from the day before puts a second day in the paths, and the
    job then has to be told which one the run describes."""
    cmd = _submit(SOURCE_DATA_DAY="2026-10-05")(mode=mode, dry_run=True)["cmd"]
    assert cmd[cmd.index("--source_data_day") + 1] == "2026-10-05"


@pytest.mark.parametrize("mode", ["pyg_only", "parse_only"])
def test_legs_that_write_no_tables_pass_no_day(mode):
    """pyg_only reads its day from dataset.json, and parse_only writes nothing."""
    cmd = _submit(SOURCE_DATA_DAY="2026-10-05")(mode=mode, dry_run=True)["cmd"]
    assert "--source_data_day" not in cmd


def test_an_unset_day_passes_no_flag():
    assert "--source_data_day" not in _submit()(mode="full", dry_run=True)["cmd"]


def test_the_day_is_the_variable_the_nightly_sets():
    """bin/daily_run.sh writes PYG_PUBLISH_DATA_DAY into the run's env.sh."""
    assert 'SOURCE_DATA_DAY = os.environ.get("PYG_PUBLISH_DATA_DAY", "")' in _cell("cell-02")


# --------------------------------------------------------------------------- #
# Trimmed node features (#443)
#
# The leg cell sets the switch on every assembly leg, the way it passes
# PYG_EXCLUDE_NODE_TYPES, so one day can be built both ways.
# --------------------------------------------------------------------------- #

def _legs(monkeypatch, value=None):
    """Run the leg cell against stubs; return the legs it would submit."""
    os = __import__("os")
    for name in ("PYG_SEED_ONLY", "PYG_EXCLUDE_NODE_TYPES"):
        monkeypatch.delenv(name, raising=False)
    if value is None:
        monkeypatch.delenv("PYG_TRIM_NODE_FEATURES", raising=False)
    else:
        monkeypatch.setenv("PYG_TRIM_NODE_FEATURES", value)
    ns = {
        "os": os,
        "json": json,
        "show": lambda *a, **k: None,
        "flag_set": (lambda name: os.environ.get(name, "")
                     .strip().lower() not in {"", "0", "false", "no"}),
        "pyg_output_path": lambda name=None: f"/work/{name}",
    }
    exec(_cell("cell-10"), ns)
    assert ns["EXPERIMENTS"], "the cell defined no legs; the test is vacuous"
    return ns["EXPERIMENTS"]


@pytest.mark.parametrize("value", [None, "", "1", "true", "yes"])
def test_every_leg_trims_unless_told_not_to(monkeypatch, value):
    """On by default: unset and empty both mean on."""
    for leg in _legs(monkeypatch, value):
        assert leg["pyg_config"]["feature_config"]["trim_node_features"] is True


@pytest.mark.parametrize("value", ["false", "0", "no", " FALSE "])
def test_the_switch_turns_trimming_off_on_every_leg(monkeypatch, value):
    for leg in _legs(monkeypatch, value):
        assert leg["pyg_config"]["feature_config"]["trim_node_features"] is False
