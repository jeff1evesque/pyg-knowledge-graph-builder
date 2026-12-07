#!/usr/bin/env python3
"""Publish a finished cluster run to the published-runs prefix.

    bin/publish_run.py <run-dir>              dry run: lay the upload out and show it
    bin/publish_run.py <run-dir> --upload     upload, check the listing, then index.json
    bin/publish_run.py <run-dir> --upload-tables
                                              upload the day's tables alone, once the
                                              leg that writes them has finished
    bin/publish_run.py <run-dir> --published  exit 0 only if the destination lists it all
    bin/publish_run.py <run-dir> --archive <root> [--keep-days N]
                                              copy it into a local archive, marker last
    bin/publish_run.py <run-dir> --archived <root>
                                              exit 0 only if the archive holds its day

The job's work directory is not the published layout. It differs in four ways:

  1. the period moves above the run id and is dropped below it, so
     enriched/year=YYYY/month=MM/triples/ becomes enriched/triples/
  2. hetero_data_<v>_metadata/*.json becomes <v>/*.json
  3. hetero_data_<v>_node_index/ becomes <v>/node_index/
  4. hetero_data_<v>.pt keeps its name, inside <v>/

pyg/latest/, checkpoints/ and Hadoop's .crc files are left out.

The destination takes writes and listings, but not reads or deletes. A file sent to
the wrong key stays there, and nothing can be read back to check it. So a dry run is
the default, every .pt and metadata file is checked against checksums.json before it
goes, the upload is checked by name and size from a listing, and index.json goes up
last. A run folder without index.json is a publish that did not finish. Running again
resumes it, because files already there at the right size are skipped. A run folder
that has index.json is never sent again; if its tables did not finish, running again
sends only the tables.

<run-dir> is read the way the launcher and the recorder write it: run.log for the run
id, run-config.txt for the work directory, run.done and outcome.txt for whether the
run succeeded. A run that did not succeed is refused.

The query tables go somewhere else, and are keyed by day rather than by run. They
outlive the run -- runs expire at 21 days, the tables keep a year -- and S3 applies
the shortest expiration where two prefix rules overlap, so a table under the run's
prefix would be deleted with it. They get their own root, their own sync and their own
per-day marker under _days/.

--upload-tables sends the day's tables while the run is still going: a scheduled run
calls it as soon as the leg that writes them has finished, so they do not wait for the
graph build, and a build that fails does not hold them back (#473). That leg's job
manifest is written after the tables, and its tables_started and tables_finished say
they are complete. A day is published once, so --upload then skips a day whose marker
is there, whether this run sent its tables early or an earlier run of the day did.

--archive copies the same layout, less the enriched triples and index.json, onto a
local drive as real files, for a reader that needs more days than the work disk keeps
and cannot read the published copies back:

  <root>/runs/<dataset>/year=YYYY/month=MM/<run id>/<v>/ and manifests/
  <root>/tables/<dataset>/<table>/day=YYYY-MM-DD/
  <root>/tables/<dataset>/_days/<day>.json, the day's marker, written last

so <root>/tables/<dataset> reads as a tables root with no S3. It runs the upload's
checks first, then reads every .pt and metadata file back from the drive against
checksums.json and checks every file's size. The archive keeps days, not runs: a
second run of a day replaces that day's copy, and --keep-days N then removes every day
but the newest N, each one's marker before its files. A copy that stops partway has
no marker, and running again finishes it; running again on a finished one changes
nothing. Nothing is sent to S3, and --archive needs neither root below.

Environment:
  PYG_PUBLISH_ROOT      where published runs go, s3://BUCKET/PREFIX. Required, except
                        by --archive and --archived.
  PYG_TABLES_ROOT       where query tables go, s3://BUCKET/PREFIX. Required when the
                        run wrote any; they land under <root>/<dataset>/<table>/day=.
  PYG_PUBLISH_DATASET   the source set's name, e.g. all-sources. Defaults to the name
                        the job wrote into dataset.json. One of the two must be set.
  PYG_PUBLISH_DATA_DAY  YYYY-MM-DD, the day the sources were cut from. Defaults to the
                        day the job recorded in dataset.json, then to the one day the
                        day-level source paths in the manifests name. A variant whose
                        graph_schema.json names another day is refused.

Writes <run-dir>/publish/ (symlinks plus index.json) and appends to publish.log there.
An --upload also writes its exit code to publish.done, and an --upload-tables to
publish-tables.done: 0 published; 1 the upload or its check failed, and running again
resumes it; 2 refused, and running again as it is will not change that. A refusal
writes nothing, except when the run went up and its tables were then refused.
"""

import argparse
import datetime
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
# This script runs on the system python, so splits.py, companyfacts.py,
# minute_quotes.py and housing.py must import with the standard library alone.
# tests/test_publish_run.py runs it with no packages.
from spark_jobs.graph import companyfacts, housing, minute_quotes, splits  # noqa: E402

CHECKSUMS = "checksums.json"
INDEX = "index.json"
TREE = "publish"
TABLES = "tables"
TABLES_TREE = "publish-tables"
# The exit code of an --upload-tables, beside publish.done.
TABLES_DONE = "publish-tables.done"
# The marker saying a day's tables finished publishing, under the dataset. Its
# own name is a day rather than a run, because that is what the tables are
# keyed by -- two runs over the same day publish the same day.
TABLES_MARKER = "_days"
# The local archive's two halves, under its root: runs keyed by run, tables by day.
ARCHIVE_RUNS = "runs"
ARCHIVE_TABLES = "tables"
RUN_ID_NAME = re.compile(r"\d{8}T\d{6}Z")
# Tables read from a feed rather than built from the triples, and the feed's
# name. A day's marker lists the feed among its sources when the day has the table.
FEED_TABLES = {
    "splits": splits.FEED_NAME,
    "companyfacts": companyfacts.FEED_NAME,
    "minute_quotes": minute_quotes.FEED_NAME,
    "housing": housing.FEED_NAME,
}
# What a day's marker carries of the job's market coverage: the day's snapshots,
# and the stocks and stocks with options in the thinnest of them. #452
MARKET_COVERAGE_SUMMARY = ("snapshots", "stocks", "stocks_with_options")

# A day-level source path: .../year=2026/month=09/09.snappy.parquet or .../day=09/
DAY_IN_PATH = re.compile(r"year=(\d{4})/month=(\d{2})/(?:day=)?(\d{2})(?:\.[\w.]+)?/?$")
# The job's summary line naming the graph a submission wrote.
PT_OUTPUT = re.compile(r"PyG output:\s+\S*/hetero_data_(.+)\.pt\s*$")
# A submission's heading in the notebook's output, as bin/record_run_outcome.sh reads it.
SUBMISSION = re.compile(r"^===\s+(\S.*?)\s*$")


class Refused(Exception):
    """A reason not to publish, found before anything was written."""


class Failed(Exception):
    """Something went wrong after writing started."""


class Log:
    """Print a line and append it to the run's publish.log."""

    def __init__(self, path: Path):
        self.fh = open(path, "a")

    def __call__(self, msg: str = "", echo: bool = True) -> None:
        if echo:
            print(msg, flush=True)
        self.fh.write(msg + "\n")
        self.fh.flush()


def utc_now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# --------------------------------------------------------------------------- #
# What the run left behind
# --------------------------------------------------------------------------- #

def read_run(rd: Path):
    """The run id and the work directory."""
    run_log, config = rd / "run.log", rd / "run-config.txt"
    run_id = ""
    if run_log.exists():
        for line in run_log.read_text(errors="replace").splitlines():
            if "RUN_ID=" in line:
                run_id = line.split("RUN_ID=", 1)[1].strip()
                break
    if not run_id:
        raise Refused(f"no RUN_ID= line in {run_log}")

    work = None
    if config.exists():
        for line in config.read_text(errors="replace").splitlines():
            key, _, value = line.partition(":")
            if key.strip() == "work dir":
                work = Path(value.strip())
    if work is None:
        raise Refused(f"no 'work dir' line in {config}")
    # The launcher's contract: the work directory ends in the run id.
    if work.name != run_id:
        raise Refused(f"work dir {work} does not end in the run id {run_id}")
    if not work.is_dir():
        raise Refused(f"work dir {work} does not exist")
    return run_id, work


def check_succeeded(rd: Path) -> None:
    done = rd / "run.done"
    rc = done.read_text().strip() if done.exists() else "missing"
    if rc != "0":
        raise Refused(f"run.done is {rc}, not 0")
    state = "missing"
    outcome = rd / "outcome.txt"
    if outcome.exists():
        for line in outcome.read_text(errors="replace").splitlines():
            if line.startswith("state"):
                state = line.partition(":")[2].strip()
                break
    if not re.fullmatch(r"all \d+ submissions ok", state):
        raise Refused(f"outcome.txt state is '{state}', not 'all N submissions ok'. "
                      "If outcome.txt is missing, run bin/record_run_outcome.sh first.")


def find_period(work: Path, under: str = "pyg"):
    """The run's year and month, from its one year=/month= folder under ``under``.

    The tables are published before the .pt legs have written pyg/, so that
    publish reads the period from enriched/ instead.
    """
    months = [p for p in (work / under).glob("year=*/month=*") if p.is_dir()]
    if len(months) != 1:
        raise Refused(f"expected one year=/month= folder under {work / under}, "
                      f"found {len(months)}")
    year = months[0].parent.name.partition("=")[2]
    month = months[0].name.partition("=")[2]
    if not (re.fullmatch(r"\d{4}", year) and re.fullmatch(r"\d{2}", month)):
        raise Refused(f"cannot read a period from {months[0]}")
    return year, month


def find_graphs(pyg: Path):
    names = sorted(p.name[len("hetero_data_"):-len(".pt")] for p in pyg.glob("hetero_data_*.pt"))
    if not names:
        raise Refused(f"no hetero_data_*.pt in {pyg}")
    return names


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        while chunk := fh.read(16 << 20):
            digest.update(chunk)
    return digest.hexdigest()


def check_graph(pyg: Path, graph: str, log: Log) -> None:
    """Every .pt and metadata file against the size and sha256 in checksums.json."""
    meta = pyg / f"hetero_data_{graph}_metadata"
    if not (meta / CHECKSUMS).exists():
        raise Refused(f"{meta / CHECKSUMS} is missing")
    if not (pyg / f"hetero_data_{graph}_node_index" / "_SUCCESS").exists():
        raise Refused(f"hetero_data_{graph}_node_index has no _SUCCESS")

    listed = json.loads((meta / CHECKSUMS).read_text())["artifacts"]
    on_disk = {f"hetero_data_{graph}.pt"} | {
        f"{meta.name}/{p.name}" for p in meta.glob("*.json") if p.name != CHECKSUMS}
    if set(listed) != on_disk:
        raise Refused(f"{meta.name}/{CHECKSUMS} and the files on disk differ: "
                      f"{sorted(set(listed) ^ on_disk)}")

    log(f"  {graph}: checking {len(listed)} files")
    for name in sorted(listed):
        path, want = pyg / name, listed[name]
        size = path.stat().st_size
        if size != want["bytes"]:
            raise Refused(f"{name} is {size} bytes, checksums.json says {want['bytes']}")
        if sha256(path) != want["sha256"]:
            raise Refused(f"{name} does not match its sha256 in checksums.json")


def graph_sources(pyg: Path, graphs) -> dict:
    """{graph: sources_in_graph} for the variants whose graph_schema.json records it.

    The run-level ``sources`` is what the job read. A variant may hold fewer,
    because ``exclude_node_types`` drops node types after the enriched output is
    written and because a source whose day arrives empty leaves no node types
    either. Only graph_schema.json knows which, and only from schema 1.4 on --
    an earlier variant is left without the key rather than given a guess.
    """
    found = {}
    for graph in graphs:
        schema = pyg / f"hetero_data_{graph}_metadata" / "graph_schema.json"
        try:
            recorded = json.loads(schema.read_text()).get("build_metadata") or {}
        except (OSError, ValueError):
            continue  # index.json is a pointer; it does not fail a publish
        if "sources_in_graph" in recorded:
            found[graph] = recorded["sources_in_graph"]
    return found


def check_graph_day(pyg: Path, graph: str, day: str) -> None:
    """Refuse a variant whose graph_schema.json names a day other than the run's.

    From schema 1.5 a .pt records the day its data was cut from, and everything
    downstream labels the build by it, with nothing else to check it against. A
    variant with no day is not refused: 1.4 has no such field, "" says the job
    had none, and a schema that cannot be read has none to disagree with.
    """
    schema = pyg / f"hetero_data_{graph}_metadata" / "graph_schema.json"
    try:
        recorded = json.loads(schema.read_text()).get("build_metadata") or {}
    except (OSError, ValueError):
        return
    if recorded.get("day") and recorded["day"] != day:
        raise Refused(f"{graph}'s graph_schema.json says day {recorded['day']}, "
                      f"but the run's data_day is {day}")


def dataset_name(enriched: Path, period: str, env):
    """The dataset folder name, and the sources the job recorded."""
    descriptor = enriched / "dataset.json"
    recorded = json.loads(descriptor.read_text()) if descriptor.exists() else {}
    if recorded.get("time_period") not in (None, period):
        raise Refused(f"dataset.json says period {recorded['time_period']}, "
                      f"the folders say {period}")
    given = env.get("PYG_PUBLISH_DATASET", "").strip()
    job = (recorded.get("dataset") or "").strip()
    if given and job and given != job:
        raise Refused(f"PYG_PUBLISH_DATASET is {given}, but the job recorded dataset {job}")
    name = given or job
    if not name:
        raise Refused("the job ran without --dataset, so set PYG_PUBLISH_DATASET "
                      "(e.g. all-sources)")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", name):
        raise Refused(f"'{name}' cannot be a folder name")
    return name, recorded.get("sources", [])


def recorded_day(enriched: Path) -> str:
    """The day the job recorded in dataset.json, or "" when it recorded none."""
    descriptor = enriched / "dataset.json"
    recorded = json.loads(descriptor.read_text()) if descriptor.exists() else {}
    return str(recorded.get("day") or "").strip()


def recorded_coverage(enriched: Path):
    """The day marker's summary of the market coverage the job recorded in
    dataset.json, or None when it recorded none. #452"""
    descriptor = enriched / "dataset.json"
    recorded = json.loads(descriptor.read_text()) if descriptor.exists() else {}
    coverage = recorded.get("market_coverage")
    if not coverage:
        return None
    return {name: coverage[name] for name in MARKET_COVERAGE_SUMMARY}


def recorded_tables_times(work: Path):
    """(tables_started, tables_finished) as the job recorded them, or None.

    They are in the job manifest of the leg that wrote the tables, because the
    manifest is written after them and dataset.json before. None when no leg
    recorded both: the run wrote no tables, or it ran before #471. Were two legs
    to record them, the later finish is taken, as the tables on disk are the
    ones it wrote.
    """
    found = None
    for manifest in sorted(work.glob("manifests/year=*/month=*/*.json")):
        try:
            result = json.loads(manifest.read_text()).get("result") or {}
        except ValueError:
            continue
        started, finished = result.get("tables_started"), result.get("tables_finished")
        if started and finished and (found is None or finished > found[1]):
            found = (started, finished)
    return found


def data_day(work: Path, enriched: Path, env) -> str:
    """The path's month= segment cannot tell two runs apart, so index.json names the day.

    PYG_PUBLISH_DATA_DAY when it is set, then the day the job recorded, then the one
    day the source paths name. The job records the day it was told, which is how a
    run whose paths name two days, such as one reading the day before's snapshot, is
    published and pruned without the variable. Each has to be a day the paths name.
    """
    named = set()
    for manifest in sorted(work.glob("manifests/year=*/month=*/*.json")):
        try:
            paths = json.loads(manifest.read_text()).get("config", {}).get("source_paths") or []
        except ValueError:
            continue
        for path in paths:
            found = DAY_IN_PATH.search(path)
            if found:
                named.add("-".join(found.groups()))

    given, where = env.get("PYG_PUBLISH_DATA_DAY", "").strip(), "PYG_PUBLISH_DATA_DAY"
    if not given:
        given, where = recorded_day(enriched), "the day in dataset.json"
    if given:
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", given):
            raise Refused(f"{where} {given} is not YYYY-MM-DD")
        if named and given not in named:
            raise Refused(f"{where} is {given}, but the source paths "
                          f"name {', '.join(sorted(named))}")
        return given
    if len(named) != 1:
        raise Refused(f"the source paths name {len(named)} days "
                      f"({', '.join(sorted(named)) or 'none'}); set PYG_PUBLISH_DATA_DAY")
    return named.pop()


def notebook_labels(rd: Path) -> dict:
    """Graph name -> the notebook's name for the leg that built it. No artifact records it."""
    cells, labels, current = rd / "notebook-cells.txt", {}, None
    if not cells.exists():
        return labels
    with open(cells, errors="replace") as fh:
        for line in fh:
            if line.startswith("==="):
                heading = SUBMISSION.match(line)
                if heading:
                    current = heading.group(1)
            elif current and "PyG output:" in line:
                found = PT_OUTPUT.search(line)
                if found:
                    labels[found.group(1)] = current
    return labels


# --------------------------------------------------------------------------- #
# The published layout
# --------------------------------------------------------------------------- #

def files_under(folder: Path, published: str) -> list:
    """Every file below a folder, less Hadoop's .crc files and _temporary leftovers."""
    return [(f"{published}/{p.relative_to(folder).as_posix()}", p)
            for p in sorted(folder.rglob("*"))
            if p.is_file() and not p.name.endswith(".crc")
            and "_temporary" not in p.relative_to(folder).parts]


def plan(work: Path, period_dirs: str, graphs) -> list:
    """(published name, file on disk) for everything except index.json."""
    pyg = work / "pyg" / period_dirs
    items = []
    for graph in graphs:
        items.append((f"{graph}/hetero_data_{graph}.pt", pyg / f"hetero_data_{graph}.pt"))
        items += files_under(pyg / f"hetero_data_{graph}_metadata", graph)
        items += files_under(pyg / f"hetero_data_{graph}_node_index", f"{graph}/node_index")
    enriched = work / "enriched" / period_dirs
    if (enriched / "dataset.json").exists():
        items.append(("enriched/dataset.json", enriched / "dataset.json"))
    items += files_under(enriched / "triples", "enriched/triples")
    items += files_under(work / "manifests" / period_dirs, "manifests")
    return items


def tables_plan(work: Path, day: str) -> list:
    """(published name, file on disk) for one day of query tables.

    Names are relative to the dataset, so a table lands at
    ``{PYG_TABLES_ROOT}/{dataset}/{table}/day={day}/...`` -- outside the run
    folder, because the tables outlive the run. Runs expire at 21 days and the
    tables at a year, and S3 applies the SHORTEST expiration where two prefix
    rules overlap, so a table under the run's prefix would be deleted with it
    whatever the second rule said.

    graph/ is a triple store directory rather than Parquet. It is a tree of
    ordinary files and publishes like one.
    """
    root = work / TABLES
    if not root.is_dir():
        return []

    items = []
    for table in sorted(p for p in root.iterdir() if p.is_dir()):
        partition = table / f"day={day}"
        if partition.is_dir():
            items += files_under(partition, f"{table.name}/day={day}")
    return items


def tables_destination(env, dataset: str) -> str:
    root = env.get("PYG_TABLES_ROOT", "").strip().rstrip("/")
    if not root.startswith("s3://") or len(root) == len("s3://"):
        raise Refused(
            "this run wrote query tables; set PYG_TABLES_ROOT to "
            "s3://BUCKET/PREFIX to say where they go. They are published "
            "outside the run prefix because they outlive the run")
    return f"{root}/{dataset}"


def day_sources(run_sources, tables) -> list:
    """Every source the run read, and each feed whose table the day has."""
    feeds = {FEED_TABLES[table] for table in tables if table in FEED_TABLES}
    return sorted(set(run_sources) | feeds)


def day_marker(day: str, run_id: str, sources, items, market_coverage=None,
               tables_times=None) -> dict:
    """A day's marker, the same in the published tables and in the archive.

    day, run_id, published and sources are a contract another service reads; see
    documentation/reference/tables.md. market_coverage is recorded_coverage's
    summary, and the marker has the field only when the job recorded one.
    tables_times is recorded_tables_times', on the same terms. Its two fields
    follow run_id in the order things happened: the run started, wrote the
    tables, then published them.
    """
    tables = sorted({name.split("/", 1)[0] for name, _ in items})
    marker = {"day": day, "run_id": run_id}
    if tables_times is not None:
        marker["tables_started"], marker["tables_finished"] = tables_times
    marker["published"] = utc_now()
    marker["sources"] = day_sources(sources, tables)
    if market_coverage is not None:
        marker["market_coverage"] = market_coverage
    marker["tables"] = tables
    marker["files"] = len(items)
    return marker


def variant_entry(graph: str, labels: dict, in_graph: dict) -> dict:
    entry = {"path": f"{graph}/", "notebook_label": labels.get(graph)}
    if graph in in_graph:
        entry["sources_in_graph"] = in_graph[graph]
    return entry


def make_index(run_id, dataset, period, day, sources, rd, graphs, labels, items,
               tables=(), tables_root="", in_graph=None) -> dict:
    metadata = sorted({name.split("/", 1)[1] for name, _ in items
                       if name.count("/") == 1 and name.split("/", 1)[0] in graphs
                       and name.endswith(".json")})
    run_level = {"enriched": "enriched/triples/", "manifests": "manifests/"}
    if any(name == "enriched/dataset.json" for name, _ in items):
        run_level["dataset"] = "enriched/dataset.json"
    published_tables = sorted({name.split("/", 1)[0] for name, _ in tables})
    return {
        "run_id": run_id,
        "dataset": dataset,
        "time_period": period,
        "data_day": day,
        "sources": sources,
        "source_of_run": rd.name,
        "published": utc_now(),
        "note": "Graph folders are named for the artifact files. notebook_label is the "
                "notebook's name for the leg that built each one; no artifact records it. "
                "sources is what the run read; a variant's sources_in_graph is what "
                "reached that .pt.",
        "variants": {g: variant_entry(g, labels, in_graph or {}) for g in graphs},
        "run_level": run_level,
        "per_variant_files": metadata + ["hetero_data_<variant>.pt", "node_index/"],
        # Named here, published elsewhere. A consumer holding this index would
        # otherwise have no way to learn the tables exist, and the tables are
        # the part of a run that is still there a year later.
        "tables": {
            "root": f"{tables_root}/" if tables_root else "",
            "day": f"day={day}/" if published_tables else "",
            "published": published_tables,
            "note": "Node ids are day-scoped: edges from a day may only be "
                    "joined to that same day's nodes.",
        },
    }


def build_tree(tree: Path, items, index: dict, marker: str = INDEX) -> None:
    """Lay the files out as they will be published, as symlinks. aws s3 sync follows them.

    ``marker`` is the file that goes up last and says the publish finished --
    index.json for a run, a day's entry for the tables.
    """
    if tree.is_symlink():
        raise Refused(f"{tree} is a symlink; not clearing it")
    if tree.exists():
        shutil.rmtree(tree)  # symlinks and the marker only; rmtree does not follow the links
    for name, source in items:
        link = tree / name
        link.parent.mkdir(parents=True, exist_ok=True)
        link.symlink_to(source)
    (tree / marker).parent.mkdir(parents=True, exist_ok=True)
    (tree / marker).write_text(json.dumps(index, indent=2) + "\n")


def summarize(items, log: Log, marker: str = INDEX) -> None:
    groups = {}
    for name, source in items:
        folder = name.rsplit("/", 1)[0]
        count, size = groups.get(folder, (0, 0))
        groups[folder] = (count + 1, size + source.stat().st_size)
    width = max(len(folder) for folder in groups)
    for folder in sorted(groups):
        count, size = groups[folder]
        noun = "file " if count == 1 else "files"
        log(f"  {folder:<{width}}  {count:>4} {noun}  {size / 1e9:8.2f} GB")
    total = sum(size for _, size in groups.values())
    log(f"  {'total':<{width}}  {len(items):>4} files  {total / 1e9:8.2f} GB, plus {marker}")


# --------------------------------------------------------------------------- #
# The destination
# --------------------------------------------------------------------------- #

def aws(*args) -> subprocess.CompletedProcess:
    try:
        return subprocess.run(["aws", *args], capture_output=True, text=True)
    except FileNotFoundError:
        raise Refused("the aws CLI is not on PATH")


def aws_streamed(log: Log, echo: bool, *args):
    """Run aws, copying its output into the log as it comes. Returns (rc, lines)."""
    proc = subprocess.Popen(["aws", *args], stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, text=True)
    lines = []
    for line in proc.stdout:
        lines.append(line.rstrip())
        log("  " + lines[-1], echo=echo)
    return proc.wait(), lines


def published(dst: str) -> dict:
    """{name below dst: (size, checksum algorithm)} for what is already there."""
    bucket, _, prefix = dst[len("s3://"):].partition("/")
    prefix = prefix.rstrip("/") + "/"
    r = aws("s3api", "list-objects-v2", "--bucket", bucket, "--prefix", prefix,
            "--output", "json")
    if r.returncode != 0:
        raise Failed(f"cannot list {dst}/: {r.stderr.strip()}")
    try:
        body = json.loads(r.stdout) if r.stdout.strip() else {}
    except ValueError:
        raise Failed(f"cannot read the listing of {dst}/")
    return {obj["Key"][len(prefix):]: (obj["Size"], ",".join(obj.get("ChecksumAlgorithm") or []))
            for obj in body.get("Contents") or []}


def check_upload(items, tree: Path, dst: str, log: Log, marker: str = INDEX,
                 scope: str = "") -> bool:
    """Compare the destination's listing with the upload tree, name by name.

    ``scope`` narrows which of the destination's keys count as unexpected. A run
    prefix holds one run, so nothing there is out of scope. The tables root
    holds every day ever published, and the days this publish did not write are
    not extras -- they are the point.
    """
    want = {name: (tree / name).stat().st_size for name, _ in items}
    have = published(dst)
    if scope:
        have = {name: value for name, value in have.items() if scope in name}
    missing = sorted(set(want) - set(have))
    wrong = sorted(name for name in want if name in have and have[name][0] != want[name])
    extra = sorted(set(have) - set(want) - {marker})
    for label, names in (("missing", missing), ("wrong size", wrong),
                         ("not in the upload tree", extra)):
        for name in names[:20]:
            log(f"  {label}: {name}")
    if missing or wrong or extra:
        log(f"CHECK FAILED: {len(missing)} missing, {len(wrong)} wrong size, "
            f"{len(extra)} unexpected. {marker} was not written.")
        return False
    algorithms = sorted({have[name][1] for name in want if have[name][1]})
    carrying = sum(1 for name in want if have[name][1])
    log(f"check ok: all {len(want)} files are there at the right size; {carrying} carry "
        f"an S3 checksum ({', '.join(algorithms) or 'none'})")
    return True


def publish_tables(rd: Path, items, dst: str, day: str, run_id: str, sources,
                   upload: bool, log: Log, market_coverage=None,
                   tables_times=None) -> int:
    """Send one day of tables to the tables root. Returns an exit code.

    Its own destination, its own guard and its own completion marker, because
    the run's are all keyed by run id and these are keyed by day -- two runs
    over the same day publish the same day, and a run publishing a second day
    must not be refused for having published a first.

    The guard refuses a day that already finished. It is not caution: the
    destination takes writes and listings but not DELETES, so a rewritten day
    whose part-file count went down would leave the extra old parts in place,
    and a reader would see their rows twice. An unfinished day has no marker
    and resumes normally.
    """
    marker = f"{TABLES_MARKER}/{day}.json"
    tree = rd / TABLES_TREE
    index = day_marker(day, run_id, sources, items, market_coverage, tables_times)
    build_tree(tree, items, index, marker)

    log(f"tables tree {tree}:")
    summarize(items, log, marker)
    log(f"sources: {', '.join(index['sources'])}")
    log(f"to   {dst}/")

    # A listing that fails raises Failed, not Refused: the run may already be up by
    # now, and only the caller knows whether it is.
    already = published(dst)
    if marker in already:
        raise Refused(
            f"{dst}/{marker} already exists, so this day's tables are already "
            f"published. The destination has no delete, so a day cannot be "
            f"rewritten in place")

    # No --size-only, unlike the run sync. A day is written once, but an
    # interrupted publish can leave a part file short, and size alone would
    # call a truncated object done.
    sync = ["s3", "sync", str(tree), f"{dst}/", "--exclude", marker,
            "--no-progress"]
    if not upload:
        rc, lines = aws_streamed(log, False, *sync, "--dryrun")
        if rc != 0:
            raise Refused(f"aws s3 sync --dryrun failed for the tables (rc={rc})")
        count = sum(1 for line in lines if line.startswith("(dryrun) upload:"))
        log(f"dry run: {count} table files would be uploaded, then {marker}.")
        return 0

    log("uploading the tables")
    rc, _ = aws_streamed(log, True, *sync)
    if rc != 0:
        log(f"TABLE UPLOAD FAILED (rc={rc}). {marker} was not written. "
            f"Running again resumes.")
        return 1
    if not check_upload(items, tree, dst, log, marker, scope=f"day={day}/"):
        return 1
    r = aws("s3", "cp", str(tree / marker), f"{dst}/{marker}", "--no-progress")
    if r.returncode != 0:
        log(f"{marker} upload failed: {r.stderr.strip()}")
        return 1
    log(f"published {len(items)} table files to {dst}/")
    return 0


def day_published_by(items, dst: str, day: str):
    """Who published the day's tables: None when its marker is not listed, "this
    run" when every file this run wrote for the day is listed at its size, and
    "another run" otherwise. A part file's name carries the id of the write that
    made it, so another run's parts never pass for this run's.
    """
    have = published(dst)
    if f"{TABLES_MARKER}/{day}.json" not in have:
        return None
    mine = all(have.get(name, (None,))[0] == path.stat().st_size for name, path in items)
    return "this run" if mine else "another run"


def tables_unless_published(rd: Path, items, dst: str, day: str, run_id: str, sources,
                            upload: bool, log: Log, market_coverage=None,
                            tables_times=None) -> int:
    """publish_tables, unless the day's tables are already published. A day is
    published once, so they are skipped then, and the log says by whom."""
    who = day_published_by(items, dst, day)
    if who is None:
        return publish_tables(rd, items, dst, day, run_id, sources, upload, log,
                              market_coverage, tables_times)
    if who == "this run":
        log(f"the day's tables are already at {dst}/: this run sent them before its "
            f"graph build finished. They are not sent again.")
    else:
        log(f"the day's tables are already at {dst}/: another run of {day} sent them. "
            f"A day is published once, so this run's tables are not sent, and the "
            f"day's .pt and tables come from different runs.")
    return 0


def publish_day_tables(rd: Path, env, log: Log) -> int:
    """Send the day's tables before the run has finished. Returns an exit code.

    Needs only what the leg that writes the tables leaves: no .pt, no run.done.
    That leg's job manifest is written after the tables, so the times it records
    are what say the tables are complete, and without them nothing is sent.
    """
    run_id, work = read_run(rd)
    times = recorded_tables_times(work)
    if times is None:
        raise Refused("no leg has recorded writing the tables yet: the job manifest of "
                      "the leg that writes them names tables_started and "
                      "tables_finished once they are complete")
    year, month = find_period(work, "enriched")
    enriched = work / "enriched" / f"year={year}/month={month}"
    dataset, sources = dataset_name(enriched, f"{year}-{month}", env)
    day = data_day(work, enriched, env)
    tables = tables_plan(work, day)
    if not tables:
        raise Refused(f"the run wrote no tables for day={day}")
    if not sources:
        raise Refused(f"the run recorded no sources in {enriched / 'dataset.json'}, "
                      "so the day's marker could not say what its tables hold")
    dst = tables_destination(env, dataset)

    log(f"run {run_id}, the tables for {day}, dataset {dataset}, before the run has finished")
    log(f"from {work / TABLES}")
    return tables_unless_published(rd, tables, dst, day, run_id, sources, True, log,
                                   recorded_coverage(enriched), times)


def publish(rd: Path, upload: bool, env, log: Log) -> int:
    run_id, work = read_run(rd)
    check_succeeded(rd)
    year, month = find_period(work)
    period_dirs = f"year={year}/month={month}"
    pyg, enriched = work / "pyg" / period_dirs, work / "enriched" / period_dirs
    if not (enriched / "triples" / "_SUCCESS").exists():
        raise Refused(f"{enriched / 'triples'} has no _SUCCESS")
    graphs = find_graphs(pyg)
    dataset, sources = dataset_name(enriched, f"{year}-{month}", env)
    coverage = recorded_coverage(enriched)
    times = recorded_tables_times(work)
    day = data_day(work, enriched, env)
    dst = f"{publish_root(env)}/{dataset}/{period_dirs}/{run_id}"

    # Resolved before anything is written: a run that produced tables and has
    # nowhere to send them should say so at the prompt, not after the .pt is up.
    tables = tables_plan(work, day)
    tables_dst = tables_destination(env, dataset) if tables else ""
    if tables and not sources:
        raise Refused(f"the run recorded no sources in {enriched / 'dataset.json'}, "
                      "so the day's marker could not say what its tables hold")

    log(f"run {run_id}, sources from {day}, dataset {dataset}, graphs: {', '.join(graphs)}")
    log(f"from {work}")
    log(f"to   {dst}/")
    if tables:
        log(f"and  {tables_dst}/ ({len(tables)} table files for day={day})")

    # Listed before the checks below, so finishing a publish whose run is already up
    # does not hash every .pt again.
    try:
        already = published(dst)
    except Failed as why:
        raise Refused(str(why))
    if INDEX in already:
        if not tables:
            raise Refused(f"{dst}/{INDEX} already exists, so this run is already published")
        # A finished run folder is never sent again. What can still be missing is its
        # tables, when they failed after the run went up.
        log(f"{dst}/{INDEX} already exists, so the run is published. Resuming its tables.")
        try:
            rc = publish_tables(rd, tables, tables_dst, day, run_id, sources, upload, log,
                                coverage, times)
        except Failed as why:
            raise Refused(str(why))  # nothing has been sent yet
        if not upload:
            log("Run again with --upload to publish.")
        return rc

    # Before the checksums, which read every .pt in full.
    for graph in graphs:
        check_graph_day(pyg, graph, day)
    log("checking the graph files against checksums.json")
    for graph in graphs:
        check_graph(pyg, graph, log)

    items = plan(work, period_dirs, graphs)
    tree = rd / TREE
    build_tree(tree, items, make_index(run_id, dataset, f"{year}-{month}", day, sources,
                                       rd, graphs, notebook_labels(rd), items,
                                       tables, tables_dst, graph_sources(pyg, graphs)))
    log(f"upload tree {tree}:")
    summarize(items, log)
    if already:
        log(f"{len(already)} files are already at the destination; "
            "those at the right size are skipped")

    sync = ["s3", "sync", str(tree), f"{dst}/", "--size-only", "--exclude", INDEX,
            "--no-progress"]
    if not upload:
        rc, lines = aws_streamed(log, False, *sync, "--dryrun")
        if rc != 0:
            raise Refused(f"aws s3 sync --dryrun failed (rc={rc}); see publish.log")
        count = sum(1 for line in lines if line.startswith("(dryrun) upload:"))
        log(f"dry run: {count} files would be uploaded, then index.json. Nothing was written.")
        if tables:
            try:
                tables_unless_published(rd, tables, tables_dst, day, run_id, sources, False,
                                        log, coverage, times)
            except Failed as why:
                raise Refused(str(why))
        log("Run again with --upload to publish.")
        return 0

    log("uploading")
    rc, _ = aws_streamed(log, True, *sync)
    if rc != 0:
        log(f"UPLOAD FAILED (rc={rc}). index.json was not written. Running again resumes.")
        return 1
    if not check_upload(items, tree, dst, log):
        return 1
    r = aws("s3", "cp", str(tree / INDEX), f"{dst}/{INDEX}", "--no-progress")
    if r.returncode != 0:
        log(f"index.json upload failed: {r.stderr.strip()}")
        return 1
    if published(dst).get(INDEX, (None,))[0] != (tree / INDEX).stat().st_size:
        log("index.json does not show up in the listing at the right size")
        return 1
    log(f"published {dst}/")

    # After the run, and reported separately: the run is published either way, and
    # a table failure must not read as "the run did not go up". A tables root that
    # cannot be listed is a failure that running again resumes (1). A day already
    # published, by this run before its build finished or by another run of the day,
    # is skipped (#473).
    if tables:
        try:
            rc = tables_unless_published(rd, tables, tables_dst, day, run_id, sources, True,
                                         log, coverage, times)
        except Refused as why:
            log(f"the tables were refused: {why}")
            rc = 2
        except Failed as why:
            log(f"the tables failed: {why}. Running again resumes them.")
            rc = 1
        if rc != 0:
            log(f"the run is published at {dst}/, but its tables are not")
            return rc
    return 0


def publish_root(env) -> str:
    root = env.get("PYG_PUBLISH_ROOT", "").strip().rstrip("/")
    if not root.startswith("s3://") or len(root) == len("s3://"):
        raise Refused("set PYG_PUBLISH_ROOT to s3://BUCKET/PREFIX")
    return root


def check_published(rd: Path, env) -> int:
    """0 when the destination lists the run's index.json, and the day marker too when
    the run wrote tables. 1 when it does not, or the listing fails. Only lists.

    A prune should ask this rather than read publish.done: a publish run again on a
    finished run is refused, and publish.done then holds that refusal.
    """
    run_id, work = read_run(rd)
    year, month = find_period(work)
    period_dirs = f"year={year}/month={month}"
    enriched = work / "enriched" / period_dirs
    dataset, _ = dataset_name(enriched, f"{year}-{month}", env)
    day = data_day(work, enriched, env)
    wanted = [(f"{publish_root(env)}/{dataset}/{period_dirs}/{run_id}", INDEX)]
    if tables_plan(work, day):
        wanted.append((tables_destination(env, dataset), f"{TABLES_MARKER}/{day}.json"))
    for where, marker in wanted:
        try:
            listed = published(where)
        except Failed as why:
            print(f"not confirmed: {why}")
            return 1
        if marker not in listed:
            print(f"not published: {where}/{marker} is not listed")
            return 1
    print("published: " + ", ".join(f"{where}/{marker}" for where, marker in wanted))
    return 0


# --------------------------------------------------------------------------- #
# The local archive
# --------------------------------------------------------------------------- #

def archive_copy(source: Path, target: Path) -> int:
    """Copy one file as a real file. Returns the bytes written, 0 when it is already
    there at the right size.

    Written under a temporary name, synced, then renamed, so a copy that stops never
    leaves a short file under the real name, and a file there at the right size is
    whole.
    """
    size = source.stat().st_size
    if target.is_file() and not target.is_symlink() and target.stat().st_size == size:
        return 0
    target.parent.mkdir(parents=True, exist_ok=True)
    partial = target.with_name(f".{target.name}.partial")
    with open(source, "rb") as src, open(partial, "wb") as dst:
        shutil.copyfileobj(src, dst, 16 << 20)
        dst.flush()
        os.fsync(dst.fileno())
    os.replace(partial, target)
    return size


def sha256_on_disk(path: Path) -> str:
    """The sha256 of what the drive holds, not of the page cache the copy just filled."""
    if hasattr(os, "posix_fadvise"):
        fd = os.open(path, os.O_RDONLY)
        try:
            os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
        finally:
            os.close(fd)
    return sha256(path)


def archived_run_folders(root: Path, dataset: str, run_id: str) -> list:
    return sorted(p for p in (root / ARCHIVE_RUNS / dataset).glob(f"year=*/month=*/{run_id}")
                  if p.is_dir())


def remove_tree(folder: Path, stop: Path) -> None:
    """Remove a folder, then each parent it leaves empty, up to stop."""
    shutil.rmtree(folder)
    parent = folder.parent
    while parent != stop and parent.is_dir() and not any(parent.iterdir()):
        parent.rmdir()
        parent = parent.parent


def remove_archived_day(root: Path, dataset: str, day: str, log: Log) -> None:
    """Take one day out of the archive: its marker first, so a removal that stops
    partway leaves a day plainly unfinished, then its tables, then the run it names."""
    tables_root = root / ARCHIVE_TABLES / dataset
    marker = tables_root / TABLES_MARKER / f"{day}.json"
    run_id = ""
    if marker.exists():
        try:
            run_id = str(json.loads(marker.read_text()).get("run_id") or "")
        except ValueError:
            pass
        marker.unlink()
    for partition in sorted(tables_root.glob(f"*/day={day}")):
        remove_tree(partition, tables_root)
    if RUN_ID_NAME.fullmatch(run_id):
        for folder in archived_run_folders(root, dataset, run_id):
            remove_tree(folder, root / ARCHIVE_RUNS / dataset)
    log(f"  removed {day} from the archive, with run {run_id or '(not named)'}")


def trim_archive(root: Path, dataset: str, keep_days: int, log: Log) -> None:
    """Keep the newest keep_days days that have a marker; take out the rest."""
    markers = sorted((p for p in (root / ARCHIVE_TABLES / dataset / TABLES_MARKER).glob("*.json")
                      if re.fullmatch(r"\d{4}-\d{2}-\d{2}\.json", p.name)), reverse=True)
    older = markers[keep_days:]
    for marker in older:
        remove_archived_day(root, dataset, marker.name[:-len(".json")], log)
    log(f"the archive keeps the newest {keep_days} days: {len(markers) - len(older)} kept, "
        f"{len(older)} removed")


def check_archive(items, run_dst: Path, table_items, tables_dst: Path, pyg: Path,
                  graphs, log: Log) -> None:
    """Every file by size, then each .pt and metadata file read back against checksums.json."""
    for base, listed in ((run_dst, items), (tables_dst, table_items)):
        for name, source in listed:
            target = base / name
            if not target.is_file() or target.stat().st_size != source.stat().st_size:
                raise Failed(f"{target} is missing or the wrong size")
    checked = 0
    for graph in graphs:
        meta = pyg / f"hetero_data_{graph}_metadata"
        for name, want in json.loads((meta / CHECKSUMS).read_text())["artifacts"].items():
            target = run_dst / graph / name.rsplit("/", 1)[-1]
            if sha256_on_disk(target) != want["sha256"]:
                raise Failed(f"{target} does not match its sha256 in checksums.json")
            checked += 1
    log(f"check ok: all {len(items) + len(table_items)} files are there at the right size; "
        f"{checked} read back match checksums.json")


def archive(rd: Path, root: Path, env, log: Log, keep_days=None) -> int:
    """Copy a finished run into the archive at root. Returns an exit code."""
    # An unmounted drive leaves no root, and that has to fail the step, not land the
    # copy on whatever disk holds the mount point.
    if not root.is_dir():
        raise Refused(f"the archive root {root} is not there; is its drive mounted?")
    run_id, work = read_run(rd)
    check_succeeded(rd)
    year, month = find_period(work)
    period_dirs = f"year={year}/month={month}"
    pyg, enriched = work / "pyg" / period_dirs, work / "enriched" / period_dirs
    if not (enriched / "triples" / "_SUCCESS").exists():
        raise Refused(f"{enriched / 'triples'} has no _SUCCESS")
    graphs = find_graphs(pyg)
    dataset, sources = dataset_name(enriched, f"{year}-{month}", env)
    day = data_day(work, enriched, env)
    table_items = tables_plan(work, day)
    if table_items and not sources:
        raise Refused(f"the run recorded no sources in {enriched / 'dataset.json'}, "
                      "so the day's marker could not say what its tables hold")
    items = [(name, path) for name, path in plan(work, period_dirs, graphs)
             if not name.startswith("enriched/")]
    run_dst = root / ARCHIVE_RUNS / dataset / period_dirs / run_id
    tables_dst = root / ARCHIVE_TABLES / dataset
    marker = tables_dst / TABLES_MARKER / f"{day}.json"

    log(f"run {run_id}, day {day}, dataset {dataset}, graphs: {', '.join(graphs)}")
    log(f"from {work}")
    log(f"to   {run_dst}/")
    log(f"and  {tables_dst}/ ({len(table_items)} table files for day={day})")

    held = ""
    if marker.exists():
        try:
            held = str(json.loads(marker.read_text()).get("run_id") or "")
        except ValueError:
            held = ""
    whole = held == run_id and all(
        (base / name).is_file() and (base / name).stat().st_size == path.stat().st_size
        for base, listed in ((run_dst, items), (tables_dst, table_items))
        for name, path in listed)
    try:
        if whole:
            log(f"{marker} already names this run and every file is there; nothing to copy")
        else:
            for graph in graphs:
                check_graph_day(pyg, graph, day)
            log("checking the graph files against checksums.json")
            for graph in graphs:
                check_graph(pyg, graph, log)
            if held:
                log(f"{marker} names run {held}; replacing that day's copy")
                remove_archived_day(root, dataset, day, log)
            else:
                # Left by a copy that stopped, of this run or of another run of the day.
                # A day's tables are rewritten whole, so no part file of another run
                # stays beside this run's to be read twice.
                for partition in sorted(tables_dst.glob(f"*/day={day}")):
                    remove_tree(partition, tables_dst)
            copied = 0
            for name, source in items:
                copied += archive_copy(source, run_dst / name)
            for name, source in table_items:
                copied += archive_copy(source, tables_dst / name)
            log(f"copied {copied / 1e9:.2f} GB")
            check_archive(items, run_dst, table_items, tables_dst, pyg, graphs, log)
            marker.parent.mkdir(parents=True, exist_ok=True)
            partial = marker.with_name(f".{marker.name}.partial")
            with open(partial, "w") as fh:
                fh.write(json.dumps(day_marker(day, run_id, sources, table_items,
                                               recorded_coverage(enriched),
                                               recorded_tables_times(work)),
                                    indent=2) + "\n")
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(partial, marker)
            log(f"archived {day}: {len(items)} run files and {len(table_items)} table files, "
                f"then {marker}")
        if keep_days:
            trim_archive(root, dataset, keep_days, log)
    except OSError as why:
        raise Failed(f"{why}. Running again finishes the copy")
    return 0


def check_archived(rd: Path, root: Path, env) -> int:
    """0 when the archive holds the run's day: its marker, and the run folder the marker
    names, which may be another run of the same day. 1 when it does not. Writes nothing.

    The archive keeps days, not runs, so a run whose day a later run of it replaced
    is archived in that sense, and a prune may remove it.
    """
    run_id, work = read_run(rd)
    year, month = find_period(work)
    enriched = work / "enriched" / f"year={year}/month={month}"
    dataset, _ = dataset_name(enriched, f"{year}-{month}", env)
    day = data_day(work, enriched, env)
    marker = root / ARCHIVE_TABLES / dataset / TABLES_MARKER / f"{day}.json"
    try:
        named = str(json.loads(marker.read_text()).get("run_id") or "")
    except (OSError, ValueError):
        print(f"not archived: no readable {marker}")
        return 1
    if not RUN_ID_NAME.fullmatch(named) or not archived_run_folders(root, dataset, named):
        print(f"not archived: {marker} names run '{named}', whose folder is not there")
        return 1
    print(f"archived: {marker}, run {named}")
    return 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="Publish a finished cluster run. Without --upload, --upload-tables "
                    "or --archive nothing is written.")
    parser.add_argument("run_dir")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--upload", action="store_true", help="write to the destination")
    mode.add_argument("--upload-tables", action="store_true",
                      help="write only the day's tables, once the leg that writes them "
                           "has finished; the run need not have")
    mode.add_argument("--published", action="store_true",
                      help="only say whether the run is published; exit 0 if it is")
    mode.add_argument("--archive", metavar="ROOT",
                      help="copy the run into the local archive at ROOT, as real files")
    mode.add_argument("--archived", metavar="ROOT",
                      help="only say whether the archive at ROOT holds the run's day; "
                           "exit 0 if it does")
    parser.add_argument("--keep-days", type=int, metavar="N",
                        help="with --archive: then keep only the newest N days there")
    args = parser.parse_args(argv)
    if args.keep_days is not None and (args.archive is None or args.keep_days < 1):
        parser.error("--keep-days takes a number of days, 1 or more, and goes with --archive")

    rd = Path(args.run_dir).expanduser().resolve()
    if not rd.is_dir():
        print(f"no such run directory: {rd}", file=sys.stderr)
        return 2
    if args.published:
        try:
            return check_published(rd, os.environ)
        except Refused as why:
            print(f"cannot tell: {why}")
            return 2
    if args.archived is not None:
        try:
            return check_archived(rd, Path(args.archived).expanduser(), os.environ)
        except Refused as why:
            print(f"cannot tell: {why}")
            return 2
    log = Log(rd / "publish.log")
    if args.archive is not None:
        log(f"==== archive to {args.archive} started {utc_now()} ====")
        try:
            rc = archive(rd, Path(args.archive).expanduser(), os.environ, log, args.keep_days)
        except Refused as why:
            log(f"NOT ARCHIVED: {why}")
            rc = 2
        except Failed as why:
            log(f"ARCHIVE FAILED: {why}")
            rc = 1
        log(f"==== finished rc={rc} {utc_now()} ====")
        return rc
    if args.upload_tables:
        log(f"==== tables upload started {utc_now()} ====")
        try:
            rc = publish_day_tables(rd, os.environ, log)
        except Refused as why:
            log(f"TABLES NOT PUBLISHED: {why}")
            rc = 2
        except Failed as why:
            log(f"TABLES FAILED: {why}")
            rc = 1
        (rd / TABLES_DONE).write_text(f"{rc}\n")
        log(f"==== finished rc={rc} {utc_now()} ====")
        return rc
    log(f"==== {'upload' if args.upload else 'dry run'} started {utc_now()} ====")
    try:
        rc = publish(rd, args.upload, os.environ, log)
    except Refused as why:
        log(f"NOT PUBLISHED: {why}")
        rc = 2
    except Failed as why:
        log(f"FAILED: {why}")
        rc = 1
    if args.upload:
        (rd / "publish.done").write_text(f"{rc}\n")
    log(f"==== finished rc={rc} {utc_now()} ====")
    return rc


if __name__ == "__main__":
    sys.exit(main())
