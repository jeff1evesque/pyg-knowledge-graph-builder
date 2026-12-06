"""Pin what `bin/daily_run.sh` does with a day: which day it builds, when it skips the
day, and what it may delete afterwards.

WHY THIS IS WORTH A TEST
------------------------
Nobody watches this script run, and two of its possible mistakes would pass unseen:
a prune that removes a run whose upload failed deletes the only copy of that run, and
a late upstream write reported as a failure teaches everyone to ignore the failures.
It also removes files from places runs started by hand use too, so what it may remove
is pinned as closely as what it builds.

HOW
---
The script runs for real against a fake checkout. The launcher, staging, memory and
publish scripts in it are stubs that record what they were asked, and aws, curl, ssh,
git, ip and hostname are stub binaries. The fake S3 is a folder, as in
tests/test_publish_run.py, and the mirror is a folder standing for this node's disk,
so nothing here touches a cluster, a bucket or the network.
"""

import datetime
import fcntl
import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
DAILY = REPO_ROOT / "bin" / "daily_run.sh"

RUN_ID = "20261001T043000Z"
LOCAL = "node-a"
REMOTE = "node-b"
IDLE = json.dumps({"workers": [{"state": "ALIVE"}, {"state": "ALIVE"}], "activeapps": []})

pytestmark = [
    pytest.mark.launcher,
    pytest.mark.skipif(shutil.which("flock") is None,
                       reason="the script takes a per-schedule lock with flock"),
]

STUB_AWS = '''#!/usr/bin/env python3
import json, os, sys
from pathlib import Path

args = sys.argv[1:]
with open(os.path.join(os.environ["FAKE_CALLS"], "aws.txt"), "a") as fh:
    fh.write(" ".join(args) + "\\n")
if args[:2] != ["s3api", "list-objects-v2"]:
    sys.exit(f"stub aws: no case for {args}")
bucket = Path(os.environ["FAKE_S3"]) / args[args.index("--bucket") + 1]
prefix = args[args.index("--prefix") + 1]
keys = sorted(p.relative_to(bucket).as_posix() for p in bucket.rglob("*")
              if p.is_file()) if bucket.exists() else []
print(json.dumps({"Contents": [{"Key": k} for k in keys if k.startswith(prefix)]}))
'''

# Reads the run directory's env.sh the way bin/run_cluster_notebook.sh does, and leaves
# the files that it and the recorder leave.
STUB_LAUNCHER = '''#!/usr/bin/env bash
printf "%s\\n" "$*" >> "$FAKE_CALLS/launcher.txt"
rd="${@: -1}"
day="$2"
export PYG_RUN_DIR="$rd" PYG_DATA_YEAR="${day:0:4}" PYG_DATA_MONTH="${day:5:2}" PYG_DATA_DAY="${day:8:2}"
. "$rd/env.sh"
printf "%s\\n" "$PYG_SOURCE_PATHS" > "$FAKE_CALLS/launcher-sources.txt"
printf "%s\\n" "${PYG_PUBLISH_DATA_DAY:-}" > "$FAKE_CALLS/launcher-day.txt"
printf "%s\\n" "${PYG_STAGE_ENABLED:-}" > "$FAKE_CALLS/launcher-stage-enabled.txt"
printf "%s\\n" "${PYG_STALL_KEEP_WAITING:-}" > "$FAKE_CALLS/launcher-keep-waiting.txt"
mkdir -p "$PYG_WORK_DIR"
printf "run id      : %s\\nwork dir    : %s\\n" "$RUN_ID" "$PYG_WORK_DIR" > "$rd/run-config.txt"
if [ -n "${FAKE_DATASET_JSON:-}" ]; then
  enriched="$PYG_WORK_DIR/enriched/year=$PYG_DATA_YEAR/month=$PYG_DATA_MONTH"
  mkdir -p "$enriched" && printf "%s" "$FAKE_DATASET_JSON" > "$enriched/dataset.json"
fi
[ -z "${FAKE_STALLS_CAPTURED:-}" ] || printf "%s\\n" "$FAKE_STALLS_CAPTURED" > "$rd/stalls-captured"
if [ -n "${FAKE_TABLES_WRITTEN:-}" ]; then
  # The tables leg's job manifest, written after the tables. Then the build leg, which
  # goes on until the day's tables were tried, or 20 seconds pass.
  manifests="$PYG_WORK_DIR/manifests/year=$PYG_DATA_YEAR/month=$PYG_DATA_MONTH"
  mkdir -p "$manifests"
  printf '{"result": {"tables_started": "a", "tables_finished": "b"}}' \\
    > "$manifests/enrichment_only_1.json"
  for _ in $(seq 200); do
    [ -e "$rd/tables-tried" ] && break
    sleep 0.1
  done
  [ -e "$rd/tables-tried" ] && echo yes > "$FAKE_CALLS/tables-tried-during-run.txt"
fi
echo "${FAKE_RUN_RC:-0}" > "$rd/run.done"
'''

# Stands in for bin/stage_sources.sh on this node: each source it is given appears in
# the mirror, as a download would leave it.
STUB_STAGE = '''#!/usr/bin/env bash
printf "%s\\n" "$*" >> "$FAKE_CALLS/stage.txt"
[ -z "${FAKE_STAGE_SAYS:-}" ] || printf "%s\\n" "$FAKE_STAGE_SAYS"
[ "${FAKE_STAGE_RC:-0}" = 0 ] || exit "$FAKE_STAGE_RC"
IFS=, read -ra uris <<< "$2"
for uri in "${uris[@]}"; do
  rest="${uri#*://}"
  path="$PYG_LOCAL_SOURCE_ROOT/${rest%/}"
  if [[ "$uri" == */ ]]; then
    mkdir -p "$path" && touch "$path/snapshot-01.parquet"
  else
    mkdir -p "${path%/*}" && touch "$path"
  fi
done
'''

# A run counts as listed at the destination once an upload of it has succeeded, and as
# in the archive once an archive of it has.
STUB_PUBLISH = '''import os, sys
from pathlib import Path

rd, mode = Path(sys.argv[1]), sys.argv[2]
with open(os.path.join(os.environ["FAKE_CALLS"], "publish.txt"), "a") as fh:
    fh.write(f"{rd.name} {mode}\\n")
if os.environ.get("PYG_PUBLISH_DATA_DAY"):
    with open(os.path.join(os.environ["FAKE_CALLS"], "publish-day.txt"), "a") as fh:
        fh.write(f"{rd.name} {mode} {os.environ['PYG_PUBLISH_DATA_DAY']}\\n")
if mode == "--upload":
    rc = int(os.environ.get("FAKE_PUBLISH_RC", "0"))
    if rc == 0:
        (rd / "listed").touch()
    sys.exit(rc)
if mode == "--upload-tables":
    (rd / "tables-tried").touch()
    sys.exit(int(os.environ.get("FAKE_TABLES_RC", "0")))
if mode == "--archive":
    with open(os.path.join(os.environ["FAKE_CALLS"], "archive.txt"), "a") as fh:
        fh.write(" ".join(sys.argv[2:]) + "\\n")
    rc = int(os.environ.get("FAKE_ARCHIVE_RC", "0"))
    if rc == 0:
        (rd / "archived").touch()
    sys.exit(rc)
if mode == "--archived":
    sys.exit(0 if (rd / "archived").exists() else 1)
sys.exit(0 if mode == "--published" and (rd / "listed").exists() else 1)
'''

STUB_MEM = '''import os, sys

with open(os.path.join(os.environ["FAKE_CALLS"], "mem.txt"), "a") as fh:
    fh.write(" ".join(sys.argv[1:]) + "\\n")
sys.exit(int(os.environ.get("FAKE_MEM_RC", "0")))
'''


def _script(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    path.chmod(0o755)
    return path


def _stub(path: Path, body: str) -> Path:
    return _script(path, "#!/usr/bin/env bash\n" + body)


class Schedule:
    """A schedule directory, a fake checkout, a work root, a mirror, a fake S3 and stubs."""

    def __init__(self, tmp_path: Path, lag: int = 1, retain: int = 2):
        self.tmp = tmp_path
        self.sd = tmp_path / "schedule"
        self.sd.mkdir()
        self.repo = tmp_path / "repo"
        self.work_root = tmp_path / "work"
        self.work_root.mkdir()
        self.mirror = tmp_path / "mirror"
        self.s3 = tmp_path / "s3"
        self.s3.mkdir()
        self.calls = tmp_path / "calls"
        self.calls.mkdir()
        self.bin = tmp_path / "stubbin"

        _script(self.repo / "bin" / "run_cluster_notebook.sh", STUB_LAUNCHER)
        _script(self.repo / "bin" / "stage_sources.sh", STUB_STAGE)
        _script(self.repo / "bin" / "publish_run.py", STUB_PUBLISH)
        _script(self.repo / "bin" / "mem_reclaim.py", STUB_MEM)
        _stub(self.repo / "runner", "exit 0\n")

        _script(self.bin / "aws", STUB_AWS)
        _stub(self.bin / "curl", 'printf "%s" "${FAKE_MASTER_JSON:-}"\n')
        # The other node: what it is asked to run is recorded, and nothing is run.
        _stub(self.bin / "ssh", 'printf "%s\\n" "$*" >> "$FAKE_CALLS/ssh.txt"\n'
                               '{ cat; echo "--- end of input"; } >> "$FAKE_CALLS/ssh-stdin.txt"\n'
                               'case " $* " in *" python3 "*) exit "${FAKE_MEM_RC:-0}" ;; esac\n')
        _stub(self.bin / "git", 'case " $* " in\n'
                                '  *" status "*) printf "%s" "${FAKE_GIT_STATUS:-}" ;;\n'
                                '  *" rev-parse "*) echo abc1234 ;;\n'
                                '  *) exit 1 ;;\n'
                                'esac\n')
        _stub(self.bin / "ip", f'echo "1: eth0    inet {LOCAL}/24 scope global eth0"\n')
        _stub(self.bin / "hostname", f"echo {LOCAL}\n")

        day = "year=${PYG_DATA_YEAR:?}/month=${PYG_DATA_MONTH}"
        (self.sd / "env.sh").write_text("\n".join([
            f'export PYG_REPO_ROOT="{self.repo}"',
            f'export PYG_WORK_DIR="{self.work_root}/${{RUN_ID:?set RUN_ID first}}"',
            "export SPARK_MASTER_URL=spark://MASTER-HOST:7077",
            f"export PYG_STAGE_NODES={LOCAL},{REMOTE}",
            f'export PYG_RUNNER_PYTHON="{self.repo}/runner"',
            "export PYG_INPUT_MODE=local",
            f'export PYG_LOCAL_SOURCE_ROOT="{self.mirror}"',
            "export PYG_SOURCE_PATHS="
            f'"s3a://bucket/raw/source=a/{day}/${{PYG_DATA_DAY}}.snappy.parquet,'
            f's3a://bucket/quotes/{day}/day=${{PYG_DATA_DAY}}/"',
            'export PYG_YEARLY_SOURCE_PREFIXES="s3a://bucket/raw/source=b/feed=x/"',
            'export PYG_TIME_PERIOD="${PYG_DATA_YEAR}-${PYG_DATA_MONTH}"',
            "export PYG_PUBLISH_ROOT=s3://bucket/runs",
            "export PYG_MEMFREE_GATE_GB=90",
            f"export PYG_SCHEDULE_DATA_LAG_DAYS={lag}",
            f"export PYG_SCHEDULE_RETAIN_RUNS={retain}",
            "export PYG_SCHEDULE_IDLE_WAIT_SECONDS=0",
            "export PYG_SCHEDULE_RETRY_SECONDS=0",
        ]) + "\n")

    def put(self, key: str) -> None:
        path = self.s3 / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"x")

    def add_sources(self, day: str, years=(2025,)) -> None:
        """Everything env.sh names for the day: a day file, a day directory, and the
        yearly files."""
        y, m, d = day.split("-")
        self.put(f"bucket/raw/source=a/year={y}/month={m}/{d}.snappy.parquet")
        self.put(f"bucket/quotes/year={y}/month={m}/day={d}/snapshot-01.parquet")
        for year in years:
            self.put(f"bucket/raw/source=b/feed=x/{year}.snappy.parquet")

    def add_old_run(self, run_id: str, published: bool = True, work_dir=None,
                    archived: bool = False) -> Path:
        """An earlier day's run, as this script and the launcher leave it."""
        rd = self.sd / "runs" / run_id
        rd.mkdir(parents=True)
        work = Path(work_dir) if work_dir is not None else self.work_root / run_id
        work.mkdir(parents=True, exist_ok=True)
        (rd / "run-config.txt").write_text(f"run id      : {run_id}\nwork dir    : {work}\n")
        if published:
            (rd / "listed").touch()
        if archived:
            (rd / "archived").touch()
        return work

    def set_archive(self, days=None) -> Path:
        """An archive root, on a drive that is there, named in env.sh."""
        root = self.tmp / "drive" / "archive"
        root.mkdir(parents=True, exist_ok=True)
        lines = [f'export PYG_SCHEDULE_ARCHIVE_ROOT="{root}"']
        if days is not None:
            lines.append(f"export PYG_SCHEDULE_ARCHIVE_DAYS={days}")
        with open(self.sd / "env.sh", "a") as fh:
            fh.write("\n".join(lines) + "\n")
        return root

    def run(self, *args: str, **env_changes):
        env = dict(os.environ)
        env.update({
            "PATH": f"{self.bin}{os.pathsep}{env['PATH']}",
            "HOME": str(self.tmp),
            "RUN_ID": RUN_ID,
            "FAKE_S3": str(self.s3),
            "FAKE_CALLS": str(self.calls),
            "FAKE_MASTER_JSON": IDLE,
            "PYG_SCHEDULE_TODAY": "2026-10-01",
        })
        for key, value in env_changes.items():
            if value is None:
                env.pop(key, None)
            else:
                env[key] = value
        return subprocess.run(["bash", str(DAILY), *args, str(self.sd)],
                              env=env, capture_output=True, text=True, timeout=60)

    def recorded(self, name: str) -> str:
        path = self.calls / f"{name}.txt"
        return path.read_text() if path.exists() else ""

    def sent_to_the_other_node(self) -> list:
        """Each script the other node was sent, one entry per ssh call."""
        return [chunk for chunk in self.recorded("ssh-stdin").split("--- end of input\n")
                if chunk]

    def log(self) -> str:
        path = self.sd / "daily.log"
        return path.read_text() if path.exists() else ""


@pytest.fixture
def schedule(tmp_path):
    def build(**kwargs):
        return Schedule(tmp_path, **kwargs)
    return build


# --------------------------------------------------------------------------- #
# The day
# --------------------------------------------------------------------------- #

@pytest.mark.parametrize("today, lag, day", [
    ("2026-10-01", 1, "2026-09-30"),
    ("2026-03-01", 1, "2026-02-28"),
    ("2027-01-01", 3, "2026-12-29"),
], ids=["a-month", "a-short-month", "a-year"])
def test_the_day_is_today_less_the_lag(schedule, today, lag, day):
    s = schedule(lag=lag)
    s.add_sources(day)

    r = s.run(PYG_SCHEDULE_TODAY=today)
    assert r.returncode == 0, r.stdout + r.stderr
    assert f"--data-date {day} " in s.recorded("launcher")
    y, m, d = day.split("-")
    assert f"s3a://bucket/quotes/year={y}/month={m}/day={d}/" in s.recorded("launcher-sources")


def test_the_flag_names_the_day_instead(schedule):
    s = schedule()
    s.add_sources("2026-09-09")

    r = s.run("--data-date", "2026-09-09")
    assert r.returncode == 0, r.stdout + r.stderr
    assert "--data-date 2026-09-09 " in s.recorded("launcher")


# --------------------------------------------------------------------------- #
# A missing source skips the day
# --------------------------------------------------------------------------- #

def test_a_missing_source_skips_the_day(schedule):
    """Upstream is late, or the market was shut. A failed unit on every holiday would
    leave the failure signal meaning nothing."""
    s = schedule()
    s.put("bucket/raw/source=a/year=2026/month=09/30.snappy.parquet")
    s.put("bucket/raw/source=b/feed=x/2026.snappy.parquet")

    r = s.run()
    assert r.returncode == 3
    assert "SKIPPED" in s.log()
    assert "missing: s3a://bucket/quotes/year=2026/month=09/day=30/" in s.log()
    assert s.recorded("stage") == ""
    assert s.recorded("launcher") == ""
    assert not (s.sd / "runs").exists()


def test_a_key_that_only_starts_with_a_source_file_is_not_that_file(schedule):
    """An upload still in progress, for instance."""
    s = schedule()
    s.add_sources("2026-09-30")
    day_file = s.s3 / "bucket/raw/source=a/year=2026/month=09/30.snappy.parquet"
    day_file.rename(day_file.with_name("30.snappy.parquet.tmp"))

    assert s.run().returncode == 3


def test_a_yearly_prefix_reads_the_newest_year_not_after_the_day(schedule):
    """A feed can stay on last year's file well into the new year, and every feed does
    in January, so the day's own year cannot simply be written into the path."""
    s = schedule()
    s.add_sources("2026-09-30", years=(2024, 2025, 2027))

    r = s.run()
    assert r.returncode == 0, r.stdout + r.stderr
    sources = s.recorded("launcher-sources")
    assert "s3a://bucket/raw/source=b/feed=x/2025.snappy.parquet" in sources
    assert "2027" not in sources
    assert "2025.snappy.parquet" in s.recorded("stage")
    assert "-> 2025.snappy.parquet" in s.log()
    # The run directory's own env.sh names what the run read.
    assert "2025.snappy.parquet" in (s.sd / "runs" / RUN_ID / "env.sh").read_text()


def test_a_yearly_prefix_with_nothing_old_enough_skips_the_day(schedule):
    s = schedule()
    s.add_sources("2026-09-30", years=(2027,))

    assert s.run().returncode == 3
    assert s.recorded("launcher") == ""


# The scheduled run's seven rate feeds, the years each folder holds here, and the year
# a day in 2026 reads. FHFA and NCUA have no 2026 file yet. The prime rate has a 2027
# file, as when an old day is built again in the new year.
RATE_FEEDS = (
    ("bucket/raw/source=fed/feed=prime_rate/", (2024, 2025, 2026, 2027), 2026),
    ("bucket/raw/source=fed/feed=consumer_credit_terms/", (2024, 2025, 2026), 2026),
    ("bucket/raw/source=fdic/feed=national_rates/", (2024, 2025, 2026), 2026),
    ("bucket/raw/source=fhfa/feed=nmdb_rate/", (2024, 2025), 2025),
    ("bucket/raw/source=cfpb/feed=apor_fixed/", (2024, 2025, 2026), 2026),
    ("bucket/raw/source=cfpb/feed=apor_adjustable/", (2024, 2025, 2026), 2026),
    ("bucket/raw/source=ncua/feed=rates/", (2024, 2025), 2025),
)


def test_each_rate_feed_reads_its_newest_year_not_after_the_day(schedule):
    """env.sh adds the seven rate feeds to its yearly prefixes. A feed whose newest file
    is from an earlier year, as NCUA's is, is still there, so the day builds. The
    _last_modified.txt beside FHFA's year files is never read."""
    s = schedule()
    s.add_sources("2026-09-30")
    prefixes = ",".join(f"s3a://{feed}" for feed, _, _ in RATE_FEEDS)
    with (s.sd / "env.sh").open("a") as fh:
        fh.write(f'export PYG_YEARLY_SOURCE_PREFIXES="$PYG_YEARLY_SOURCE_PREFIXES,{prefixes}"\n')
    for feed, years, _ in RATE_FEEDS:
        for year in years:
            s.put(f"{feed}{year}.snappy.parquet")
    s.put("bucket/raw/source=fhfa/feed=nmdb_rate/_last_modified.txt")

    r = s.run()
    assert r.returncode == 0, r.stdout + r.stderr
    assert "missing" not in s.log()
    sources = s.recorded("launcher-sources")
    for feed, _, read in RATE_FEEDS:
        assert f"s3a://{feed}{read}.snappy.parquet" in sources
        assert sources.count(feed) == 1
        assert f"yearly: s3a://{feed} -> {read}.snappy.parquet" in s.log()
    # The yearly feed env.sh named before is still read.
    assert "s3a://bucket/raw/source=b/feed=x/2025.snappy.parquet" in sources
    assert "2027" not in sources
    assert "_last_modified" not in sources + s.recorded("stage")


SNAPSHOT = "bucket/raw/source=c/feed=snap/"


def _reading_the_latest_snapshot(s, *days, lookback=None):
    """env.sh names the snapshot prefix, and the bucket holds these days' files."""
    lines = [f'export PYG_LATEST_SOURCE_PREFIXES="s3a://{SNAPSHOT}"']
    if lookback is not None:
        lines.append(f"export PYG_LATEST_SOURCE_LOOKBACK_DAYS={lookback}")
    with (s.sd / "env.sh").open("a") as fh:
        fh.write("\n".join(lines) + "\n")
    for day in days:
        y, m, d = day.split("-")
        s.put(f"{SNAPSHOT}year={y}/month={m}/{d}.snappy.parquet")


@pytest.mark.parametrize("days, data_day, lookback, read", [
    (("2026-09-27", "2026-09-29", "2026-10-02"), "2026-09-30", None, "year=2026/month=09/29"),
    (("2026-09-29", "2026-09-30"), "2026-09-30", None, "year=2026/month=09/29"),
    (("2026-09-28",), "2026-10-02", None, "year=2026/month=09/28"),
    (("2026-09-29",), "2026-09-30", 1, "year=2026/month=09/29"),
], ids=["the newest before", "not the day's own", "across a month", "a one-day look-back"])
def test_a_latest_prefix_reads_the_newest_day_before_the_data_day(
    schedule, days, data_day, lookback, read,
):
    """The data day's own snapshot is written that evening, after the market
    closed, so it holds numbers filed after the day's last quote. A snapshot
    carries every company's latest numbers forward, so a day whose upstream run
    failed builds from an earlier one rather than skipping.

    The paths name two days, so the run's env.sh names the day for the job.
    The publisher is not given it: the prune asks it about older runs."""
    s = schedule()
    s.add_sources(data_day)
    _reading_the_latest_snapshot(s, *days, lookback=lookback)

    r = s.run("--data-date", data_day)
    assert r.returncode == 0, r.stdout + r.stderr
    sources = s.recorded("launcher-sources")
    assert f"s3a://{SNAPSHOT}{read}.snappy.parquet" in sources
    assert sources.count(SNAPSHOT) == 1
    assert f"-> {read}.snappy.parquet" in s.log()
    assert s.recorded("launcher-day").strip() == data_day
    assert s.recorded("publish-day") == ""


@pytest.mark.parametrize("days, lookback", [
    ((), None),
    (("2026-09-22",), None),
    (("2026-09-28",), 1),
    (("2026-09-30",), None),
], ids=["none", "older than a week", "older than the look-back", "only the day's own"])
def test_a_latest_prefix_with_nothing_in_the_look_back_skips_the_day(
    schedule, days, lookback,
):
    s = schedule()
    s.add_sources("2026-09-30")
    _reading_the_latest_snapshot(s, *days, lookback=lookback)

    assert s.run().returncode == 3
    assert f"missing: s3a://{SNAPSHOT} has no day file" in s.log()
    assert s.recorded("launcher") == ""


@pytest.mark.parametrize("lookback", ["week", "0"])
def test_a_look_back_that_is_not_a_number_of_days_is_refused(schedule, lookback):
    """0 fits no day: the snapshot is read from a day before the data day."""
    s = schedule()
    s.add_sources("2026-09-30")
    _reading_the_latest_snapshot(s, "2026-09-29", lookback=lookback)

    assert s.run().returncode == 2
    assert "PYG_LATEST_SOURCE_LOOKBACK_DAYS" in s.log()


# --------------------------------------------------------------------------- #
# A source published only on federal workdays
# --------------------------------------------------------------------------- #

FILINGS = "bucket/raw/source=d/feed=filings/"
COLUMBUS_DAY = "2026-10-12"     # the market traded, and EDGAR took no filings
THE_DAY_AFTER = "2026-10-13"    # a Tuesday like any other


def _filings_key(day):
    y, m, d = day.split("-")
    return f"{FILINGS}year={y}/month={m}/{d}.snappy.parquet"


def _reading_a_holiday_optional_source(s, *days, extra_closed_days=None):
    """env.sh names a day file published only on federal workdays, as the SEC filings
    file is, and the bucket holds these days' files."""
    month = "year=${PYG_DATA_YEAR:?}/month=${PYG_DATA_MONTH}"
    lines = ["export PYG_HOLIDAY_OPTIONAL_SOURCE_PATHS="
             f'"s3a://{FILINGS}{month}/${{PYG_DATA_DAY}}.snappy.parquet"']
    if extra_closed_days is not None:
        lines.append(f'export PYG_EXTRA_CLOSED_DAYS="{extra_closed_days}"')
    with (s.sd / "env.sh").open("a") as fh:
        fh.write("\n".join(lines) + "\n")
    for day in days:
        s.put(_filings_key(day))


def test_a_holiday_leaves_out_a_missing_holiday_optional_source(schedule):
    """Columbus Day: the market traded, but the filings file never comes, because EDGAR
    took no filings. Skipping would lose a trading day. The run's env.sh names what the
    run read, so not the file left out."""
    s = schedule()
    s.add_sources(COLUMBUS_DAY)
    _reading_a_holiday_optional_source(s)

    r = s.run("--data-date", COLUMBUS_DAY)
    assert r.returncode == 0, r.stdout + r.stderr
    left_out = f"s3a://{_filings_key(COLUMBUS_DAY)}"
    assert f"left out: {left_out}: 2026-10-12 is Columbus Day, a federal holiday" in s.log()
    assert "s3a://bucket/quotes/year=2026/month=10/day=12/" in s.recorded("launcher-sources")
    assert FILINGS not in s.recorded("launcher-sources")
    assert FILINGS not in s.recorded("stage")
    assert left_out not in (s.sd / "runs" / RUN_ID / "env.sh").read_text()


def test_a_missing_holiday_optional_source_skips_a_day_that_is_not_a_holiday(schedule):
    """The day after, a missing filings file means upstream is late."""
    s = schedule()
    s.add_sources(THE_DAY_AFTER)
    _reading_a_holiday_optional_source(s)

    assert s.run("--data-date", THE_DAY_AFTER).returncode == 3
    assert f"missing: s3a://{_filings_key(THE_DAY_AFTER)}" in s.log()
    assert "left out" not in s.log()
    assert s.recorded("launcher") == ""


@pytest.mark.parametrize("day", [COLUMBUS_DAY, THE_DAY_AFTER], ids=["a holiday", "a workday"])
def test_a_holiday_optional_source_that_is_there_is_read(schedule, day):
    s = schedule()
    s.add_sources(day)
    _reading_a_holiday_optional_source(s, day)

    r = s.run("--data-date", day)
    assert r.returncode == 0, r.stdout + r.stderr
    assert f"s3a://{_filings_key(day)}" in s.recorded("launcher-sources")
    assert "left out" not in s.log()


def test_a_day_in_the_extra_closed_days_counts_as_a_holiday(schedule):
    """A one-off closing by executive order, which no rule of the calendar knows."""
    s = schedule()
    s.add_sources(THE_DAY_AFTER)
    _reading_a_holiday_optional_source(s, extra_closed_days=f"2026-12-24, {THE_DAY_AFTER}")

    r = s.run("--data-date", THE_DAY_AFTER)
    assert r.returncode == 0, r.stdout + r.stderr
    assert (f"left out: s3a://{_filings_key(THE_DAY_AFTER)}: 2026-10-13 is a federal "
            "closing named in PYG_EXTRA_CLOSED_DAYS") in s.log()


@pytest.mark.parametrize("days", ["2026-13-01", "Oct 13"])
def test_an_extra_closed_day_that_is_not_a_date_is_refused(schedule, days):
    """A typo would otherwise drop the closing unseen, and the day would skip."""
    s = schedule()
    s.add_sources(THE_DAY_AFTER)
    _reading_a_holiday_optional_source(s, extra_closed_days=days)

    assert s.run("--data-date", THE_DAY_AFTER).returncode == 2
    assert "PYG_EXTRA_CLOSED_DAYS" in s.log()


def test_a_missing_required_source_still_skips_a_holiday(schedule):
    """Only a holiday-optional source may be missing. On Thanksgiving the market is shut
    too, and its missing quotes skip the day as before."""
    s = schedule()
    s.put("bucket/raw/source=a/year=2026/month=11/26.snappy.parquet")
    s.put("bucket/raw/source=b/feed=x/2025.snappy.parquet")
    _reading_a_holiday_optional_source(s)

    assert s.run("--data-date", "2026-11-26").returncode == 3
    assert "missing: s3a://bucket/quotes/year=2026/month=11/day=26/" in s.log()
    assert s.recorded("launcher") == ""


def test_check_says_which_source_a_holiday_leaves_out(schedule):
    s = schedule()
    s.add_sources(COLUMBUS_DAY)
    _reading_a_holiday_optional_source(s)

    r = s.run("--check", "--data-date", COLUMBUS_DAY)
    assert r.returncode == 0, r.stdout + r.stderr
    assert (f"left out: s3a://{_filings_key(COLUMBUS_DAY)}: 2026-10-12 is Columbus Day, "
            "a federal holiday") in s.log()
    assert s.recorded("launcher") == ""


# --------------------------------------------------------------------------- #
# The prune: only what this schedule made
# --------------------------------------------------------------------------- #

def test_the_newest_runs_are_kept_and_only_published_older_ones_removed(schedule):
    s = schedule(retain=2)
    s.add_sources("2026-09-30")
    runs = s.sd / "runs"
    newest_older = s.add_old_run("20260930T043000Z")
    unpublished = s.add_old_run("20260928T043000Z", published=False)
    removed = ("20260929T043000Z", "20260927T043000Z")
    for run_id in removed:
        s.add_old_run(run_id)
    never_started = runs / "20260926T043000Z"
    never_started.mkdir()
    (never_started / "stage.log").write_text("staging failed\n")

    r = s.run()
    assert r.returncode == 0, r.stdout + r.stderr
    assert (s.work_root / RUN_ID).is_dir()
    assert newest_older.is_dir()
    assert (runs / "20260930T043000Z").is_dir()
    # Not listed as published, so kept whole, for inspection.
    assert unpublished.is_dir()
    assert (runs / "20260928T043000Z").is_dir()
    for run_id in removed:
        assert not (s.work_root / run_id).exists()
        assert not (runs / run_id).exists()
    assert not never_started.exists()


def test_the_prune_never_removes_anything_outside_the_work_root(schedule, tmp_path):
    s = schedule(retain=1)
    s.add_sources("2026-09-30")
    elsewhere = s.add_old_run("20260929T043000Z",
                              work_dir=tmp_path / "elsewhere" / "20260929T043000Z")
    misnamed = s.add_old_run("20260928T043000Z", work_dir=s.work_root / "20250101T000000Z")
    precious = tmp_path / "precious"
    precious.mkdir()
    linked = s.work_root / "20260927T043000Z"
    linked.symlink_to(precious)
    s.add_old_run("20260927T043000Z", work_dir=linked)

    r = s.run()
    assert r.returncode == 0, r.stdout + r.stderr
    assert elsewhere.is_dir()
    assert misnamed.is_dir()
    assert linked.is_symlink()
    assert precious.is_dir()
    for run_id in ("20260929T043000Z", "20260928T043000Z", "20260927T043000Z"):
        assert (s.sd / "runs" / run_id).is_dir()


def test_a_failing_publish_blocks_the_prune(schedule):
    """The run that could not be uploaded is the only copy of it, and older runs wait
    for a day whose publish went through."""
    s = schedule(retain=1)
    s.add_sources("2026-09-30")
    older = s.add_old_run("20260929T043000Z")

    r = s.run(FAKE_PUBLISH_RC="1")
    assert r.returncode == 1
    assert "FAILED" in s.log()
    assert (s.work_root / RUN_ID).is_dir()
    assert older.is_dir()
    assert (s.sd / "runs" / "20260929T043000Z").is_dir()
    assert "--published" not in s.recorded("publish")


def test_a_run_that_did_not_finish_is_not_published(schedule):
    s = schedule()
    s.add_sources("2026-09-30")

    assert s.run(FAKE_RUN_RC="1").returncode == 1
    assert s.recorded("publish") == ""


# --------------------------------------------------------------------------- #
# The day's tables go up while the graph is built. #473
# --------------------------------------------------------------------------- #

def test_the_tables_go_up_before_the_build_leg_ends(schedule):
    """The tables leg's manifest says they are written, and the launcher is still
    running the build leg when they are sent."""
    s = schedule()
    s.add_sources("2026-09-30")

    r = s.run(FAKE_TABLES_WRITTEN="1")
    assert r.returncode == 0, r.stdout + r.stderr
    assert s.recorded("tables-tried-during-run") == "yes\n"
    assert s.recorded("publish") == f"{RUN_ID} --upload-tables\n{RUN_ID} --upload\n"
    assert "the day's tables are published\n" in s.log()


def test_a_run_whose_legs_record_no_tables_sends_none_early(schedule):
    s = schedule()
    s.add_sources("2026-09-30")

    assert s.run().returncode == 0
    assert s.recorded("publish") == f"{RUN_ID} --upload\n"


def test_a_build_that_fails_after_the_tables_went_up_leaves_them_published(schedule):
    """The night still fails, and the run stays, as before. The tables stay up."""
    s = schedule()
    s.add_sources("2026-09-30")

    r = s.run(FAKE_TABLES_WRITTEN="1", FAKE_RUN_RC="1")
    assert r.returncode == 1
    assert s.recorded("publish") == f"{RUN_ID} --upload-tables\n"
    assert ("so it is not published. The day's tables are published all the same."
            in s.log())
    assert (s.work_root / RUN_ID).is_dir()


def test_a_failed_tables_publish_is_tried_again_after_the_run(schedule):
    """bin/publish_run.py --upload sends the tables when their day has no marker."""
    s = schedule()
    s.add_sources("2026-09-30")

    r = s.run(FAKE_TABLES_WRITTEN="1", FAKE_TABLES_RC="1")
    assert r.returncode == 0, r.stdout + r.stderr
    assert s.recorded("publish") == f"{RUN_ID} --upload-tables\n{RUN_ID} --upload\n"
    assert "exited 1; the publish after the run tries again" in s.log()


# --------------------------------------------------------------------------- #
# A stall the launcher waited out. #467
# --------------------------------------------------------------------------- #

CAPTURE = "/runs/r/stalls/stall-20261001T060439Z-stage5509"


def test_scheduled_runs_wait_out_a_stall_capture(schedule):
    """A frozen executor that Spark drops lets the job recover, so a capture alone
    must not cost the night."""
    s = schedule()
    s.add_sources("2026-09-30")

    r = s.run()
    assert r.returncode == 0, r.stdout + r.stderr
    assert s.recorded("launcher-keep-waiting") == "true\n"
    assert "stall was captured" not in s.log()


def test_a_run_that_recovered_from_a_stall_is_published_and_the_log_says_so(schedule):
    s = schedule()
    s.add_sources("2026-09-30")

    r = s.run(FAKE_STALLS_CAPTURED=f"2026-10-01T06:04:41Z {CAPTURE}", TZ="UTC")
    assert r.returncode == 0, r.stdout + r.stderr
    assert (f"a stall was captured at 06:04:41 and the launcher waited for the job; "
            f"see {CAPTURE}\n") in s.log()
    assert f"{RUN_ID} --upload" in s.recorded("publish")
    assert "is published" in s.log()


def test_a_run_that_failed_after_a_stall_still_says_so(schedule):
    s = schedule()
    s.add_sources("2026-09-30")

    r = s.run(FAKE_STALLS_CAPTURED=f"2026-10-01T06:04:41Z {CAPTURE}", FAKE_RUN_RC="1",
              TZ="UTC")
    assert r.returncode == 1
    assert "a stall was captured at 06:04:41" in s.log()
    assert s.recorded("publish") == ""


def test_the_log_says_how_complete_the_market_day_was(schedule):
    """A partial day publishes like any other, so the night's log says so, from
    the coverage the job recorded in its dataset.json. #452"""
    s = schedule()
    s.add_sources("2026-09-30")
    coverage = {"constituents": 503, "snapshots": 20, "stocks": 503,
                "stocks_with_options": 138, "option_rows": 161232, "by_snapshot": []}

    r = s.run(FAKE_DATASET_JSON=json.dumps({"day": "2026-09-30",
                                            "market_coverage": coverage}))
    assert r.returncode == 0, r.stdout + r.stderr
    assert ("market 2026-09-30: 20 snapshots; the thinnest has 503 stocks, "
            "138 with options; 503 constituents") in s.log()
    assert "is published" in s.log()


def test_the_market_line_leaves_out_a_constituents_count_it_lacks(schedule):
    s = schedule()
    s.add_sources("2026-09-30")
    coverage = {"constituents": None, "snapshots": 1, "stocks": 3,
                "stocks_with_options": 0, "option_rows": 6, "by_snapshot": []}

    assert s.run(FAKE_DATASET_JSON=json.dumps({"market_coverage": coverage})).returncode == 0
    assert ("market 2026-09-30: 1 snapshots; the thinnest has 3 stocks, "
            "0 with options\n") in s.log()


@pytest.mark.parametrize("without, said", [
    ([], "; 503 constituents\n"),
    (["BF/B", "BRK/B"], "; 503 constituents; 2 without a company: BF/B, BRK/B\n"),
    ([f"T{i:02d}" for i in range(12)],
     "; 12 without a company: T00, T01, T02, T03, T04, T05, T06, T07, T08, T09 and 2 more\n"),
], ids=["none", "two", "past-ten"])
def test_the_market_line_names_the_stocks_that_reached_no_company(schedule, without, said):
    """A ticker the company map could not resolve shows nowhere else, so the
    night's log names the stocks; past ten, it says how many more. #461"""
    s = schedule()
    s.add_sources("2026-09-30")
    coverage = {"constituents": 503, "snapshots": 20, "stocks": 503,
                "stocks_with_options": 502, "option_rows": 550054,
                "stocks_without_company": without, "by_snapshot": []}

    r = s.run(FAKE_DATASET_JSON=json.dumps({"market_coverage": coverage}))
    assert r.returncode == 0, r.stdout + r.stderr
    assert said in s.log()


@pytest.mark.parametrize("dataset_json", [
    None,
    json.dumps({"market_coverage": None}),
    "{not json",
], ids=["no-dataset-json", "no-market-read", "unreadable"])
def test_no_market_coverage_means_no_market_line_and_the_night_goes_on(
        schedule, dataset_json):
    """The line reports; it never fails a night whose run already finished."""
    s = schedule()
    s.add_sources("2026-09-30")

    r = s.run(FAKE_DATASET_JSON=dataset_json)
    assert r.returncode == 0, r.stdout + r.stderr
    assert "market 2026-09-30" not in s.log()
    assert "is published" in s.log()


def test_only_the_local_copies_this_schedule_downloaded_are_removed(schedule):
    """The mirror is shared with runs started by hand. A copy a node already held when
    the schedule staged is not the schedule's to remove, even once no day reads it."""
    s = schedule()
    s.add_sources("2026-09-30")
    s.add_sources("2026-10-01")
    by_hand = s.mirror / "bucket/raw/source=a/year=2026/month=09/30.snappy.parquet"
    by_hand.parent.mkdir(parents=True)
    by_hand.write_bytes(b"staged by a run started by hand")

    first = s.run(PYG_SCHEDULE_TODAY="2026-10-01", RUN_ID="20261001T043000Z")
    assert first.returncode == 0, first.stdout + first.stderr
    downloaded = s.mirror / "bucket/quotes/year=2026/month=09/day=30"
    assert downloaded.is_dir()
    assert f"{LOCAL}\t{downloaded}" in (s.sd / "mirror-downloads.tsv").read_text()

    second = s.run(PYG_SCHEDULE_TODAY="2026-10-02", RUN_ID="20261002T043000Z")
    assert second.returncode == 0, second.stdout + second.stderr
    assert not downloaded.exists()
    assert not downloaded.parent.exists()          # left empty, so removed too
    assert by_hand.read_bytes() == b"staged by a run started by hand"
    # Read by both days, so kept.
    assert (s.mirror / "bucket/raw/source=b/feed=x/2025.snappy.parquet").exists()
    # The other node is sent the same removal.
    removals = [chunk for chunk in s.sent_to_the_other_node() if "rm -rf" in chunk]
    assert len(removals) == 1
    assert "day=30" in removals[0]


# --------------------------------------------------------------------------- #
# Refused before the run starts
# --------------------------------------------------------------------------- #

def test_a_checkout_with_uncommitted_changes_is_refused(schedule):
    """The assembly leg packages the checkout over an hour into the run, so an edit
    in it would publish a graph that no commit reproduces."""
    s = schedule()
    s.add_sources("2026-09-30")

    r = s.run(FAKE_GIT_STATUS=" M spark_jobs/build_graph.py\n")
    assert r.returncode == 2
    assert "uncommitted" in s.log()
    assert s.recorded("aws") == ""
    assert s.recorded("launcher") == ""


def test_a_notebook_kernel_that_is_gone_is_refused(schedule):
    s = schedule()
    s.add_sources("2026-09-30")
    _stub(s.repo / "runner",
          'echo "the notebook kernel pyg-notebook-runner runs /gone/python, '
          'which is not there" >&2\nexit 1\n')

    r = s.run()
    assert r.returncode == 2
    assert "/gone/python" in s.log()


def test_a_busy_cluster_is_refused(schedule):
    s = schedule()
    s.add_sources("2026-09-30")
    busy = json.dumps({"workers": [{"state": "ALIVE"}, {"state": "ALIVE"}],
                       "activeapps": [{"id": "app-1"}]})

    r = s.run(FAKE_MASTER_JSON=busy)
    assert r.returncode == 2
    assert "not idle" in s.log()
    assert s.recorded("stage") == ""
    assert s.recorded("launcher") == ""


def test_the_memory_gate_runs_on_every_node(schedule):
    s = schedule()
    s.add_sources("2026-09-30")

    assert s.run().returncode == 0
    assert s.recorded("mem").splitlines() == ["90"]
    assert f"{REMOTE} python3" in s.recorded("ssh")


def test_memory_that_will_not_come_free_is_refused_after_three_tries(schedule):
    s = schedule()
    s.add_sources("2026-09-30")

    assert s.run(FAKE_MEM_RC="1").returncode == 2
    assert len(s.recorded("mem").splitlines()) == 3
    assert s.recorded("launcher") == ""


def test_a_second_copy_refuses_to_share_the_schedule(schedule):
    s = schedule()
    lock = open(s.sd / ".daily.lock", "w")
    fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    try:
        r = s.run()
    finally:
        lock.close()
    assert r.returncode == 2
    assert "not starting a second" in r.stderr


# --------------------------------------------------------------------------- #
# --check: how a new schedule directory is tried before a timer runs it
# --------------------------------------------------------------------------- #

def test_check_names_what_the_day_reads_and_does_nothing_else(schedule):
    s = schedule(retain=1)
    s.add_sources("2026-09-30")
    older = s.add_old_run("20260101T043000Z")

    r = s.run("--check")
    assert r.returncode == 0, r.stdout + r.stderr
    assert "reads s3a://bucket/quotes/year=2026/month=09/day=30/" in s.log()
    assert "reads s3a://bucket/raw/source=b/feed=x/2025.snappy.parquet" in s.log()
    for name in ("stage", "launcher", "publish", "mem", "ssh"):
        assert s.recorded(name) == "", name
    assert not (s.sd / "runs" / RUN_ID).exists()
    assert not (s.sd / "mirror-downloads.tsv").exists()
    assert older.is_dir()


def test_check_says_when_a_source_is_not_there(schedule):
    s = schedule()
    s.put("bucket/raw/source=a/year=2026/month=09/30.snappy.parquet")
    s.put("bucket/raw/source=b/feed=x/2025.snappy.parquet")

    assert s.run("--check").returncode == 3
    assert "missing: s3a://bucket/quotes/year=2026/month=09/day=30/" in s.log()


# --------------------------------------------------------------------------- #
# The archive: a local drive keeping more days than the work disk
# --------------------------------------------------------------------------- #

def test_with_an_archive_set_the_day_is_archived_after_its_upload(schedule):
    s = schedule(retain=2)
    s.add_sources("2026-09-30")
    root = s.set_archive(days=5)

    r = s.run()
    assert r.returncode == 0, r.stdout + r.stderr
    assert s.recorded("publish").splitlines() == [f"{RUN_ID} --upload", f"{RUN_ID} --archive"]
    assert s.recorded("archive") == f"--archive {root} --keep-days 5\n"
    assert "2026-09-30 is published and archived" in s.log()


def test_the_archive_keeps_100_days_unless_told_otherwise(schedule):
    s = schedule()
    s.add_sources("2026-09-30")
    s.set_archive()

    assert s.run().returncode == 0
    assert s.recorded("archive").split()[-2:] == ["--keep-days", "100"]


def test_a_failed_archive_fails_the_night_and_blocks_the_prune(schedule):
    """A missing or unmounted drive: the day stays published and on disk, and no older
    run goes that night."""
    s = schedule(retain=1)
    s.add_sources("2026-09-30")
    s.set_archive()
    older = s.add_old_run("20260929T043000Z", archived=True)

    r = s.run(FAKE_ARCHIVE_RC="1")
    assert r.returncode == 1
    assert "FAILED: the archive step" in s.log()
    assert (s.work_root / RUN_ID).is_dir()
    assert older.is_dir()
    assert "--published" not in s.recorded("publish")


def test_with_an_archive_set_the_prune_keeps_a_run_whose_day_is_not_archived(schedule):
    s = schedule(retain=1)
    s.add_sources("2026-09-30")
    s.set_archive()
    archived = s.add_old_run("20260929T043000Z", archived=True)
    not_archived = s.add_old_run("20260928T043000Z")

    r = s.run()
    assert r.returncode == 0, r.stdout + r.stderr
    assert not archived.exists()
    assert not_archived.is_dir()
    assert (s.sd / "runs" / "20260928T043000Z").is_dir()
    assert "kept 20260928T043000Z: its day is not in the archive" in s.log()


def test_with_no_archive_set_the_night_is_what_it_was(schedule):
    s = schedule(retain=1)
    s.add_sources("2026-09-30")
    older = s.add_old_run("20260929T043000Z")

    r = s.run()
    assert r.returncode == 0, r.stdout + r.stderr
    assert not older.exists()
    assert "--archive" not in s.recorded("publish")
    assert s.recorded("archive") == ""
    assert "archiving" not in s.log()
    assert "published as run" in s.log()


@pytest.mark.parametrize("days", ["2", "0", "many"])
def test_an_archive_keeping_no_more_days_than_the_runs_kept_is_refused(schedule, days):
    """A run past the newest kept is pruned only once its day is archived; an archive
    keeping no more days would already have dropped the day, and the run would stay."""
    s = schedule(retain=2)
    s.add_sources("2026-09-30")
    s.set_archive(days=days)

    assert s.run().returncode == 2
    assert "PYG_SCHEDULE_ARCHIVE_DAYS must be more than PYG_SCHEDULE_RETAIN_RUNS" in s.log()
    assert s.recorded("launcher") == ""


def test_an_archive_root_that_is_not_an_absolute_path_is_refused(schedule):
    s = schedule()
    s.add_sources("2026-09-30")
    with open(s.sd / "env.sh", "a") as fh:
        fh.write("export PYG_SCHEDULE_ARCHIVE_ROOT=drive/archive\n")

    assert s.run().returncode == 2
    assert "PYG_SCHEDULE_ARCHIVE_ROOT must be an absolute path" in s.log()


def test_check_names_the_archive_and_says_when_it_is_not_there(schedule):
    s = schedule()
    s.add_sources("2026-09-30")
    root = s.set_archive(days=7)

    assert s.run("--check").returncode == 0
    assert f"archives into {root}, keeping the newest 7 days" in s.log()
    root.rmdir()
    assert s.run("--check").returncode == 0
    assert f"the archive root {root} is not there" in s.log()


# --------------------------------------------------------------------------- #
# The store: each day's source files on a local drive, read before S3. #464
# --------------------------------------------------------------------------- #

def _with_a_store(s, make=True, **settings) -> Path:
    """A store folder on a drive, named in env.sh with these settings."""
    root = s.tmp / "drive" / "sources"
    if make:
        root.mkdir(parents=True, exist_ok=True)
    lines = [f'export PYG_SOURCE_STORE_ROOT="{root}"']
    lines += [f"export {name}={value}" for name, value in settings.items()]
    with open(s.sd / "env.sh", "a") as fh:
        fh.write("\n".join(lines) + "\n")
    return root


def _stored_day(root: Path, day: str, files: dict) -> Path:
    """A day the store holds: one-file sources, each named in the day's list with its
    count and size."""
    folder = root / f"day={day}"
    for key, data in files.items():
        path = folder / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
    sources = {f"s3a://{key}": {"files": 1, "bytes": len(data)} for key, data in files.items()}
    (folder / "_sources.json").write_text(json.dumps({"day": day, "sources": sources}))
    return folder


@pytest.mark.parametrize("settings, flags", [
    ({}, []),
    ({"PYG_SOURCE_STORE_SAVE": "true"}, ["--save"]),
    ({"PYG_SOURCE_STORE_SAVE": "false"}, []),
    ({"PYG_SOURCE_STORE_SKIP": "true"}, ["--no-store"]),
], ids=["read", "save", "save-off", "skip"])
def test_with_a_store_set_staging_is_given_the_store_and_the_day(schedule, settings, flags):
    s = schedule()
    s.add_sources("2026-09-30")
    root = _with_a_store(s, **settings)

    r = s.run()
    assert r.returncode == 0, r.stdout + r.stderr
    assert s.recorded("stage").split()[2:] == ["--store", str(root), "--day", "2026-09-30", *flags]


def test_with_a_store_set_the_job_does_not_stage_again(schedule):
    """The job's own staging checks the copies against S3, not the store, so it would
    download over a saved yearly file that S3 has overwritten since."""
    s = schedule()
    s.add_sources("2026-09-30")
    _with_a_store(s, PYG_SOURCE_STORE_SAVE="true")

    r = s.run()
    assert r.returncode == 0, r.stdout + r.stderr
    assert s.recorded("launcher-stage-enabled") == "false\n"


def test_the_night_logs_what_staging_read_from_the_store(schedule):
    s = schedule()
    s.add_sources("2026-09-30")
    _with_a_store(s)
    said = "store: /drive/sources/day=2026-09-30 held 2 of the 3 sources; saved 1"

    r = s.run(FAKE_STAGE_SAYS=said)
    assert r.returncode == 0, r.stdout + r.stderr
    assert f"  {said}\n" in s.log()


def test_with_no_store_set_the_nightly_runs_as_before(schedule):
    s = schedule()
    s.add_sources("2026-09-30")

    r = s.run(FAKE_STAGE_SAYS="store: not used, no --day given")
    assert r.returncode == 0, r.stdout + r.stderr
    assert s.recorded("stage").split() == [
        "--sources", s.recorded("launcher-sources").strip()]
    assert s.recorded("launcher-stage-enabled") == "\n"
    assert "PYG_STAGE_ENABLED" not in (s.sd / "runs" / RUN_ID / "env.sh").read_text()
    assert "store: " not in s.log()
    assert "stored day" not in s.log()


@pytest.mark.parametrize("days, kept", [(None, 250), ("3", 3)], ids=["default", "three"])
def test_the_store_keeps_the_newest_days(schedule, days, kept):
    s = schedule()
    s.add_sources("2026-09-30")
    root = _with_a_store(s, **({} if days is None else {"PYG_SCHEDULE_SOURCE_STORE_DAYS": days}))
    first = datetime.date(2025, 6, 1)
    stored = [(first + datetime.timedelta(days=n)).isoformat() for n in range(kept + 2)]
    for day in stored:
        _stored_day(root, day, {"bucket/raw/x.snappy.parquet": b"x"})
    (root / "notes.txt").write_text("not a day, so left alone")

    r = s.run()
    assert r.returncode == 0, r.stdout + r.stderr
    assert sorted(p.name for p in root.iterdir()) == sorted(
        [f"day={day}" for day in stored[-kept:]] + ["notes.txt"])
    assert f"removed the stored day {stored[0]}" in s.log()
    assert f"removed the stored day {stored[1]}" in s.log()


def test_a_stored_day_loses_its_list_before_its_folder(schedule):
    """So a day removed only in part reads as incomplete."""
    s = schedule()
    s.add_sources("2026-09-30")
    root = _with_a_store(s, PYG_SCHEDULE_SOURCE_STORE_DAYS="1")
    old = _stored_day(root, "2026-09-01", {"bucket/raw/x.snappy.parquet": b"x"})
    _stored_day(root, "2026-09-02", {"bucket/raw/x.snappy.parquet": b"x"})
    _stub(s.bin / "rm", f'printf "%s\\n" "$*" >> "$FAKE_CALLS/rm.txt"\nexec {shutil.which("rm")} "$@"\n')

    r = s.run()
    assert r.returncode == 0, r.stdout + r.stderr
    assert [line for line in s.recorded("rm").splitlines() if "day=2026-09-01" in line] == [
        f"-f -- {old}/_sources.json", f"-rf -- {old}"]
    assert not old.exists()


@pytest.mark.skipif(os.geteuid() == 0, reason="root removes a file in a read-only folder")
def test_a_stored_day_that_cannot_be_removed_is_logged_and_the_night_goes_on(schedule):
    s = schedule()
    s.add_sources("2026-09-30")
    root = _with_a_store(s, PYG_SCHEDULE_SOURCE_STORE_DAYS="1")
    old = _stored_day(root, "2026-09-01", {"bucket/raw/x.snappy.parquet": b"x"})
    _stored_day(root, "2026-09-02", {"bucket/raw/x.snappy.parquet": b"x"})
    locked = old / "bucket" / "raw"
    locked.chmod(0o555)
    try:
        r = s.run()
    finally:
        locked.chmod(0o755)
    assert r.returncode == 0, r.stdout + r.stderr
    assert not (old / "_sources.json").exists()
    assert "could not remove the stored day 2026-09-01" in s.log()
    assert "is published" in s.log()


def test_a_store_that_is_not_there_removes_nothing_and_the_night_goes_on(schedule):
    s = schedule()
    s.add_sources("2026-09-30")
    root = _with_a_store(s, make=False)

    r = s.run()
    assert r.returncode == 0, r.stdout + r.stderr
    assert f"the store {root} is not there, so no stored day was removed" in s.log()


@pytest.mark.parametrize("days", ["many", "0", "2.5"])
def test_a_store_day_count_that_is_not_a_whole_number_is_refused(schedule, days):
    s = schedule()
    s.add_sources("2026-09-30")
    _with_a_store(s, PYG_SCHEDULE_SOURCE_STORE_DAYS=days)

    assert s.run().returncode == 2
    assert "PYG_SCHEDULE_SOURCE_STORE_DAYS must be a whole number of days" in s.log()
    assert s.recorded("launcher") == ""


@pytest.mark.parametrize("line, said", [
    ("export PYG_SOURCE_STORE_ROOT=drive/sources",
     "PYG_SOURCE_STORE_ROOT must be an absolute path"),
    ("export PYG_SOURCE_STORE_ROOT=/drive/sources PYG_SOURCE_STORE_SAVE=yes",
     "PYG_SOURCE_STORE_SAVE must be true or false"),
], ids=["relative-root", "save-yes"])
def test_a_store_setting_that_cannot_work_is_refused(schedule, line, said):
    s = schedule()
    s.add_sources("2026-09-30")
    with open(s.sd / "env.sh", "a") as fh:
        fh.write(line + "\n")

    assert s.run().returncode == 2
    assert said in s.log()
    assert s.recorded("stage") == ""


@pytest.mark.parametrize("cut_short, held", [(False, 2), (True, 1)], ids=["whole", "one-cut-short"])
def test_check_says_how_much_of_the_day_the_store_holds(schedule, cut_short, held):
    """Counted as staging reads the store: named in the day's list, with the files
    still at the listed count and size."""
    s = schedule()
    s.add_sources("2026-09-30")
    root = _with_a_store(s)
    yearly = "bucket/raw/source=b/feed=x/2025.snappy.parquet"
    folder = _stored_day(root, "2026-09-30", {
        "bucket/raw/source=a/year=2026/month=09/30.snappy.parquet": b"the day file",
        yearly: b"the yearly file",
    })
    if cut_short:
        (folder / yearly).write_bytes(b"the yearly")

    r = s.run("--check")
    assert r.returncode == 0, r.stdout + r.stderr
    assert f"the store {root} holds {held} of the day's 3 sources\n" in s.log()
    assert s.recorded("stage") == ""


def test_check_says_when_the_store_is_not_there(schedule):
    s = schedule()
    s.add_sources("2026-09-30")
    root = _with_a_store(s, make=False)

    assert s.run("--check").returncode == 0
    assert f"the store {root} is not there, so staging would download every source" in s.log()
