#!/usr/bin/env bash
#
# Run the test suites LOCALLY and (over)write reports/report.{html,json}.
#
# This is a local-only convenience: the end-to-end smoke suite is too heavy for
# the GitHub Actions runners (see documentation/operations/testing.md), so its
# results — and the combined report — are produced on a developer machine, never
# in CI. The fast unit suite IS covered by CI (the tests badge); it is included
# here only so the report is a complete local picture.
#
# The report always overwrites the previous pair at a fixed path, so `reports/`
# holds exactly one HTML + one JSON. JUnit XML is written to a temp dir and
# discarded.
#
# Suites included:
#   1. Fast unit suite      (marker: not e2e)          — CPU, PYTEST_WORKERS xdist
#                                                         workers
#   2. E2E pipeline smoke    (marker: e2e)              — CPU, E2E_WORKERS xdist
#                                                         workers
#   3. E2E pipeline smoke    (marker: e2e, RAPIDS)      — GPU, one test at a time;
#                                                         only if a GPU and RAPIDS
#                                                         jar are present
#   4. Cluster submit        (marker: cluster)          — submits the REAL job to a
#                                                         standalone cluster; only if
#                                                         SPARK_MASTER_URL et al. are set
#
# Suites 1 and 2 run side by side (OVERLAP_LEGS=1, the default). They share
# nothing but pytest's cache, which suite 2 then does not use (see suite 2
# below), so neither has to wait for the other. While both run, every line they
# print is prefixed with [fast] or [e2e-cpu].
#
# Measured for #487 on a 20-core machine, all on one commit. The time is from
# suite 1's start to the later suite's end; the memory is the most in use above
# what the idle machine used.
#
#   suite 1                suite 2               how           time    memory
#   8 workers, load        one process           in turn       1356 s  47 GiB
#   8 workers, worksteal   7 workers, loadgroup  in turn        603 s  45 GiB
#   12 workers, worksteal  7 workers, loadgroup  in turn        560 s  63 GiB
#   8 workers, worksteal   7 workers, loadgroup  side by side   471 s  80 GiB
#
# The first row is the report before #487; the last is today's defaults. Suite 1
# at 12 workers was not run beside suite 2: alone it used 63 GiB, and suite 2
# 44 GiB. Where memory is short, OVERLAP_LEGS=0 PYTEST_WORKERS=12 was the fastest
# way to run them in turn.
#
# After those runs, the e2e reproducibility twins' output moved from pipes to
# files (tests/e2e/test_pipeline_smoke.py). Before, the second twin stopped on
# its full pipe until the first had ended. In the report itself, suites 1 and 2
# then took 466 s side by side, against 473 s before, and suite 1 now ends last.
# Suite 3 runs in one process, so its twins now run beside the module's other
# tests: it took 724 s, against 906 s.
#
# Suite 3 starts only once suites 1 and 2 have both finished, and suite 4 starts
# after suite 3. Suite 3 waits because its RAPIDS pool is sized from the memory
# that is free when it starts: where the GPU shares system memory, suites 1 and 2
# still running would leave it a smaller pool (tests/e2e/conftest.py).
#
# Suites 1-3 all run in local[*], so none of them can see the cluster: not GPU
# resource scheduling, not the packaged venv the executors need, not object storage.
# Suite 4 is the only one that exercises the job the way production runs it.
#
# Usage:
#   bin/generate_report.sh              # fast + e2e(CPU) [+ e2e(GPU), + cluster if configured]
#   bin/generate_report.sh --no-gpu     # never attempt the GPU run
#
# Environment variables:
#   VENV_PYTHON    python to use; default .venv/bin/python
#   DRIVER_MEMORY  driver heap for the e2e runs; default 4g
#   REPORT_DIR     where report.{html,json} and the e2e run's artifacts go;
#                  default reports/tests in this checkout. A relative path is
#                  taken from the repo root.
#   PYTEST_WORKERS xdist workers for suite 1; default 8; 0 runs it in one
#                  process. Each worker is its own process with its own local[2]
#                  SparkSession and driver JVM (tests/conftest.py), so every
#                  worker adds a JVM's memory. Alone, with worksteal, suite 1 took
#                  299 s at 8 workers, 257 s at 12 and 279 s at 16, and used 45,
#                  63 and 84 GiB (#487). 8 is what fits beside suite 2.
#   PYTEST_DIST    xdist's --dist mode for suite 1: each, load, loadscope,
#                  loadfile, loadgroup, worksteal or no; default worksteal. Used
#                  only when PYTEST_WORKERS is above 0. With worksteal a worker
#                  that runs out of tests takes some from one that still has a
#                  queue. With load, xdist's own default, the tests are handed out
#                  in blocks at the start: one worker got a block of 71 slow
#                  tests from one file and ran on alone for the last four
#                  minutes, 556 s in all against 299 s with worksteal (#487).
#   E2E_WORKERS    xdist workers for suite 2; default 7; 0 runs it in one
#                  process, one test at a time. Above 0, suite 2 runs with --dist
#                  loadgroup (see suite 2 below). Each worker is a local[8] driver
#                  JVM with DRIVER_MEMORY of heap (tests/e2e/conftest.py), and the
#                  worker that runs the reproducibility twins starts two more
#                  JVMs, with 2g each. Alone, suite 2 took 800 s in one process,
#                  515 s at 2 workers with --dist loadfile, and with loadgroup
#                  365 s at 3, 386 s at 4 and 304 s at 7, using 12, 19, 20, 29
#                  and 44 GiB (#487). At 7, the twins' worker set the time while
#                  their output went to pipes. With it in files, 7 workers took
#                  276 s, and the slowest worker is the one that runs the
#                  node-filter test, which builds two runs.
#   OVERLAP_LEGS   1 (default) runs suites 1 and 2 side by side; 0 runs suite 1 to
#                  its end before suite 2 starts. On a host short of memory, also
#                  lower PYTEST_WORKERS and E2E_WORKERS. PYTEST_WORKERS=8
#                  PYTEST_DIST=load E2E_WORKERS=0 OVERLAP_LEGS=0 is the report's
#                  arrangement before #487.
#   TWIN_RUNS_SEQUENTIAL=1
#                  Run the e2e reproducibility twin pipelines one-at-a-time
#                  instead of overlapped. Halves their peak memory (one 2g driver
#                  JVM instead of two) at roughly double their wall-clock; for
#                  memory-constrained hosts.
#   RAPIDS_JAR     explicit RAPIDS jar (else newest under RAPIDS_JAR_DIR)
#   RAPIDS_JAR_DIR dir to search for the jar; default /opt/spark/jars
#
#   SPARK_MASTER_URL           standalone master, e.g. spark://<host>:7077
#   CLUSTER_SMOKE_SOURCE_PATH  source data readable by EVERY node (executors are
#                              spread across machines, so a driver-local path fails)
#   CLUSTER_SMOKE_OUTPUT_PATH  shared output base, e.g. s3a://<bucket>/<prefix>
#                              (the run is written to a date-partitioned subpath)
#
# Exit status is non-zero if any suite failed (the report is still written).
set -uo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

VENV_PYTHON="${VENV_PYTHON:-.venv/bin/python}"
DRIVER_MEMORY="${DRIVER_MEMORY:-4g}"
REPORT_DIR="${REPORT_DIR:-$REPO_ROOT/reports/tests}"
# Measured for #487: see the table at the top and the variables' notes.
PYTEST_WORKERS="${PYTEST_WORKERS:-8}"
PYTEST_DIST="${PYTEST_DIST:-worksteal}"
E2E_WORKERS="${E2E_WORKERS:-7}"
OVERLAP_LEGS="${OVERLAP_LEGS:-1}"
WANT_GPU=1
[[ "${1:-}" == "--no-gpu" ]] && WANT_GPU=0

# A typo in a worker count would otherwise read as 0 in the arithmetic below and
# quietly run that suite in one process.
for knob in PYTEST_WORKERS E2E_WORKERS; do
  if [[ ! "${!knob}" =~ ^(0|[1-9][0-9]*)$ ]]; then
    echo "error: $knob must be a whole number of workers (0 for none), not '${!knob}'" >&2
    exit 2
  fi
done
# A --dist mode xdist does not know makes suite 1 exit at once without its JUnit
# file, and rendering the report then fails after the other suites have run.
case "$PYTEST_DIST" in
  each|load|loadscope|loadfile|loadgroup|worksteal|no) ;;
  *)
    echo "error: PYTEST_DIST must be one of each, load, loadscope, loadfile," \
         "loadgroup, worksteal or no, not '$PYTEST_DIST'" >&2
    exit 2
    ;;
esac
if [[ "$OVERLAP_LEGS" != "0" && "$OVERLAP_LEGS" != "1" ]]; then
  echo "error: OVERLAP_LEGS must be 0 or 1, not '$OVERLAP_LEGS'" >&2
  exit 2
fi

JUNIT_DIR="$(mktemp -d)"
trap 'rm -rf "$JUNIT_DIR"' EXIT

export SPARK_LOCAL_IP="${SPARK_LOCAL_IP:-127.0.0.1}"
export PYSPARK_SUBMIT_ARGS="--driver-memory ${DRIVER_MEMORY} pyspark-shell"

# Isolate the local[*] suites from any cluster configuration.
#
# If SPARK_HOME points at a cluster's Spark install, the local suites read its
# spark-defaults.conf and inherit spark.master (pointing at the cluster) AND its GPU
# task requirement. Local mode has no worker to advertise a GPU, so the request can
# never be satisfied and the suite HANGS FOREVER with no error -- it does not fail,
# it just sits there. The cluster suite re-supplies SPARK_HOME for itself below,
# since spark-submit genuinely needs it.
CLUSTER_SPARK_HOME="${SPARK_HOME:-/opt/spark}"
unset SPARK_HOME

status=0
declare -a SPECS

# Suites 1 and 2 run as background jobs, so that both can run at once.

# Prefix each line a suite prints with its name, so two suites writing into one
# log can be told apart.
prefix_lines() {
  local line
  while IFS= read -r line || [[ -n "$line" ]]; do
    printf '[%s] %s\n' "$1" "$line"
  done
}

# start_leg <name> <command...>: run one suite in the background, its output
# prefixed. With pipefail the job's exit status is the command's, not the prefix
# loop's. The caller takes the job's pid from $!.
start_leg() {
  local name="$1"
  shift
  ( "$@" 2>&1 | prefix_lines "$name" ) &
}

# Every process below pid $1: for a suite, its pytest, the xdist workers, their
# Spark JVMs and the e2e suite's pipeline subprocesses.
descendants() {
  local child
  for child in $(pgrep -P "$1"); do
    echo "$child"
    descendants "$child"
  done
}

# Stop the suites still running in the background, and everything they started.
# Ctrl-C does not reach them by itself: bash starts a background job with SIGINT
# ignored, and Python keeps it ignored. Killing a job's subshell alone would
# leave its pytest and JVMs running. The whole tree is listed before any of it
# is signalled, because a process whose parent has gone is re-parented and is no
# longer found below the job.
stop_legs() {
  local job tree all=()
  for job in $(jobs -pr); do
    mapfile -t tree < <(descendants "$job")
    all+=("$job" "${tree[@]}")
  done
  if (( ${#all[@]} > 0 )); then
    kill -TERM "${all[@]}" 2>/dev/null
  fi
  return 0
}

# How a suite runs, for its banner: how <workers> <dist mode>.
how() {
  if (( $1 > 0 )); then
    echo "$1 workers, --dist $2"
  else
    echo "one process"
  fi
}

# Suite 1, the fast unit suite.
#
# Each xdist worker is its own process and therefore builds its OWN SparkSession
# (tests/conftest.py's `spark` fixture is session-scoped), so N workers means N
# local-mode JVMs. That trades memory for wall-clock. CI does not run this
# script: .github/workflows/tests.yml calls pytest itself with `-n 2`, which is
# as many as its 16 GB, four-vCPU runner holds (see the note there).
# Deliberately NOT `-n auto`: that keys off core count, so the same command
# would behave completely differently across machines. The worker count and
# --dist mode are measured ones: see PYTEST_WORKERS and PYTEST_DIST at the top.
FAST_ARGS=(tests/ -m "not e2e")
if (( PYTEST_WORKERS > 0 )); then
  FAST_ARGS+=(-n "$PYTEST_WORKERS" --dist "$PYTEST_DIST")
fi
FAST_ARGS+=(--junitxml="$JUNIT_DIR/fast.xml" -q)

# Suite 2, the end-to-end pipeline smoke on CPU.
#
# "not cluster": the cluster suite is also marked e2e, but it submits to a real
# cluster and must not run inside the local[*] suites.
#
# One pipeline run does not get faster with more cores: it is bound by its
# driver (tests/e2e/conftest.py). The runs are independent of each other,
# though, so xdist puts them on separate workers, where they run at once.
# --dist loadgroup keeps together the tests that read one shared run -- the
# reproducibility twins, and the query-tables module's default run. Each of
# those tests carries an xdist_group, which tests/e2e/conftest.py adds from the
# fixture the test reads, and loadgroup sends each group to a single worker.
# Without that, every worker that ran one of those tests would build the run
# again. The worker count is a measured one: see E2E_WORKERS at the top.
#
# --basetemp pins the run's artifacts so the report can read the metadata the
# pipeline actually wrote (encoding capacity, below). Pytest's default basetemp
# is rotated and would be gone or ambiguous by rendering time. Under xdist each
# worker writes into its own subfolder of it (popen-gwN); the renderer leaves
# that folder out of the build names.
E2E_ARTIFACTS="$REPORT_DIR/e2e-artifacts"
E2E_ARGS=(tests/ -m "e2e and not cluster")
if (( E2E_WORKERS > 0 )); then
  E2E_ARGS+=(-n "$E2E_WORKERS" --dist loadgroup)
fi
E2E_ARGS+=(--basetemp="$E2E_ARTIFACTS" --junitxml="$JUNIT_DIR/e2e_cpu.xml" -q)
# While the two suites run at once, suite 2 runs without pytest's cache. Each
# would read .pytest_cache's list of failed tests when it starts and write it back
# when it ends, so the one that ended last would undo what the other wrote.
# Suite 1 keeps the cache: the fast suite is the one people rerun with --lf.
if [[ "$OVERLAP_LEGS" == "1" ]]; then
  E2E_ARGS+=(-p no:cacheprovider)
fi
rm -rf "$E2E_ARTIFACTS"

trap 'stop_legs; exit 130' INT
trap 'stop_legs; exit 143' TERM

if [[ "$OVERLAP_LEGS" == "1" ]]; then
  echo "==> Fast unit suite (CPU) [$(how "$PYTEST_WORKERS" "$PYTEST_DIST")], lines marked [fast]"
  echo "==> End-to-end pipeline smoke (CPU) [$(how "$E2E_WORKERS" loadgroup)], lines marked [e2e-cpu]"
  echo "    The two run side by side."
  start_leg fast "$VENV_PYTHON" -m pytest "${FAST_ARGS[@]}"
  fast_pid=$!
  start_leg e2e-cpu "$VENV_PYTHON" -m pytest "${E2E_ARGS[@]}"
  e2e_pid=$!
  wait "$fast_pid" || status=1
  wait "$e2e_pid" || status=1
else
  echo "==> Fast unit suite (CPU) [$(how "$PYTEST_WORKERS" "$PYTEST_DIST")]"
  start_leg fast "$VENV_PYTHON" -m pytest "${FAST_ARGS[@]}"
  wait "$!" || status=1
  echo "==> End-to-end pipeline smoke (CPU) [$(how "$E2E_WORKERS" loadgroup)]"
  start_leg e2e-cpu "$VENV_PYTHON" -m pytest "${E2E_ARGS[@]}"
  wait "$!" || status=1
fi
SPECS+=("Fast (unit) suite=CPU=$JUNIT_DIR/fast.xml")
SPECS+=("End-to-end pipeline smoke=CPU=$JUNIT_DIR/e2e_cpu.xml")

# Suites 3 and 4 run in the foreground, one after the other, as they always
# have, so Ctrl-C reaches them directly.
trap - INT TERM

# Optional GPU run — only if a GPU and a RAPIDS jar are both present.
if [[ "$WANT_GPU" == "1" ]]; then
  if [[ -z "${RAPIDS_JAR:-}" ]]; then
    RAPIDS_JAR_DIR="${RAPIDS_JAR_DIR:-/opt/spark/jars}"
    RAPIDS_JAR="$(ls -t "$RAPIDS_JAR_DIR"/rapids-4-spark_*.jar 2>/dev/null | head -n1 || true)"
  fi
  if command -v nvidia-smi >/dev/null 2>&1 \
     && [[ -n "${RAPIDS_JAR:-}" && -f "${RAPIDS_JAR:-}" ]]; then
    echo "==> End-to-end pipeline smoke (GPU via RAPIDS: $RAPIDS_JAR)"
    SPARK_RAPIDS=1 RAPIDS_JAR="$RAPIDS_JAR" \
      "$VENV_PYTHON" -m pytest tests/ -m "e2e and not cluster" \
      --junitxml="$JUNIT_DIR/e2e_gpu.xml" -q || status=1
    SPECS+=("End-to-end pipeline smoke=GPU (RAPIDS Accelerator)=$JUNIT_DIR/e2e_gpu.xml")
  else
    echo "==> Skipping GPU run (no GPU and/or RAPIDS jar found)"
  fi
fi

# Optional cluster run — only if a standalone cluster and an output location are
# configured. This is the only suite that submits the job the way production does
# (spark-submit to a master, code + venv shipped to executors, GPU scheduling
# negotiated with the workers); everything above runs in local[*] and cannot see
# any of that.
# Gate matches the cluster test's own requirements (tests/e2e/test_cluster_submit.py):
# it needs a master and a shared-storage output location; the source is OPTIONAL --
# when CLUSTER_SMOKE_SOURCE_PATH is unset the test auto-stages the repo's fixtures to
# an s3a:// output base. Requiring it here would wrongly skip the suite for the exact
# self-contained run the test supports.
if [[ -n "${SPARK_MASTER_URL:-}" && -n "${CLUSTER_SMOKE_OUTPUT_PATH:-}" ]]; then
  echo "==> Cluster submit (real job -> ${SPARK_MASTER_URL})"
  # The cluster test passes its whole environment to bin/submit_spark_job.sh, which
  # reads PYG_INPUT_MODE. Set to local, the launcher copies this suite's fixtures onto
  # local disk and the job reads them there: it still passes, but stops covering the
  # s3a:// read path. Warn, don't override -- on a staged deployment local is how
  # production submits, so the choice belongs to the caller.
  if [[ "${PYG_INPUT_MODE:-s3}" == "local" ]]; then
    echo "    WARNING: PYG_INPUT_MODE=local is set, so this suite will read its"
    echo "    sources from ${PYG_LOCAL_SOURCE_ROOT:-PYG_LOCAL_SOURCE_ROOT} on local disk"
    echo "    instead of from object storage. It will still pass. Re-run with"
    echo "    PYG_INPUT_MODE=s3 to cover the s3a:// read path."
  fi
  # This is a smoke test, not a benchmark. The pipeline fans out into ~1,300 stages
  # regardless of data size, and Spark's default of 200 shuffle partitions means each
  # of those stages schedules 200 tasks over a few KB of fixtures -- pure scheduling
  # overhead. Shrinking the partition count is what makes this finish in minutes;
  # shrinking the *data* would not, because the stage count does not depend on it.
  SPARK_HOME="$CLUSTER_SPARK_HOME" \
  SPARK_EXTRA_CONF="${SPARK_EXTRA_CONF:-} --conf spark.sql.shuffle.partitions=${CLUSTER_SMOKE_SHUFFLE_PARTITIONS:-8}" \
    "$VENV_PYTHON" -m pytest tests/ -m cluster \
    --junitxml="$JUNIT_DIR/cluster.xml" -q || status=1
  SPECS+=("Cluster submit=Standalone cluster (GPU)=$JUNIT_DIR/cluster.xml")
else
  echo "==> Skipping cluster run (set SPARK_MASTER_URL and CLUSTER_SMOKE_OUTPUT_PATH"
  echo "    to submit the real job to a standalone cluster; CLUSTER_SMOKE_SOURCE_PATH"
  echo "    is optional -- fixtures auto-stage to the output base when it is unset)"
fi

# --elapsed: how long the whole report took. Suites 1 and 2 overlap, so the sum
# of the suites' own times is no longer that.
echo "==> Rendering report -> $REPORT_DIR/report.{html,json}"
"$VENV_PYTHON" bin/generate_test_report.py "$REPORT_DIR" "${SPECS[@]}" \
  --artifacts="$E2E_ARTIFACTS" --elapsed="$SECONDS"

exit "$status"
