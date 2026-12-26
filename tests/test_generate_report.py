"""Pin how `bin/generate_report.sh` arranges its four suites.

WHY THIS IS WORTH A TEST
------------------------
The report runs the fast suite and the CPU e2e smoke side by side (#487), and
starts the GPU suite only once both have ended. Each of those is a promise the
script's shell plumbing has to keep, and a green report shows none of them:

- a suite that fails while the other is still running must still fail the
  report, and must not stop the other suite;
- the GPU suite must not start early. Its RAPIDS pool is sized from the memory
  that is free when it starts (tests/e2e/conftest.py), so started beside the CPU
  suites it would get a smaller pool than the report has always given it;
- stopping the report must stop the suites running in the background. Ctrl-C
  does not reach a background job by itself, so without the script's trap they
  would run on, JVMs and all, after the report had gone.

These tests run the real script with a stand-in for the venv's python. The
stand-in writes down which suite called it, with what arguments, and when it
started and ended. No pytest run, Spark, GPU or cluster is involved.
"""

import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPT = REPO_ROOT / "bin" / "generate_report.sh"

pytestmark = pytest.mark.launcher

# What the script runs xdist with when no knob is set.
DEFAULT_FAST_XDIST = ("8", "load")
DEFAULT_E2E_XDIST = ("7", "loadgroup")

# Everything the script reads from its environment. This suite also runs inside
# the report itself, whose environment sets some of these, so every test starts
# from none of them and sets only what it means to.
KNOBS = (
    "VENV_PYTHON", "DRIVER_MEMORY", "REPORT_DIR", "PYTEST_WORKERS",
    "PYTEST_DIST", "E2E_WORKERS", "OVERLAP_LEGS", "TWIN_RUNS_SEQUENTIAL",
    "RAPIDS_JAR", "RAPIDS_JAR_DIR", "SPARK_RAPIDS", "SPARK_MASTER_URL",
    "CLUSTER_SMOKE_SOURCE_PATH", "CLUSTER_SMOKE_OUTPUT_PATH",
    "CLUSTER_SMOKE_SHUFFLE_PARTITIONS", "SPARK_EXTRA_CONF", "PYG_INPUT_MODE",
    "PYSPARK_SUBMIT_ARGS",
)

# The stand-in for the venv's python. It tells the suites apart by their
# arguments, the way the script calls them: `-m "not e2e"` is the fast suite,
# `-m "e2e and not cluster"` the e2e smoke (on the GPU when SPARK_RAPIDS=1 is in
# its environment), `-m cluster` the cluster suite, and generate_test_report.py
# the renderer.
STUB = r"""#!/usr/bin/env bash
args=" $* "
case "$args" in
  *" -m not e2e "*) leg=fast ;;
  *" -m e2e and not cluster "*)
    if [[ "${SPARK_RAPIDS:-}" == "1" ]]; then leg=e2e-gpu; else leg=e2e-cpu; fi ;;
  *" -m cluster "*) leg=cluster ;;
  *"generate_test_report.py"*) leg=render ;;
  *) leg=unknown ;;
esac
printf '%s\n' "$@" > "$STUB_CALLS/$leg.args"
echo "start $leg" >> "$STUB_LOG"
touch "$STUB_CALLS/$leg.started"
echo "output of $leg"

if [[ "$leg" == fast || "$leg" == e2e-cpu ]]; then
  # STUB_MEET: wait up to 20 s for the other CPU suite to start, and note whether
  # it did. Two suites run side by side meet; run one after the other, the first
  # waits alone.
  if [[ -n "${STUB_MEET:-}" ]]; then
    other=e2e-cpu
    [[ "$leg" == e2e-cpu ]] && other=fast
    for _ in $(seq 200); do
      [[ -e "$STUB_CALLS/$other.started" ]] && break
      sleep 0.1
    done
    if [[ -e "$STUB_CALLS/$other.started" ]]; then
      echo "met $leg" >> "$STUB_LOG"
    else
      echo "alone $leg" >> "$STUB_LOG"
    fi
  fi
  # STUB_SLEEP_<suite>: how long the suite runs. The sleep is a child process,
  # like pytest's workers, so the tests can see whether it was stopped too.
  var="STUB_SLEEP_${leg//-/_}"
  sleep "${!var:-0}" &
  child=$!
  echo "pids $leg $$ $child" >> "$STUB_LOG"
  wait "$child"
fi

for arg in "$@"; do
  case "$arg" in
    --junitxml=*)
      echo '<testsuite tests="0" failures="0" errors="0" skipped="0" time="0"/>' \
        > "${arg#--junitxml=}" ;;
  esac
done
echo "end $leg" >> "$STUB_LOG"
var="STUB_EXIT_${leg//-/_}"
exit "${!var:-0}"
"""


def _env(tmp_path, gpu=True, cluster=True, **overrides):
    env = {key: value for key, value in os.environ.items() if key not in KNOBS}

    stub = tmp_path / "python"
    stub.write_text(STUB)
    stub.chmod(0o755)
    calls = tmp_path / "calls"
    calls.mkdir(exist_ok=True)
    env.update({
        "VENV_PYTHON": str(stub),
        # Not the checkout's reports/tests: the script clears the e2e artifacts
        # under it before the e2e suite starts.
        "REPORT_DIR": str(tmp_path / "report"),
        "STUB_LOG": str(tmp_path / "stub.log"),
        "STUB_CALLS": str(calls),
    })

    if gpu:
        # The GPU suite runs when nvidia-smi is on PATH and RAPIDS_JAR is a file.
        bindir = tmp_path / "bin"
        bindir.mkdir(exist_ok=True)
        smi = bindir / "nvidia-smi"
        smi.write_text("#!/usr/bin/env bash\nexit 0\n")
        smi.chmod(0o755)
        jar = tmp_path / "rapids-4-spark_stub.jar"
        jar.write_bytes(b"")
        env["PATH"] = f"{bindir}{os.pathsep}{env['PATH']}"
        env["RAPIDS_JAR"] = str(jar)
    if cluster:
        env["SPARK_MASTER_URL"] = "spark://localhost:7077"
        env["CLUSTER_SMOKE_OUTPUT_PATH"] = str(tmp_path / "cluster-output")

    env.update({key: str(value) for key, value in overrides.items()})
    return env


def _report(tmp_path, *args, gpu=True, cluster=True, **overrides):
    if not gpu:
        args = ("--no-gpu", *args)
    return subprocess.run(
        ["bash", str(SCRIPT), *args],
        cwd=REPO_ROOT, env=_env(tmp_path, gpu, cluster, **overrides),
        capture_output=True, text=True, timeout=120,
    )


def _events(tmp_path):
    log = tmp_path / "stub.log"
    return log.read_text().splitlines() if log.exists() else []


def _args(tmp_path, leg):
    return (tmp_path / "calls" / f"{leg}.args").read_text().splitlines()


def _xdist(args):
    """The suite's (-n, --dist) values, or None when it runs without xdist."""
    if "-n" not in args and "--dist" not in args:
        return None
    return args[args.index("-n") + 1], args[args.index("--dist") + 1]


def _stub_pids(tmp_path, legs, timeout=30):
    """Wait for each leg's stand-in to note its pid and its child's; return them."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        found = {
            parts[1]: [int(parts[2]), int(parts[3])]
            for parts in (line.split() for line in _events(tmp_path))
            if parts[0] == "pids"
        }
        if all(leg in found for leg in legs):
            return [pid for leg in legs for pid in found[leg]]
        time.sleep(0.1)
    raise AssertionError(f"{legs} never started; stand-in log: {_events(tmp_path)}")


def _alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    # A process that has exited but not been reaped yet is still listed.
    stat = Path(f"/proc/{pid}/stat")
    try:
        return stat.read_text().rsplit(")", 1)[1].split()[0] != "Z"
    except (OSError, IndexError):
        return True


# --------------------------------------------------------------------------- #
# The order the suites run in
# --------------------------------------------------------------------------- #

def test_the_cpu_suites_run_side_by_side_and_the_gpu_suite_waits_for_both(tmp_path):
    result = _report(tmp_path, STUB_MEET=1)
    assert result.returncode == 0, result.stdout + result.stderr
    events = _events(tmp_path)

    assert "met fast" in events and "met e2e-cpu" in events, (
        f"the fast suite and the CPU e2e suite did not run at the same time: {events}"
    )
    gpu = events.index("start e2e-gpu")
    assert events.index("end fast") < gpu, events
    assert events.index("end e2e-cpu") < gpu, events
    assert events.index("end e2e-gpu") < events.index("start cluster"), events
    assert events.index("end cluster") < events.index("start render"), events


def test_with_overlap_off_the_fast_suite_ends_before_the_e2e_suite_starts(tmp_path):
    result = _report(tmp_path, OVERLAP_LEGS=0)
    assert result.returncode == 0, result.stdout + result.stderr
    events = _events(tmp_path)

    assert events.index("end fast") < events.index("start e2e-cpu"), events
    assert events.index("end e2e-cpu") < events.index("start e2e-gpu"), events


def test_the_renderer_gets_every_suite_in_order_and_the_elapsed_time(tmp_path):
    result = _report(tmp_path, STUB_SLEEP_fast=1.2, STUB_SLEEP_e2e_cpu=1.2)
    assert result.returncode == 0, result.stdout + result.stderr
    args = _args(tmp_path, "render")

    assert args[:2] == ["bin/generate_test_report.py", str(tmp_path / "report")]
    specs = [arg.split("=", 2) for arg in args[2:] if not arg.startswith("--")]
    assert [(label, mode) for label, mode, _ in specs] == [
        ("Fast (unit) suite", "CPU"),
        ("End-to-end pipeline smoke", "CPU"),
        ("End-to-end pipeline smoke", "GPU (RAPIDS Accelerator)"),
        ("Cluster submit", "Standalone cluster (GPU)"),
    ]
    assert [Path(path).name for _, _, path in specs] == [
        "fast.xml", "e2e_cpu.xml", "e2e_gpu.xml", "cluster.xml",
    ]
    assert f"--artifacts={tmp_path / 'report' / 'e2e-artifacts'}" in args

    elapsed = [arg.split("=", 1)[1] for arg in args if arg.startswith("--elapsed=")]
    assert len(elapsed) == 1, args
    # The two CPU suites ran for 1.2 s each, side by side.
    assert float(elapsed[0]) >= 1, args


def test_each_line_a_cpu_suite_prints_carries_its_name(tmp_path):
    result = _report(tmp_path)
    assert result.returncode == 0, result.stdout + result.stderr
    lines = result.stdout.splitlines()

    assert "[fast] output of fast" in lines
    assert "[e2e-cpu] output of e2e-cpu" in lines
    # The suites that run on their own print as they always have.
    assert "output of e2e-gpu" in lines
    assert "output of cluster" in lines


# --------------------------------------------------------------------------- #
# A failing suite
# --------------------------------------------------------------------------- #

@pytest.mark.parametrize("failing", ["fast", "e2e-cpu"])
def test_a_failing_cpu_suite_lets_the_other_finish_and_fails_the_report(
    tmp_path, failing
):
    other = "e2e-cpu" if failing == "fast" else "fast"
    result = _report(tmp_path, **{
        f"STUB_EXIT_{failing.replace('-', '_')}": 1,
        f"STUB_SLEEP_{other.replace('-', '_')}": 1,
    })
    events = _events(tmp_path)

    assert result.returncode == 1, result.stdout + result.stderr
    # The failing suite ended first, and the other still ran to its end.
    assert events.index(f"end {failing}") < events.index(f"end {other}"), events
    # The rest of the report goes on, as it did when the suites ran in turn.
    assert "start e2e-gpu" in events and "start render" in events, events


# --------------------------------------------------------------------------- #
# The worker knobs
# --------------------------------------------------------------------------- #

@pytest.mark.parametrize(
    "knobs, fast, e2e",
    [
        ({}, DEFAULT_FAST_XDIST, DEFAULT_E2E_XDIST),
        ({"PYTEST_WORKERS": 0, "E2E_WORKERS": 0}, None, None),
        (
            {"PYTEST_WORKERS": 5, "PYTEST_DIST": "worksteal", "E2E_WORKERS": 3},
            ("5", "worksteal"),
            ("3", "loadgroup"),
        ),
    ],
    ids=["defaults", "no-xdist", "set"],
)
def test_the_worker_knobs_reach_pytest(tmp_path, knobs, fast, e2e):
    result = _report(tmp_path, gpu=False, cluster=False, **knobs)
    assert result.returncode == 0, result.stdout + result.stderr

    assert _xdist(_args(tmp_path, "fast")) == fast
    e2e_args = _args(tmp_path, "e2e-cpu")
    assert _xdist(e2e_args) == e2e
    assert f"--basetemp={tmp_path / 'report' / 'e2e-artifacts'}" in e2e_args


@pytest.mark.parametrize(
    "knob, value",
    [("PYTEST_WORKERS", "auto"), ("E2E_WORKERS", "-1"), ("OVERLAP_LEGS", "yes")],
)
def test_a_knob_it_cannot_read_stops_the_report_before_any_suite(
    tmp_path, knob, value
):
    """A typo would otherwise read as 0 workers and quietly run in one process."""
    result = _report(tmp_path, gpu=False, cluster=False, **{knob: value})

    assert result.returncode == 2
    assert knob in result.stderr
    assert _events(tmp_path) == []


def test_old_e2e_artifacts_are_cleared_under_report_dir(tmp_path):
    stale = tmp_path / "report" / "e2e-artifacts" / "stale.txt"
    stale.parent.mkdir(parents=True)
    stale.write_text("from an earlier run")

    result = _report(tmp_path, gpu=False, cluster=False)

    assert result.returncode == 0, result.stdout + result.stderr
    assert not stale.exists()


# --------------------------------------------------------------------------- #
# Stopping the report
# --------------------------------------------------------------------------- #

# Starts the script with SIGINT at its default. This suite can itself run inside
# a report, as a background job, which bash starts with SIGINT ignored; an
# ignored signal stays ignored through exec, and a shell cannot trap a signal it
# was started with ignored.
_WITH_SIGINT = (
    "import os, signal, sys; "
    "signal.signal(signal.SIGINT, signal.SIG_DFL); "
    "os.execvp('bash', ['bash', *sys.argv[1:]])"
)


@pytest.mark.parametrize(
    "sig, code", [(signal.SIGTERM, 143), (signal.SIGINT, 130)], ids=["TERM", "INT"]
)
def test_stopping_the_report_stops_both_cpu_suites(tmp_path, sig, code):
    env = _env(tmp_path, gpu=False, cluster=False,
               STUB_SLEEP_fast=60, STUB_SLEEP_e2e_cpu=60)
    proc = subprocess.Popen(
        [sys.executable, "-c", _WITH_SIGINT, str(SCRIPT), "--no-gpu"],
        cwd=REPO_ROOT, env=env,
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    pids = []
    try:
        pids = _stub_pids(tmp_path, ("fast", "e2e-cpu"))
        proc.send_signal(sig)
        assert proc.wait(timeout=30) == code

        deadline = time.monotonic() + 10
        while any(map(_alive, pids)) and time.monotonic() < deadline:
            time.sleep(0.1)
        left = [pid for pid in pids if _alive(pid)]
        assert not left, f"still running after the report stopped: {left}"
        assert "start render" not in _events(tmp_path)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
        for pid in pids:
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
