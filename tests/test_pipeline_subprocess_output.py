"""The e2e twin runs write their output to files, never to pipes.

tests/e2e/test_pipeline_smoke.py starts each reproducibility twin as its own
build_graph process, and reads nothing from it until its test waits for it. A
pipe holds 64 KiB. A run's log fills that within a minute, and the run then
stops at its next write until someone reads the pipe. With pipes, the second
twin waited for the first to end, and in a run in one process neither twin ran
beside the module's other tests (#487). Nothing failed; the e2e suite was only
slower, so no e2e test would notice the pipes coming back. These tests do, with
stand-in processes and no Spark.

The e2e module is loaded by path because tests/ is not a package, as
tests/test_bridge_coverage_guard.py does. Loading it runs nothing.
"""
import importlib.util
import subprocess
import sys
from pathlib import Path

import pytest

_SMOKE_PATH = Path(__file__).resolve().parent / "e2e" / "test_pipeline_smoke.py"
_spec = importlib.util.spec_from_file_location("_e2e_smoke_output", _SMOKE_PATH)
_smoke = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_smoke)

# A stand-in for one build_graph run: argv is its role and the marker file.
# Each writes 1 MiB to stdout and to stderr, 16 times what a pipe holds. The
# second then writes the marker and ends. The first waits for the marker, so it
# ends well only if the second got all its output out while the first was the
# one being waited on.
_TWIN = r"""
import os, sys, time
role, marker = sys.argv[1], sys.argv[2]
chunk = b"x" * 65536
for _ in range(16):
    os.write(1, chunk)
    os.write(2, chunk)
if role == "second":
    open(marker, "w").close()
    sys.exit(0)
deadline = time.monotonic() + 30
while not os.path.exists(marker):
    if time.monotonic() > deadline:
        sys.exit(3)
    time.sleep(0.05)
"""

# A stand-in for a run that fails after a long log.
_FAILING = r"""
import sys
for n in range(5000):
    print(f"line {n} of the log", file=sys.stderr)
print("the last thing it said", file=sys.stderr)
sys.exit(1)
"""


@pytest.fixture
def stand_in(monkeypatch):
    """Make _start_pipeline_subprocess start `python -c <script> <args>` instead
    of build_graph, with everything else it passes to Popen kept as it is."""
    real_popen = subprocess.Popen
    calls = []

    def use(script, *argv_per_call):
        argvs = iter(argv_per_call)

        def popen(cmd, **kwargs):
            calls.append(kwargs)
            return real_popen([sys.executable, "-c", script, *next(argvs)], **kwargs)

        monkeypatch.setattr(subprocess, "Popen", popen)
        return calls

    return use


def _stop(*procs):
    for proc in procs:
        if proc.poll() is None:
            proc.kill()
            proc.wait()


def test_a_run_s_output_goes_to_files_beside_its_work_dir(stand_in, tmp_path):
    calls = stand_in("", ())  # a stand-in that does nothing
    work_dir = tmp_path / "reproducibility0" / "run1"

    proc = _smoke._start_pipeline_subprocess(work_dir)
    proc.wait(timeout=60)

    (kwargs,) = calls
    for stream in ("stdout", "stderr"):
        assert kwargs[stream] is not subprocess.PIPE, stream
        assert Path(kwargs[stream].name) == work_dir.parent / f"run1.{stream}.log"
    # Nothing in the run's own tree: that holds only what the pipeline wrote.
    assert not work_dir.exists()


def test_the_second_twin_is_not_held_up_while_the_first_is_waited_on(
    stand_in, tmp_path
):
    marker = tmp_path / "the second run got all its output out"
    stand_in(_TWIN, ("first", str(marker)), ("second", str(marker)))
    base = tmp_path / "reproducibility0"
    run1, run2 = base / "run1", base / "run2"

    first = _smoke._start_pipeline_subprocess(run1)
    second = _smoke._start_pipeline_subprocess(run2)
    try:
        # Waited on in the order twin_runs waits on them. Had the second's output
        # nowhere to go until it is waited on, it could not write the marker, and
        # the first would end with 3.
        _smoke._finish_pipeline_subprocess(run1, first)
        _smoke._finish_pipeline_subprocess(run2, second)
    finally:
        _stop(first, second)


def test_a_failed_run_reports_the_end_of_its_output_and_where_the_rest_is(
    stand_in, tmp_path
):
    stand_in(_FAILING, ())
    work_dir = tmp_path / "reproducibility0" / "run1"

    proc = _smoke._start_pipeline_subprocess(work_dir)
    try:
        with pytest.raises(AssertionError) as failed:
            _smoke._finish_pipeline_subprocess(work_dir, proc)
    finally:
        _stop(proc)

    message = str(failed.value)
    assert "the last thing it said" in message
    assert "line 0 of the log" not in message  # only the end of a long log
    assert str(work_dir.parent / "run1.stderr.log") in message
