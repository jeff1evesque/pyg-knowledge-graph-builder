"""Pin how `bin/generate_test_report.py` names what the e2e leg ran, and the time it shows.

WHY THIS IS WORTH A TEST
------------------------
The report's capacity table reads every slot_mapping.json the e2e leg wrote and
names each one after the build it came from. Under pytest-xdist each worker
writes into its own folder below --basetemp (popen-gw0/, popen-gw1/, ...), so
every build sits one folder deeper, under a name that depends on which worker
happened to run it. The table still has to list every build, named the way a
run in one process names it. The same goes for test names: under
`--dist loadgroup` xdist adds `@<group>` to a grouped test's id, and the JUnit
XML carries it.

Once the report runs legs side by side, adding up the legs' times says more
time passed than did. The caller passes its own wall time, and the headline
shows that instead.

Nothing here runs pytest or Spark: the functions under test read JUnit XML and
slot_mapping.json files written into tmp_path.
"""

import importlib.util
import json
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
TOOL = REPO_ROOT / "bin" / "generate_test_report.py"

# Where a build's slot_mapping.json sits below its run folder.
_TAIL = Path("pyg", "year=2099", "month=01", "metadata", "slot_mapping.json")

# What the report's environment line would read; fixed so no test runs git or
# imports pyspark.
_ENV = {"python": "3.12.0", "branch": "a-branch", "commit": "0000000",
        "pyspark": "4.0.0"}


def _load_tool():
    """Import by path -- bin/ is scripts, not an importable package."""
    spec = importlib.util.spec_from_file_location("generate_test_report_tool", TOOL)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="module")
def tool():
    return _load_tool()


def _junit(path, seconds, cases):
    """A minimal pytest JUnit XML file: one suite of (classname, name, seconds)."""
    body = "".join(
        f'<testcase classname="{cls}" name="{name}" time="{secs}"/>'
        for cls, name, secs in cases
    )
    path.write_text(
        '<?xml version="1.0" encoding="utf-8"?><testsuites>'
        '<testsuite name="pytest" errors="0" failures="0" skipped="0" '
        f'tests="{len(cases)}" time="{seconds}">{body}</testsuite></testsuites>'
    )
    return path


def _slot_mapping(run_dir, total_classes):
    """One build's slot_mapping.json, where the pipeline writes it."""
    path = run_dir / _TAIL
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({"collision_report": {"class_identity": {
        "total_classes": total_classes,
        "segment_dim": 160,
        "headroom_classes": 160 - total_classes,
        "distinct_codes": total_classes,
        "classes_sharing_a_code": [],
        "linearly_separable": True,
    }}}))


# --------------------------------------------------------------------------- #
# Naming the builds and the tests
# --------------------------------------------------------------------------- #

@pytest.mark.parametrize(("run", "name"), [
    ("test_full_ntriples0", "test_full_ntriples0"),
    ("reproducibility0/run1", "reproducibility0/run1"),
    ("popen-gw3/test_full_ntriples0", "test_full_ntriples0"),
    ("popen-gw12/reproducibility0/run1", "reproducibility0/run1"),
], ids=["a test's run", "a twin run", "a test's run on a worker",
        "a twin run on a worker"])
def test_a_build_is_named_by_the_folders_above_its_pyg_tree(tool, run, name):
    base = Path("/basetemp")
    assert tool._build_name(base, base / run / _TAIL) == name


# The builds one e2e run writes, and which worker ran each, as an
# `-n 3 --dist loadgroup` run might spread them.
_BUILDS = [
    ("test_full_ntriples0", "popen-gw0"),
    ("test_full_turtle_parquet0", "popen-gw0"),
    ("reproducibility0/run1", "popen-gw1"),
    ("reproducibility0/run2", "popen-gw1"),
    ("query-tables-e2e0", "popen-gw2"),
    ("test_a_node_filter_narrows_the0/all", "popen-gw2"),
    ("test_a_node_filter_narrows_the0/narrowed", "popen-gw2"),
]


def test_the_capacity_table_reads_the_same_under_xdist_as_in_one_process(
    tool, tmp_path
):
    """Every build is listed once, under its own name, with its own numbers."""
    one_process, xdist = tmp_path / "one-process", tmp_path / "xdist"
    for classes, (build, worker) in enumerate(_BUILDS, start=100):
        _slot_mapping(one_process / build, classes)
        _slot_mapping(xdist / worker / build, classes)

    def by_build(rows):
        return sorted(rows, key=lambda row: row["build"])

    rows = tool._encoding_capacity(str(xdist))
    assert by_build(rows) == by_build(tool._encoding_capacity(str(one_process)))
    assert sorted(row["build"] for row in rows) == sorted(b for b, _ in _BUILDS)


def test_a_grouped_test_is_listed_under_its_own_name(tool, tmp_path):
    """The `@<group>` xdist adds goes; an `@` inside a parametrize id stays."""
    xml = _junit(tmp_path / "e2e_cpu.xml", 12.0, [
        ("tests.e2e.test_pipeline_smoke", "test_output_is_reproducible@twin_runs", 3.0),
        ("tests.e2e.test_pipeline_smoke", "test_full_ntriples", 3.0),
        ("tests.test_tool", "test_x[a@b]", 3.0),
        ("tests.test_tool", "test_x[a-b]@grp", 3.0),
    ])
    assert [case["name"] for case in tool._parse_suite(str(xml))["tests"]] == [
        "test_pipeline_smoke::test_output_is_reproducible",
        "test_pipeline_smoke::test_full_ntriples",
        "test_tool::test_x[a@b]",
        "test_tool::test_x[a-b]",
    ]


# --------------------------------------------------------------------------- #
# The headline time
# --------------------------------------------------------------------------- #

@pytest.fixture
def two_legs(tmp_path):
    """Specs for two legs whose own clocks read 621.7 s and 806.3 s."""
    fast = _junit(tmp_path / "fast.xml", 621.7, [("tests.test_a", "test_one", 1.0)])
    e2e = _junit(tmp_path / "e2e_cpu.xml", 806.3, [("tests.e2e.test_b", "test_two", 2.0)])
    return [f"Fast (unit) suite=CPU={fast}", f"End-to-end pipeline smoke=CPU={e2e}"]


def _run_main(tool, monkeypatch, out_dir, *args):
    """Run the script's main() as the shell would; return (report.json, report.html)."""
    monkeypatch.setattr(tool, "_env", lambda include_rapids: dict(_ENV))
    monkeypatch.setattr(sys, "argv", ["generate_test_report.py", str(out_dir), *args])
    tool.main()
    return (
        json.loads((out_dir / "report.json").read_text()),
        (out_dir / "report.html").read_text(),
    )


def _tile(tool, seconds, label):
    return f'<div class="v">{tool._fmt(seconds)}</div><div class="k">{label}</div>'


def test_the_headline_is_the_wall_time_the_caller_gives(
    tool, monkeypatch, tmp_path, two_legs
):
    """Run side by side, legs of 621.7 s and 806.3 s can end 854.2 s after the
    report started: the headline says 854.2 s, and the 1,428.0 s they add up to
    stays in the JSON."""
    report, page = _run_main(
        tool, monkeypatch, tmp_path / "out", *two_legs, "--elapsed=854.2"
    )
    assert report["totals"]["elapsed_s"] == 854.2
    assert report["totals"]["duration_s"] == 1428.0
    assert _tile(tool, 854.2, "Wall time") in page
    assert '<div class="k">Duration</div>' not in page


def test_without_a_wall_time_the_headline_is_the_legs_added_up(
    tool, monkeypatch, tmp_path, two_legs
):
    """A caller that passes no --elapsed gets the report it got before."""
    report, page = _run_main(tool, monkeypatch, tmp_path / "out", *two_legs)
    assert "elapsed_s" not in report["totals"]
    assert _tile(tool, 1428.0, "Duration") in page


@pytest.mark.parametrize("value", ["soon", "nan", "-1"],
                         ids=["not a number", "not finite", "negative"])
def test_an_elapsed_that_is_not_a_number_of_seconds_is_left_out(
    tool, monkeypatch, tmp_path, two_legs, capsys, value
):
    """The report is all a long run leaves behind, so a bad --elapsed is warned
    about and dropped, and the report is still written."""
    report, page = _run_main(
        tool, monkeypatch, tmp_path / "out", *two_legs, f"--elapsed={value}"
    )
    assert "elapsed_s" not in report["totals"]
    assert _tile(tool, 1428.0, "Duration") in page
    assert f"ignoring --elapsed={value}" in capsys.readouterr().err
