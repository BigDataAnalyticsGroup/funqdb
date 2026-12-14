#
#    This is funqDB, a query processing library and system built around FDM and FQL.
#
#    Copyright (C) 2026 Prof. Dr. Jens Dittrich, Saarland University
#
#    This program is free software: you can redistribute it and/or modify
#    it under the terms of the GNU Affero General Public License as
#    published by the Free Software Foundation, either version 3 of the
#    License, or (at your option) any later version.
#
#    This program is distributed in the hope that it will be useful,
#    but WITHOUT ANY WARRANTY; without even the implied warranty of
#    MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
#    GNU Affero General Public License for more details.
#
#    You should have received a copy of the GNU Affero General Public License
#    along with this program.  If not, see <https://www.gnu.org/licenses/>.
#
#

"""The report writer's gate: a report is written only for a complete run."""

import json
from pathlib import Path

import pytest

from tests.benchmarks.tools.framework.forward_report import (
    forward_report_definition,
    passed_case,
)
from tests.benchmarks.tools.framework.report_writer import (
    RecordedReport,
    write_artifact_files,
)

DEFINITION = forward_report_definition("Report")  # the forward report shape
CATALOG = ["b", "a"]  # a two-case catalog, deliberately not in sorted order


@pytest.mark.parametrize(
    "recorded_ids",
    [
        [],  # nothing ran, e.g. every case was skipped
        ["a"],  # a -k filter, -x or a collection error left `b` out
        ["a", "b", "c"],  # a record the catalog does not name
        ["a", "b", "b"],  # a case recorded twice
    ],
)
def test_write_artifact_files_writes_nothing_for_an_incomplete_run(
    tmp_path: Path, recorded_ids: list[str]
) -> None:
    """A run that did not record each of the catalog's cases exactly once leaves
    the output directory untouched and says so."""
    cases = [passed_case(DEFINITION, case_id) for case_id in recorded_ids]  # per id
    report = RecordedReport(DEFINITION, cases)  # the run as recorded

    written = write_artifact_files(report, tmp_path, CATALOG)  # refused

    assert written is False  # the caller learns nothing was written
    assert list(tmp_path.iterdir()) == []  # no file created or truncated


def test_write_artifact_files_keeps_the_last_complete_report(tmp_path: Path) -> None:
    """A complete run replaces the report; a filtered run after it leaves the
    complete report as it was instead of shrinking it."""
    old_a = passed_case(DEFINITION, "a", "old")  # the first full run's `a`
    old_b = passed_case(DEFINITION, "b", "old")  # the first full run's `b`
    new_a = passed_case(DEFINITION, "a", "new")  # the second full run's `a`
    new_b = passed_case(DEFINITION, "b", "new")  # the second full run's `b`
    filtered_a = passed_case(DEFINITION, "a", "filtered")  # a -k run over `a` only
    first = RecordedReport(DEFINITION, [old_a, old_b])  # a first full run
    second = RecordedReport(DEFINITION, [new_a, new_b])  # a second full run
    filtered = RecordedReport(DEFINITION, [filtered_a])  # then the filtered run
    report = tmp_path / "Report.json"  # the report of the last full run

    write_artifact_files(first, tmp_path, CATALOG)  # writes `first`
    replaced = write_artifact_files(second, tmp_path, CATALOG)  # again
    kept = write_artifact_files(filtered, tmp_path, CATALOG)  # partial

    assert replaced is True  # a repeated complete run rewrites the report
    assert kept is False  # the filtered run is refused
    cases = json.loads(report.read_text(encoding="utf-8"))["cases"]  # as kept
    assert [case["output"] for case in cases] == ["new", "new"]  # the second run's


def test_write_artifact_files_writes_both_files_for_a_complete_run(
    tmp_path: Path,
) -> None:
    """A complete run writes the JSON and the HTML report with exactly its records."""
    b = passed_case(DEFINITION, "b", "dbf.b")  # the catalog's first case
    a = passed_case(DEFINITION, "a", "dbf.a")  # the catalog's second case
    report = RecordedReport(DEFINITION, [b, a])  # recorded in catalog order

    written = write_artifact_files(report, tmp_path, CATALOG)  # a complete run

    assert written is True  # the caller learns the files were written
    json_text = (tmp_path / "Report.json").read_text(encoding="utf-8")  # as written
    cases = json.loads(json_text)["cases"]  # the records beside the definition
    outputs = [(case["id"], case["output"]) for case in cases]  # what each holds
    assert outputs == [("b", "dbf.b"), ("a", "dbf.a")]  # every record, in run order
    assert (tmp_path / "Report.html").exists()  # the page is written alongside


def test_write_artifact_files_writes_a_complete_run_in_another_order(
    tmp_path: Path,
) -> None:
    """The gate checks which cases ran, not their order; the JSON keeps the run order."""
    a = passed_case(DEFINITION, "a")  # the catalog's second case
    b = passed_case(DEFINITION, "b")  # the catalog's first case
    report = RecordedReport(DEFINITION, [a, b])  # the reverse of the catalog order

    written = write_artifact_files(report, tmp_path, CATALOG)  # a complete run

    assert written is True  # the order does not refuse the run
    json_text = (tmp_path / "Report.json").read_text(encoding="utf-8")  # as written
    ids = [case["id"] for case in json.loads(json_text)["cases"]]  # as recorded
    assert ids == ["a", "b"]  # in run order, not catalog order


def test_write_artifact_files_creates_a_missing_output_directory(
    tmp_path: Path,
) -> None:
    """The reports are not in git, so a fresh checkout has no folder for them."""
    a = passed_case(DEFINITION, "a")  # the catalog's second case
    b = passed_case(DEFINITION, "b")  # the catalog's first case
    report = RecordedReport(DEFINITION, [b, a])  # a complete run
    missing = tmp_path / "reports" / "catalog"  # neither folder exists yet

    written = write_artifact_files(report, missing, CATALOG)  # creates both folders

    assert written is True  # the missing folder does not refuse the run
    assert (missing / "Report.json").exists()  # the record is in the new folder
    assert (missing / "Report.html").exists()  # and the page beside it
