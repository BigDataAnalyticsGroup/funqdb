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

"""Collects the cases of a test module and writes its report artifacts."""

from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path

import pytest

from benchmarks.tools.report import ReportCase, ReportDefinition, write_report
from tests.benchmarks.tools.testcases.case import Case

ARTIFACTS_DIR = Path(__file__).resolve().parents[1] / "artifacts"


@dataclass(frozen=True)
class RecordedReport:
    """The cases of one report, recorded in run order."""

    definition: ReportDefinition
    cases: list[ReportCase] = field(default_factory=list)


def report_fixture(
    definition: ReportDefinition, cases: list[Case]
) -> Callable[[], Iterator[RecordedReport]]:
    """A module-scoped fixture that collects the `ReportCase`s of `cases` and, on
    teardown, writes `definition`'s report from them (see `write_artifact_files`)."""
    case_ids = [case.id for case in cases]

    @pytest.fixture(scope="module")
    def report() -> Iterator[RecordedReport]:
        """The module's `RecordedReport`, written to the artifacts on teardown."""
        recorded = RecordedReport(definition)
        yield recorded
        write_artifact_files(recorded, ARTIFACTS_DIR, case_ids)

    return report


def write_artifact_files(
    report: RecordedReport, output_dir: Path, case_ids: list[str]
) -> bool:
    """Write `report` into `output_dir`, which it creates if missing, but only when
    it holds each of `case_ids` exactly once, so a filtered, aborted or repeated run
    cannot corrupt the last complete report. Returns whether it was written."""
    recorded_ids = sorted(case.id for case in report.cases)
    if recorded_ids != sorted(case_ids):
        return False

    output_dir.mkdir(parents=True, exist_ok=True)
    write_report(report.definition, report.cases, output_dir)
    return True
