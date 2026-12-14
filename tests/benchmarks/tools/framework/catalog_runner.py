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

"""Runs one catalog case through the pipeline and checks its contract."""

import os

import duckdb
import pytest

from benchmarks.datasets.registry import DATASETS, LiveDatasets
from benchmarks.tools.limitations import Limitation
from benchmarks.tools.pipeline.results import ScriptResult
from benchmarks.tools.pipeline.run import run_live_script
from benchmarks.tools.pipeline.stages import FORWARD_STAGE_COLUMNS, Stage
from benchmarks.tools.render.config import Config
from benchmarks.tools.report import ReportCase, ReportDefinition, ReportLimitation
from tests.benchmarks.tools.framework.forward_report import OPTIMIZED_SQL
from tests.benchmarks.tools.framework.report_writer import RecordedReport
from tests.benchmarks.tools.testcases.case import Case

_DEFAULT_SETTINGS = Config().settings
# the limitations that say why a `render_only` case is never run: its FQL takes
# too long, or recurses without bound
_NEVER_RUN_LIMITATIONS = (
    Limitation.SUBQUERY_PER_ROW,
    Limitation.SELECT_SUBQUERY_RECURSION,
)
# the limitations the pipeline names while it runs the FQL or compares the rows
# (see `_limitation_name` of the pipeline); any other one is a diagnosis there
_NAMED_BY_THE_RUN = (Limitation.REFERENCE_NOT_ROW_COMPARABLE,)
# the error of a `render_only` case in the report, which counts a case without a
# failed stage and without an error as passed
_NOT_RUN = "Not run: the case is render-only."


def run_case(case: Case, datasets: LiveDatasets, report: RecordedReport) -> None:
    """Run `case` against its dataset, record its `ReportCase` in `report`, and
    assert it meets the case's contract."""
    _open_or_skip(datasets, case.dataset)
    result = run_live_script(
        datasets, case.dataset, case.sql, case.config, case.render_only
    )
    report_case = _report_case(report.definition, case, result)
    report.cases.append(report_case)

    assert_reaches(case, result)
    _assert_limitation(case, result)


def _open_or_skip(datasets: LiveDatasets, dataset_key: str) -> None:
    """Open the dataset of `dataset_key`, so the run finds it open. Where opening
    raises a `duckdb.IOException`, as when DuckDB cannot install or load an
    extension, the test is skipped; in CI (environment variable `CI` set) it fails
    instead (as `open_or_skip` of the dataset tests does)."""
    try:
        datasets.get(dataset_key)
    except duckdb.IOException as error:  # includes duckdb.HTTPException
        message = f"the DuckDB extension is unavailable: {error}"
        if os.environ.get("CI"):
            pytest.fail(message)
        pytest.skip(message)


def _report_case(
    definition: ReportDefinition, case: Case, result: ScriptResult
) -> ReportCase:
    """The `ReportCase` that records `result` of `case` under `definition`."""
    report_case = definition.create_empty_case(case.id)
    statuses = result.statuses
    report_case.statuses = {
        column.key: statuses[stage] for stage, column in FORWARD_STAGE_COLUMNS.items()
    }
    report_case.input = result.sql
    # the report's code blocks hold text: an output not produced is empty there
    report_case.intermediates = {OPTIMIZED_SQL: result.optimized_sql or ""}
    report_case.output = result.fql or ""
    report_case.expected_output = case.expected_fql
    report_case.sql_result = result.sql_result
    report_case.fql_result = result.fql_result
    report_case.error = result.error
    limitation = case.expected_limitation
    if case.render_only and limitation is not None and result.error is None:
        report_case.error = _NOT_RUN
    raised = limitation is not None and result.limitation == limitation.name
    report_case.limitation = _report_limitation(limitation, raised)
    report_case.settings = {
        option: style
        for option, style in case.config.settings.items()
        if style != _DEFAULT_SETTINGS[option]
    }
    return report_case


def _report_limitation(
    limitation: Limitation | None, raised: bool
) -> ReportLimitation | None:
    """The report form of `limitation`, checked only if the pipeline `raised` it; None for none."""
    if limitation is None:
        return None

    return ReportLimitation(
        limitation.name, limitation.category.value, limitation.description, raised
    )


def assert_reaches(case: Case, result: ScriptResult) -> None:
    """Every stage up to `case.reaches` passed and, where the case is run that
    far, the next one failed: a stage that was not measured (None) is no failure.
    A case that is not run (`render_only`, or a dataset without data) reaches
    FQL Rendering at most. A pinned `expected_fql` matches verbatim."""
    is_run = DATASETS[case.dataset].has_data and not case.render_only
    never_run = f"{case.id}: {case.reaches.name} is never run"
    assert is_run or case.reaches <= Stage.RENDER, never_run
    for stage in Stage:
        if stage.is_data_gated and not is_run:
            break

        status = result.statuses[stage]
        if stage <= case.reaches:
            failure = f"{case.id}: {stage.name} should pass: {result.error}"
            assert status is True, failure
        else:
            assert status is False, f"{case.id}: {stage.name} should fail"
            break

    if case.expected_fql is not None:
        assert result.fql == case.expected_fql


def _assert_limitation(case: Case, result: ScriptResult) -> None:
    """A limitation the pipeline raised is the one the case documents; a case
    failing at the baseline check, optimization or IR parsing fails for a raised
    one, as does a case whose limitation is one of `_NAMED_BY_THE_RUN`. Any other
    case failing elsewhere (the FQL run, the row comparison) is not checked:
    its limitation is a diagnosis, which the report marks. A `render_only` case
    names one of `_NEVER_RUN_LIMITATIONS`, the only reasons not to run its FQL."""
    limitation = case.expected_limitation
    expected = None if limitation is None else limitation.name
    stopped_by_transpiler = case.reaches in (
        Stage.PARSE_SQL,
        Stage.OPTIMIZE,
        Stage.PARSE_IR,
    )
    named_by_the_run = limitation in _NAMED_BY_THE_RUN
    if result.limitation is not None or stopped_by_transpiler or named_by_the_run:
        assert result.limitation == expected, case.id
    if case.render_only:
        message = f"{case.id}: {expected} is no reason not to run the FQL"
        assert limitation in _NEVER_RUN_LIMITATIONS, message
