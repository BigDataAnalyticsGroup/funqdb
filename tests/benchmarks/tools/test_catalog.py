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

"""Runs every catalog case through the SQL-to-FQL pipeline."""

import itertools

import pytest

from benchmarks.datasets.registry import DATASETS, LiveDatasets
from benchmarks.tools.pipeline.run import run_live_script
from benchmarks.tools.pipeline.stages import Stage
from benchmarks.tools.render.config import Config
from tests.benchmarks.tools.framework.catalog_runner import run_case
from tests.benchmarks.tools.framework.forward_report import forward_report_definition
from tests.benchmarks.tools.framework.report_writer import (
    RecordedReport,
    report_fixture,
)
from tests.benchmarks.tools.testcases.case import Case
from tests.benchmarks.tools.testcases.feature_cases import FEATURE_CASES
from tests.benchmarks.tools.testcases.job_cases import job_cases, requires_job_data
from tests.benchmarks.tools.testcases.tpch_cases import TPCH_SLOW_QUERIES, tpch_cases


def _every_config() -> list[Config]:
    """One `Config` per combination of style values."""
    options = Config.possible_styles()
    values = options.values()
    combinations = itertools.product(*values)
    settings = [dict(zip(options, combination)) for combination in combinations]
    return [Config.from_settings(setting) for setting in settings]


_JOB_CASES = job_cases()
_TPCH_CASES = tpch_cases()
_EVERY_CONFIG = _every_config()
# one parameter per TPC-H query; a query of `TPCH_SLOW_QUERIES` is marked slow
_TPCH_PARAMETERS = [
    pytest.param(
        case,
        id=case.id,
        marks=[pytest.mark.slow] if case.id in TPCH_SLOW_QUERIES else [],
    )
    for case in _TPCH_CASES
]
# the data-backed cases that reach MATCH under the default style
_STYLE_INVARIANT_CASES = [
    case
    for case in FEATURE_CASES
    if case.config == Config()
    and case.reaches == Stage.MATCH
    and DATASETS[case.dataset].has_data
]
# a join and a grouped aggregate with a predicate, so each style option changes their FQL
_STYLE_SAMPLE_CASES = [
    case
    for case in _STYLE_INVARIANT_CASES
    if case.id in ("join.predicate_on_joined", "having.on_aggregate")
]

_SQL_FEATURES_REPORT = forward_report_definition("SQL-Features")
_JOB_REPORT = forward_report_definition("Join-Order-Benchmark")
_TPCH_REPORT = forward_report_definition("TPC-H")

sql_features_report = report_fixture(_SQL_FEATURES_REPORT, FEATURE_CASES)
job_report = report_fixture(_JOB_REPORT, _JOB_CASES)
tpch_report = report_fixture(_TPCH_REPORT, _TPCH_CASES)


@pytest.mark.parametrize("case", [pytest.param(c, id=c.id) for c in FEATURE_CASES])
def test_transpilation(
    case: Case, datasets: LiveDatasets, sql_features_report: RecordedReport
) -> None:
    """Every case runs through the pipeline as far as its dataset carries data,
    failing at exactly its documented stage where it is a limitation."""
    run_case(case, datasets, sql_features_report)  # asserts its stage and limitation


@requires_job_data  # without .data_seeds nothing executes: skip, never pass unchecked
@pytest.mark.parametrize("case", [pytest.param(c, id=c.id) for c in _JOB_CASES])
def test_job(case: Case, datasets: LiveDatasets, job_report: RecordedReport) -> None:
    """Each Join Order Benchmark query run through the transpiler."""
    run_case(case, datasets, job_report)  # asserts its stage and limitation


@pytest.mark.parametrize("case", _TPCH_PARAMETERS)  # Q2, Q11 and Q22 only with -m slow
def test_tpch(case: Case, datasets: LiveDatasets, tpch_report: RecordedReport) -> None:
    """Each TPC-H query run through the transpiler; the default run leaves out
    the queries of `TPCH_SLOW_QUERIES`."""
    run_case(case, datasets, tpch_report)  # asserts its stage and limitation


def test_style_combinations_fail_for_a_case_that_does_not_match(
    datasets: LiveDatasets,
) -> None:
    """The style check fails for a case whose FQL rows differ from DuckDB's rows."""
    sql = "SELECT mc.note, COUNT(*) AS c FROM movie_companies AS mc GROUP BY mc.note"  # a NULL group
    case = Case("null_group", sql)  # FQL has no group for the rows without a note

    with pytest.raises(AssertionError, match="stopped matching"):  # names the style
        _assert_every_style_matches(case, datasets)  # fails at the first style


@pytest.mark.parametrize(
    "case", [pytest.param(case, id=case.id) for case in _STYLE_SAMPLE_CASES]
)
def test_style_combinations_change_only_the_rendering_of_a_sample(
    case: Case, datasets: LiveDatasets
) -> None:
    """The style check of the slow sweep, on two cases, so each run executes it."""
    _assert_every_style_matches(case, datasets)  # 48 styles, about 0.5 s per case


def test_style_sample_holds_both_of_its_cases() -> None:
    """A renamed case would shrink the sample without a failure."""
    sample_ids = [case.id for case in _STYLE_SAMPLE_CASES]  # the ids found

    assert sample_ids == ["join.predicate_on_joined", "having.on_aggregate"]  # both


@pytest.mark.slow  # about 2 h for every style combination: opt in with -m slow
@pytest.mark.parametrize(
    "case", [pytest.param(case, id=case.id) for case in _STYLE_INVARIANT_CASES]
)
def test_style_combinations_change_only_the_rendering(
    case: Case, datasets: LiveDatasets
) -> None:
    """Every rendering style of the case still matches DuckDB."""
    _assert_every_style_matches(case, datasets)  # one run per style combination


def _assert_every_style_matches(case: Case, datasets: LiveDatasets) -> None:
    """`case` matches DuckDB in each style of `_EVERY_CONFIG`."""
    for config in _EVERY_CONFIG:  # one run per combination; a write is discarded
        result = run_live_script(datasets, case.dataset, case.sql, config)  # one style

        message = f"{config.settings} stopped matching: {result.error} in {result.fql}"  # names the style
        matched = result.statuses[Stage.MATCH]  # the DuckDB comparison's verdict
        assert matched is True, message  # the style changed no result
