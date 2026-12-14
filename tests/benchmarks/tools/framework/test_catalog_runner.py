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

"""`run_case`: the contract of a catalog case, and what its report case records."""

from typing import NoReturn

import duckdb
import pytest

from benchmarks.datasets import DatasetDefinition
from benchmarks.datasets.query_result import ReferenceValue
from benchmarks.datasets.registry import LiveDatasets
from benchmarks.tools.limitations import Limitation
from benchmarks.tools.pipeline.stages import Stage
from tests.benchmarks.tools.framework.catalog_runner import run_case
from tests.benchmarks.tools.framework.forward_report import forward_report_definition
from tests.benchmarks.tools.framework.report_writer import RecordedReport
from tests.benchmarks.tools.testcases.case import Case

_DEFINITION = forward_report_definition("Runner")  # the forward report shape
# two outputs that read columns named `title`: the pipeline raises a limitation
_COLLISION_SQL = (
    "SELECT at.title AS aka, t.title AS movie "
    "FROM title AS t, aka_title AS at WHERE at.movie_id = t.id"
)
# a NULL group: the FQL runs, and its rows differ from DuckDB's rows
_NULL_GROUP_SQL = (
    "SELECT mc.note, COUNT(*) AS c FROM movie_companies AS mc GROUP BY mc.note"
)


def _no_extension() -> duckdb.DuckDBPyConnection:
    """A connection builder that fails as DuckDB does when it cannot download an extension."""
    raise duckdb.HTTPException("cannot download the extension")


def _datasets_without_tpch_extension() -> LiveDatasets:
    """Open datasets whose `tpch` cannot be opened, as offline without the extension."""
    definition = DatasetDefinition(name="tpch", build_connection=_no_extension)
    return LiveDatasets({"tpch": definition})


def test_run_case_fails_for_a_case_that_names_another_limitation_than_raised(
    datasets: LiveDatasets,
) -> None:
    """The pipeline raises PROJECTED_NAME_COLLISION, so another label is wrong."""
    case = Case(
        "wrong_label",
        _COLLISION_SQL,
        reaches=Stage.PARSE_IR,
        expected_limitation=Limitation.ALIASED_RELATION,
    )  # the right stage, the wrong limitation
    report = RecordedReport(_DEFINITION)  # collects the report case

    with pytest.raises(AssertionError, match="wrong_label"):  # names the case
        run_case(case, datasets, report)  # compares the raised limitation

    limitation = report.cases[0].limitation  # the wrong label, as the report shows it
    assert limitation.name == "ALIASED_RELATION"  # the label of the case
    assert limitation.checked is False  # the run raised another one, so not confirmed


def test_run_case_fails_for_a_case_that_stops_before_the_stage_it_claims(
    datasets: LiveDatasets,
) -> None:
    """A case that claims MATCH and stops at FQL Rendering breaks its contract."""
    case = Case("stops", _COLLISION_SQL)  # reaches MATCH by default
    report = RecordedReport(_DEFINITION)  # collects the report case

    with pytest.raises(AssertionError, match="RENDER should pass"):  # the first gap
        run_case(case, datasets, report)  # RENDER fails

    assert [recorded.id for recorded in report.cases] == ["stops"]  # still recorded


def test_run_case_records_no_limitation_for_a_matching_case(
    datasets: LiveDatasets,
) -> None:
    """A case that reaches MATCH documents no gap."""
    case = Case("match", "SELECT t.title FROM title AS t")  # one plain column
    report = RecordedReport(_DEFINITION)  # collects the report case

    run_case(case, datasets, report)  # passes each stage

    recorded = report.cases[0]  # the one case of this run
    assert recorded.passed  # each stage passed without an error
    assert recorded.limitation is None  # nothing to mark as checked or not


def test_run_case_records_a_raised_limitation_as_checked(
    datasets: LiveDatasets,
) -> None:
    """The run compares a limitation the pipeline raises with the expected one."""
    case = Case(
        "raised",
        _COLLISION_SQL,
        reaches=Stage.PARSE_IR,
        expected_limitation=Limitation.PROJECTED_NAME_COLLISION,
    )  # stops at FQL Rendering, for this limitation
    report = RecordedReport(_DEFINITION)  # collects the report case

    run_case(case, datasets, report)  # the raised limitation is the expected one

    limitation = report.cases[0].limitation  # as the report shows it
    assert limitation.name == "PROJECTED_NAME_COLLISION"  # the expected limitation
    assert limitation.checked is True  # the run compared it


def test_run_case_records_a_limitation_the_pipeline_did_not_raise_as_unchecked(
    datasets: LiveDatasets,
) -> None:
    """A row mismatch names no limitation, so the label of the case is a diagnosis."""
    case = Case(
        "diagnosis",
        _NULL_GROUP_SQL,
        reaches=Stage.EXECUTE,
        expected_limitation=Limitation.NULL_IN_GROUPING,
    )  # the FQL runs, the rows differ
    report = RecordedReport(_DEFINITION)  # collects the report case

    run_case(case, datasets, report)  # passes: nothing compares the limitation

    limitation = report.cases[0].limitation  # as the report shows it
    assert limitation.name == "NULL_IN_GROUPING"  # the label of the case
    assert limitation.checked is False  # the report marks it as a diagnosis


def test_run_case_fails_for_a_limitation_whose_next_stage_was_not_measured(
    datasets: LiveDatasets,
) -> None:
    """A write alone gives no rows, so its MATCH is not measured: nothing fails,
    and the case documents no limitation."""
    case = Case(
        "write_only",
        "UPDATE keyword SET keyword = 'noir' WHERE id = 1",
        reaches=Stage.EXECUTE,
        expected_limitation=Limitation.NULL_IN_GROUPING,
    )  # the write runs; MATCH stays None, which is no failure
    report = RecordedReport(_DEFINITION)  # collects the report case

    with pytest.raises(AssertionError, match="MATCH should fail"):  # None is no fail
        run_case(case, datasets, report)  # EXECUTE passes, MATCH is not measured


def test_run_case_fails_for_a_render_only_case_whose_limitation_explains_no_skipped_run(
    datasets: LiveDatasets,
) -> None:
    """A `render_only` case is never run, so its limitation has to say why."""
    case = Case(
        "never_run",
        "SELECT t.title FROM title AS t",
        reaches=Stage.RENDER,
        expected_limitation=Limitation.NULL_IN_GROUPING,
        render_only=True,
    )  # a query that would run and match, under a label about groups
    report = RecordedReport(_DEFINITION)  # collects the report case

    with pytest.raises(AssertionError, match="never_run"):  # names the case
        run_case(case, datasets, report)  # NULL_IN_GROUPING keeps no query from running


def test_run_case_passes_a_render_only_case_whose_limitation_keeps_it_from_running(
    datasets: LiveDatasets,
) -> None:
    """SUBQUERY_PER_ROW says the FQL is too slow to run, so nothing after RENDER is checked."""
    case = Case(
        "too_slow",
        "SELECT t.title FROM title AS t",
        reaches=Stage.RENDER,
        expected_limitation=Limitation.SUBQUERY_PER_ROW,
        render_only=True,
    )  # stands in for a query that takes too long
    report = RecordedReport(_DEFINITION)  # collects the report case

    run_case(case, datasets, report)  # passes: rendered, and never run

    recorded = report.cases[0]  # the one case of this run
    assert recorded.statuses["execute"] is None  # the FQL was not run
    assert recorded.limitation.checked is False  # the report marks it as a diagnosis
    assert (
        recorded.error == "Not run: the case is render-only."
    )  # says why no stage failed
    assert not recorded.passed  # so the report does not count a limitation as passed


def test_run_case_skips_a_case_whose_dataset_needs_an_unavailable_extension(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Outside CI, a `tpch` case is skipped where DuckDB cannot get the extension."""
    monkeypatch.delenv("CI", raising=False)  # as on a developer's machine
    datasets = _datasets_without_tpch_extension()  # opening `tpch` raises
    case = Case("offline", "SELECT n.n_name FROM nation AS n", dataset="tpch")  # any
    report = RecordedReport(_DEFINITION)  # collects the report case

    with pytest.raises(pytest.skip.Exception, match="unavailable"):  # skipped
        run_case(case, datasets, report)  # the dataset cannot be opened

    assert report.cases == []  # a skipped case is not in the report


def test_run_case_fails_in_CI_for_a_dataset_that_needs_an_unavailable_extension(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """In CI the case fails instead, so a CI run never loses the `tpch` cases unnoticed."""
    monkeypatch.setenv("CI", "true")  # GitLab sets CI in each job
    datasets = _datasets_without_tpch_extension()  # opening `tpch` raises
    case = Case("offline", "SELECT n.n_name FROM nation AS n", dataset="tpch")  # any
    report = RecordedReport(_DEFINITION)  # collects the report case

    try:  # a skip escapes pytest.raises below
        with pytest.raises(pytest.fail.Exception, match="unavailable"):  # a failure
            run_case(case, datasets, report)  # the dataset cannot be opened
    except pytest.skip.Exception:  # a skip is no failure: raises() lets it pass
        pytest.fail("in CI, the unavailable extension became a skip")  # so fail here


def test_run_case_fails_for_a_render_only_case_that_claims_a_stage_after_rendering(
    datasets: LiveDatasets,
) -> None:
    """A `render_only` case is never executed, so it cannot claim that EXECUTE passes."""
    case = Case(
        "vacuous_render_only",
        "SELECT t.production_year + 1 AS yr FROM title t",
        reaches=Stage.EXECUTE,
        expected_limitation=Limitation.SUBQUERY_PER_ROW,
        render_only=True,
    )  # claims a stage that `render_only` leaves out
    report = RecordedReport(_DEFINITION)  # collects the report case

    with pytest.raises(AssertionError, match="EXECUTE is never run"):  # the claim
        run_case(case, datasets, report)  # EXECUTE stays None, which is no pass


def test_run_case_fails_for_a_case_without_data_that_claims_a_stage_after_rendering(
    datasets: LiveDatasets,
) -> None:
    """`no_tables` holds no data, so a case on it cannot claim that its rows match."""
    case = Case(
        "vacuous_no_data", "SELECT * FROM orders", dataset="no_tables"
    )  # reaches MATCH by default
    report = RecordedReport(_DEFINITION)  # collects the report case

    with pytest.raises(AssertionError, match="MATCH is never run"):  # the claim
        run_case(case, datasets, report)  # nothing is executed or compared


def _raise_reference_value(fql: str, dbf_name: str) -> NoReturn:
    """An `execute_fql` whose result holds a reference in the attribute `kind_id`."""
    raise ReferenceValue("kind_id")


def test_run_case_fails_for_a_limitation_the_run_names_but_did_not_raise(
    datasets: LiveDatasets,
) -> None:
    """The pipeline names REFERENCE_NOT_ROW_COMPARABLE itself, so a case that
    fails for another reason does not document it."""
    case = Case(
        "plain_mismatch",
        _NULL_GROUP_SQL,
        reaches=Stage.EXECUTE,
        expected_limitation=Limitation.REFERENCE_NOT_ROW_COMPARABLE,
    )  # the rows differ, but no result attribute holds a reference
    report = RecordedReport(_DEFINITION)  # collects the report case

    with pytest.raises(AssertionError, match="plain_mismatch"):  # names the case
        run_case(case, datasets, report)  # the pipeline raised no limitation


def test_run_case_records_a_limitation_the_run_names_as_checked(
    datasets: LiveDatasets, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A result that holds a reference raises the limitation, which the run compares."""
    movies = datasets.get("movies")  # the dataset the case runs on
    monkeypatch.setattr(
        movies, "execute_fql", _raise_reference_value
    )  # a result column holds a tuple
    case = Case(
        "reference",
        "SELECT t.title FROM title AS t",
        reaches=Stage.EXECUTE,
        expected_limitation=Limitation.REFERENCE_NOT_ROW_COMPARABLE,
    )  # the FQL runs; its rows cannot be compared
    report = RecordedReport(_DEFINITION)  # collects the report case

    run_case(case, datasets, report)  # the raised limitation is the expected one

    assert report.cases[0].limitation.checked is True  # the run compared it
