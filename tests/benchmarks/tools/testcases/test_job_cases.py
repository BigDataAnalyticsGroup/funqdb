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

"""The JOB queries counted with `COUNT(*)`, which show a wrong number of rows, and
without their `MIN`, which show wrong values."""

import pytest

from benchmarks.datasets.registry import LiveDatasets
from benchmarks.tools.limitations import Limitation
from benchmarks.tools.pipeline.run import run_live_script
from benchmarks.tools.pipeline.stages import Stage
from tests.benchmarks.tools.framework.catalog_runner import assert_reaches
from tests.benchmarks.tools.testcases.case import Case
from tests.benchmarks.tools.testcases.job_cases import (
    JOB_ROW_NAME_COLLISIONS,
    job_cases,
    job_count_cases,
    job_row_cases,
    requires_job_data,
)

_JOB_COUNT_CASES = job_count_cases()
_JOB_ROW_CASES = job_row_cases()
_MOVIES_FROM = "FROM title AS t, aka_title AS at WHERE at.movie_id = t.id"
# a join on `movies` whose two outputs read columns of one name, as JOB 9a does
_MOVIES_MIN_SQL = f"SELECT MIN(at.title) AS aka, MIN(t.title) AS movie {_MOVIES_FROM}"
_MOVIES_ROW_SQL = f"SELECT at.title AS aka, t.title AS movie {_MOVIES_FROM}"


def test_job_count_cases_replaces_only_the_select_list() -> None:
    """Each count case is its JOB query from FROM on, counted, with its expectation."""
    for case, count_case in zip(job_cases(), _JOB_COUNT_CASES):  # pairs by position
        from_on = case.sql[case.sql.index("FROM") :]  # FROM and WHERE as written

        assert count_case.sql == f"SELECT COUNT(*)\n{from_on}"  # no MIN is left
        assert count_case.reaches == case.reaches  # the same stage as the MIN query
        assert count_case.expected_limitation == case.expected_limitation  # 33a-c
    assert len(_JOB_COUNT_CASES) == 113  # one count case per JOB query


@requires_job_data  # without .data_seeds nothing executes: skip, never pass unchecked
@pytest.mark.parametrize("case", [pytest.param(c, id=c.id) for c in _JOB_COUNT_CASES])
def test_job_count_cases_count_the_rows_duckdb_counts(
    case: Case, datasets: LiveDatasets
) -> None:
    """FQL counts the rows DuckDB counts, or stops at the stage the MIN query stops."""
    _assert_matches_unless_it_stops_early(
        case, datasets
    )  # 33a-c stop, the others match


def test_job_row_cases_removes_only_the_min_calls() -> None:
    """Each row case is its JOB query with every `MIN(column)` read as the column."""
    for case, row_case in zip(job_cases(), _JOB_ROW_CASES):  # pairs by position
        select_list, from_on = case.sql.split("FROM", 1)  # the SELECT list and the rest
        row_select_list, row_from_on = row_case.sql.split("FROM", 1)  # the same parts
        unwrapped = select_list.replace("min(", "").replace(") AS", " AS")  # by shape

        assert row_select_list == unwrapped  # each other character stays as written
        assert "min(" not in row_select_list.lower()  # every MIN is gone
        assert row_from_on == from_on  # FROM and WHERE stay as written
    assert len(_JOB_ROW_CASES) == 113  # one row case per JOB query


def test_job_row_cases_expects_the_collision_only_where_names_collide() -> None:
    """A colliding row case stops at FQL Rendering; any other keeps its MIN query's stage."""
    collision = (Stage.PARSE_IR, Limitation.PROJECTED_NAME_COLLISION)  # from 9a on
    for case, row_case in zip(job_cases(), _JOB_ROW_CASES):  # pairs by position
        unchanged = (case.reaches, case.expected_limitation)  # the MIN query's claim
        collides = row_case.id in JOB_ROW_NAME_COLLISIONS  # e.g. 9a: two `name`s
        expected = collision if collides else unchanged  # 33a-c collide first

        assert (row_case.reaches, row_case.expected_limitation) == expected  # by case
    assert len(JOB_ROW_NAME_COLLISIONS) == 29  # the variants project() collapses


def test_job_row_cases_keeps_each_column_and_its_name() -> None:
    """JOB 9a selects two `name` columns, which its row case keeps under their names."""
    row_case = next(c for c in _JOB_ROW_CASES if c.id == "9a.sql")  # two `name`s
    select_list = row_case.sql.split("FROM", 1)[0]  # the SELECT list only

    assert select_list == (
        "SELECT an.name AS alternative_name,\n"
        "       chn.name AS character_name,\n"
        "       t.title AS movie\n"
    )  # the JOB files write `min(`, so a case-sensitive match would keep it


@requires_job_data  # without .data_seeds nothing executes: skip, never pass unchecked
@pytest.mark.parametrize("case", [pytest.param(c, id=c.id) for c in _JOB_ROW_CASES])
def test_job_row_cases_read_the_rows_duckdb_reads(
    case: Case, datasets: LiveDatasets
) -> None:
    """FQL reads the rows DuckDB reads, or stops at the stage the case expects."""
    _assert_matches_unless_it_stops_early(
        case, datasets
    )  # the collisions and 33a-c stop


@requires_job_data  # without .data_seeds nothing executes: skip, never pass unchecked
@pytest.mark.parametrize("name", sorted(JOB_ROW_NAME_COLLISIONS))
def test_job_row_cases_stop_at_the_name_collision(
    name: str, datasets: LiveDatasets
) -> None:
    """A colliding row case stops for PROJECTED_NAME_COLLISION, not another reason."""
    case = next(c for c in _JOB_ROW_CASES if c.id == name)  # the row case of `name`

    _assert_stops_at_the_name_collision(case, datasets)  # at FQL Rendering


def test_assert_matches_unless_it_stops_early_fails_for_a_case_that_stops_before_its_stage(
    datasets: LiveDatasets,
) -> None:
    """A case that claims FQL Rendering and stops at the name collision fails the check."""
    case = Case("collision", _MOVIES_ROW_SQL, reaches=Stage.RENDER)  # one stage too far

    with pytest.raises(AssertionError, match="PROJECTED_NAME_COLLISION"):  # its error
        _assert_matches_unless_it_stops_early(case, datasets)  # RENDER is not reached


def test_assert_matches_unless_it_stops_early_fails_for_a_case_that_matches_too_early(
    datasets: LiveDatasets,
) -> None:
    """A case that claims to stop at FQL Rendering and matches fails the check."""
    case = Case("early", _MOVIES_MIN_SQL, reaches=Stage.RENDER)  # as JOB 33a claims

    with pytest.raises(AssertionError):  # a fixed limitation must not stay catalogued
        _assert_matches_unless_it_stops_early(case, datasets)  # it does match


def test_assert_matches_unless_it_stops_early_fails_for_a_case_that_stops_a_stage_later(
    datasets: LiveDatasets,
) -> None:
    """A case that claims to stop at FQL Rendering fails the check when its FQL runs
    and only the rows differ."""
    sql = "SELECT mc.note, COUNT(*) AS c FROM movie_companies AS mc GROUP BY mc.note"  # a NULL group
    case = Case("late", sql, reaches=Stage.RENDER)  # claims that EXECUTE fails

    with pytest.raises(AssertionError, match="EXECUTE should fail"):  # it passes
        _assert_matches_unless_it_stops_early(case, datasets)  # only MATCH fails


def test_assert_stops_at_the_name_collision_fails_for_a_case_that_renders(
    datasets: LiveDatasets,
) -> None:
    """A case that renders is no name collision."""
    case = Case("renders", _MOVIES_MIN_SQL)  # the two MIN outputs have their own names

    with pytest.raises(AssertionError):  # FQL Rendering passes
        _assert_stops_at_the_name_collision(case, datasets)  # so the check fails


def test_assert_matches_unless_it_stops_early_passes_for_a_match_and_for_a_name_collision(
    datasets: LiveDatasets,
) -> None:
    """On `movies`, in the shape of JOB 9a: the MIN query matches, its row form collides."""
    min_case = Case("min", _MOVIES_MIN_SQL)  # two MIN over columns named `title`
    row_case = Case(
        "rows",
        _MOVIES_ROW_SQL,
        reaches=Stage.PARSE_IR,
        expected_limitation=Limitation.PROJECTED_NAME_COLLISION,
    )  # as `job_row_cases` marks a colliding query

    _assert_matches_unless_it_stops_early(min_case, datasets)  # reaches MATCH
    _assert_matches_unless_it_stops_early(row_case, datasets)  # stops after PARSE_IR
    _assert_stops_at_the_name_collision(row_case, datasets)  # and for this reason


def _assert_matches_unless_it_stops_early(case: Case, datasets: LiveDatasets) -> None:
    """`case` passes each stage up to the one it reaches and fails the next one, so
    it matches DuckDB exactly when that stage is MATCH (the rule of `run_case`)."""
    result = run_live_script(
        datasets, case.dataset, case.sql, case.config
    )  # SQL and FQL on the dataset of the case

    assert_reaches(case, result)  # as far as it claims, and no further


def _assert_stops_at_the_name_collision(case: Case, datasets: LiveDatasets) -> None:
    """`case` fails at FQL Rendering with PROJECTED_NAME_COLLISION."""
    result = run_live_script(
        datasets, case.dataset, case.sql, case.config
    )  # stops at FQL Rendering

    assert result.statuses[Stage.RENDER] is not True  # FQL Rendering fails
    assert Limitation.PROJECTED_NAME_COLLISION.name in str(result.error)  # and why
