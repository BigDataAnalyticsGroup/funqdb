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

"""The TPC-H cases with and without DuckDB's tpch extension."""

import os
from pathlib import Path

import duckdb
import pytest

from benchmarks.tools.limitations import Limitation
from benchmarks.tools.pipeline.stages import Stage
from tests.benchmarks.tools.testcases.tpch_cases import (
    TPCH_RESULTS,
    TPCH_SLOW_QUERIES,
    tpch_cases,
)


class _ConnectionWithoutExtension:
    """A DuckDB connection that cannot load the tpch extension."""

    def execute(self, sql: str) -> None:
        """Raises the error DuckDB raises when it cannot download an extension."""
        raise duckdb.HTTPException(f"cannot load the extension for: {sql}")

    def close(self) -> None:
        """Closes nothing."""


def _connect_without_extension() -> _ConnectionWithoutExtension:
    """A connection that cannot load the tpch extension."""
    return _ConnectionWithoutExtension()


def test_tpch_cases_raises_in_ci_where_duckdb_cannot_load_the_extension(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A CI run fails loudly, so it never loses the TPC-H cases."""
    monkeypatch.setattr(duckdb, "connect", _connect_without_extension)  # no extension
    monkeypatch.setenv("CI", "true")  # GitLab sets CI in each job

    with pytest.raises(duckdb.HTTPException):  # the load error is not swallowed
        tpch_cases()  # reads the queries from the connection above


def test_tpch_cases_is_empty_outside_ci_where_duckdb_cannot_load_the_extension(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Without the queries there is no case, so the TPC-H tests are skipped."""
    monkeypatch.setattr(duckdb, "connect", _connect_without_extension)  # no extension
    monkeypatch.delenv("CI", raising=False)  # a run on a developer machine

    cases = tpch_cases()  # no query is found for any expected outcome

    assert cases == []  # a case with a guessed SQL text would be wrong


def test_tpch_cases_is_empty_outside_ci_where_duckdb_cannot_download_the_extension(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """DuckDB really tries the download here: its automatic install would raise a
    bare `duckdb.Error`, which is no `IOException`."""
    offline = {
        "extension_directory": str(tmp_path),
        "custom_extension_repository": "http://127.0.0.1:9",
    }  # an empty extension folder and a repository that cannot be reached
    connect = duckdb.connect  # the real one, before it is replaced
    monkeypatch.setattr(duckdb, "connect", lambda: connect(config=offline))  # offline
    monkeypatch.delenv("CI", raising=False)  # a run on a developer machine

    cases = tpch_cases()  # the download fails

    assert cases == []  # no error at import, so the TPC-H tests are skipped


def test_tpch_cases_gives_one_case_per_query_with_its_expected_outcome() -> None:
    """Each of the 22 queries is a `tpch` case that carries its outcome."""
    cases = tpch_cases()  # needs DuckDB's tpch extension
    if not cases and not os.environ.get("CI"):  # no extension, as the test above
        pytest.skip("the DuckDB extension is unavailable")  # as open_or_skip does

    assert [case.id for case in cases] == list(TPCH_RESULTS)  # Q1 to Q22, in order
    for case in cases:  # each case against its entry in TPCH_RESULTS
        outcome = TPCH_RESULTS[case.id]  # the expected stage and limitation

        assert case.dataset == "tpch"  # the queries read the TPC-H tables
        assert case.reaches is outcome.reaches  # the stage of this query, not a default
        assert case.expected_limitation is outcome.limitation  # None where it matches
        assert case.render_only is outcome.render_only  # stated per query
    render_only = [case.id for case in cases if case.render_only]  # never executed
    per_row = [
        query_id
        for query_id, outcome in TPCH_RESULTS.items()
        if outcome.limitation is Limitation.SUBQUERY_PER_ROW
    ]  # the queries whose subquery per row is too slow to run
    assert (
        render_only == per_row == ["Q4", "Q17", "Q18", "Q20", "Q21"]
    )  # Q2 and Q22 run and match


def test_TPCH_SLOW_QUERIES_names_only_queries_that_are_executed() -> None:
    """A slow mark saves time only for a query whose FQL is run."""
    executed = {
        query_id
        for query_id, outcome in TPCH_RESULTS.items()
        if outcome.reaches > Stage.RENDER
    }  # the queries that get past FQL Rendering; the others stop within a second

    assert TPCH_SLOW_QUERIES <= executed  # a stale entry would name no executed query
