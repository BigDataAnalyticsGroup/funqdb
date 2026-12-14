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

"""The TPC-H cases and their expected outcomes."""

import os

import duckdb

from benchmarks.tools.limitations import Limitation
from benchmarks.tools.pipeline.stages import Stage
from tests.benchmarks.tools.testcases.case import Case, ExpectedOutcome

# render-only: a query that does not finish within 5 minutes (measured 2026-12-06,
# Q18 and Q20 2026-12-11)
_TOO_SLOW = ExpectedOutcome(Stage.RENDER, Limitation.SUBQUERY_PER_ROW, render_only=True)

TPCH_RESULTS: dict[str, ExpectedOutcome] = {
    "Q1": ExpectedOutcome(),
    "Q2": ExpectedOutcome(),
    "Q3": ExpectedOutcome(),
    "Q4": _TOO_SLOW,
    "Q5": ExpectedOutcome(),
    "Q6": ExpectedOutcome(),
    "Q7": ExpectedOutcome(),
    "Q8": ExpectedOutcome(Stage.RENDER, Limitation.PROJECT_DROPS_COMPUTED_SOURCE),
    "Q9": ExpectedOutcome(Stage.RENDER, Limitation.JOIN_ROWS_READ_ONLY),
    "Q10": ExpectedOutcome(),
    "Q11": ExpectedOutcome(),
    "Q12": ExpectedOutcome(),
    "Q13": ExpectedOutcome(Stage.PARSE_SQL, Limitation.ALIAS_COLUMN_LIST),
    "Q14": ExpectedOutcome(),
    "Q15": ExpectedOutcome(Stage.OPTIMIZE, Limitation.CTE_NOT_INLINABLE),
    "Q16": ExpectedOutcome(),
    "Q17": _TOO_SLOW,
    "Q18": _TOO_SLOW,
    "Q19": ExpectedOutcome(),
    "Q20": _TOO_SLOW,
    "Q21": _TOO_SLOW,
    "Q22": ExpectedOutcome(),
}

# the queries that run for more than 10 seconds (Q2 about 2 minutes, Q22 and Q11
# about 15 seconds each, measured 2026-12-14; several times that under coverage,
# as in CI): the default test run leaves them out, `-m slow` runs them
TPCH_SLOW_QUERIES = {"Q2", "Q11", "Q22"}


def tpch_cases() -> list[Case]:
    """Every TPC-H query as a case, carrying the stage it is expected to reach.
    No case where DuckDB gives no queries (see `_tpch_queries`), so the TPC-H
    tests are skipped there."""
    queries = _tpch_queries()
    cases = []
    for query_id, outcome in TPCH_RESULTS.items():
        if query_id not in queries:
            continue

        case = Case(
            query_id,
            queries[query_id],
            reaches=outcome.reaches,
            expected_limitation=outcome.limitation,
            dataset="tpch",
            render_only=outcome.render_only,
        )
        cases.append(case)
    return cases


def _tpch_queries() -> dict[str, str]:
    """The 22 official TPC-H queries of DuckDB's tpch extension, by id (`Q1` … `Q22`).
    Empty where DuckDB cannot install or load the extension; in CI (environment
    variable `CI` set) that raises instead, so a CI run never loses the cases."""
    connection = duckdb.connect()
    try:
        # installed explicitly: a failed automatic install would raise a bare
        # duckdb.Error instead of an IOException
        connection.execute("INSTALL tpch")
        connection.execute("LOAD tpch")
        found = connection.execute("SELECT query_nr, query FROM tpch_queries()")
        rows = found.fetchall()
    except duckdb.IOException:  # includes duckdb.HTTPException
        if os.environ.get("CI"):
            raise
        return {}
    finally:
        connection.close()
    return {f"Q{number}": query for number, query in rows}
