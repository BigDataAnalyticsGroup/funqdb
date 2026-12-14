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

"""The Join Order Benchmark cases and their expected outcomes."""

import re
from dataclasses import replace

import pytest

from benchmarks.datasets.registry import DATASETS
from benchmarks.job.job_queries import job_query_files
from benchmarks.tools.limitations import Limitation
from benchmarks.tools.pipeline.stages import Stage
from tests.benchmarks.tools.testcases.case import Case, ExpectedOutcome

# The JOB data is generated locally and never committed, so without it a JOB
# case could only be rendered, and its failing stages and MATCH claims go unchecked.
# the seeds: small enough to test on. Not every JOB query joins a row on them: a
# query that joins none (such as 5a) gives one row of None, the MIN over no row
JOB_TEST_DATASET = "job_seeds"
# a JOB query's SELECT list, up to the FROM of the one query block it has
_SELECT_LIST = re.compile(r"^SELECT\b.*?(?=^FROM\b)", re.DOTALL | re.MULTILINE)
# a MIN over one column, the only aggregate a JOB SELECT list has
_MIN_CALL = re.compile(r"\bMIN\(([^()]*)\)", re.IGNORECASE)
# without MIN, these select two columns whose paths end in the same name, which
# project() collapses; 33a-c collide before they reach ALIASED_RELATION
JOB_ROW_NAME_COLLISIONS = {
    "9a.sql",
    "9b.sql",
    "9c.sql",
    "9d.sql",
    "13a.sql",
    "15d.sql",
    "18a.sql",
    "18b.sql",
    "18c.sql",
    "24a.sql",
    "24b.sql",
    "25a.sql",
    "25b.sql",
    "25c.sql",
    "26a.sql",
    "29a.sql",
    "29b.sql",
    "29c.sql",
    "30a.sql",
    "30b.sql",
    "30c.sql",
    "31a.sql",
    "31b.sql",
    "31c.sql",
    "32a.sql",
    "32b.sql",
    "33a.sql",
    "33b.sql",
    "33c.sql",
}

requires_job_data = pytest.mark.skipif(
    not DATASETS[JOB_TEST_DATASET].has_data,
    reason="JOB data not generated: benchmarks/datasets/job/.data_seeds is "
    "missing (run the scripts in benchmarks/datasets/job/setup/).",
)

# the queries that stop early; each other query file is expected to reach MATCH
JOB_RESULTS: dict[str, ExpectedOutcome] = {
    "33a.sql": ExpectedOutcome(Stage.RENDER, Limitation.ALIASED_RELATION),
    "33b.sql": ExpectedOutcome(Stage.RENDER, Limitation.ALIASED_RELATION),
    "33c.sql": ExpectedOutcome(Stage.RENDER, Limitation.ALIASED_RELATION),
}


def job_cases() -> list[Case]:
    """Every Join Order Benchmark query as a case, in the order of `job_query_files`,
    each of them a join across several source tables, carrying the stage it is
    expected to reach."""
    cases = []
    for query_path in job_query_files():
        outcome = JOB_RESULTS.get(query_path.name, ExpectedOutcome())
        sql = query_path.read_text(encoding="utf-8")
        case = Case(
            query_path.name,
            sql,
            reaches=outcome.reaches,
            expected_limitation=outcome.limitation,
            dataset=JOB_TEST_DATASET,
        )
        cases.append(case)
    return cases


def job_count_cases() -> list[Case]:
    """Every case of `job_cases` with its SELECT list replaced by `COUNT(*)`, so a
    wrong number of joined rows shows, which a `MIN` hides."""
    cases = []
    for case in job_cases():
        count_sql = _SELECT_LIST.sub("SELECT COUNT(*)\n", case.sql, count=1)
        count_case = replace(case, sql=count_sql)
        cases.append(count_case)
    return cases


def job_row_cases() -> list[Case]:
    """Every case of `job_cases` with each `MIN(column)` of its SELECT list replaced
    by the column, so wrong values show, which a `MIN` hides; the cases in
    `JOB_ROW_NAME_COLLISIONS` stop at FQL Rendering."""
    cases = []
    for case in job_cases():
        select_list = _SELECT_LIST.search(case.sql).group()
        row_select_list = _MIN_CALL.sub(r"\1", select_list)
        row_sql = case.sql.replace(select_list, row_select_list, 1)
        row_case = replace(case, sql=row_sql)
        if case.id in JOB_ROW_NAME_COLLISIONS:
            row_case = replace(
                row_case,
                reaches=Stage.PARSE_IR,
                expected_limitation=Limitation.PROJECTED_NAME_COLLISION,
            )
        cases.append(row_case)
    return cases
