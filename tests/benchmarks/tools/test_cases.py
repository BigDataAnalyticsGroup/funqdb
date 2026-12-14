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

"""Checks the contract of every case in the three catalogs."""

import pytest
import sqlglot

from benchmarks.datasets.registry import DATASETS
from benchmarks.job.job_queries import job_query_files
from benchmarks.tools.pipeline.stages import Stage
from tests.benchmarks.tools.testcases.case import Case
from tests.benchmarks.tools.testcases.feature_cases import FEATURE_CASES
from tests.benchmarks.tools.testcases.job_cases import (
    JOB_RESULTS,
    job_cases,
    requires_job_data,
)
from tests.benchmarks.tools.testcases.tpch_cases import tpch_cases

_FEATURE_AND_TPCH_CASES = FEATURE_CASES + tpch_cases()
_JOB_CASES = job_cases()

# A JOB case's failing stage can be judged only where the JOB data exists (see
# `Case.is_limitation`), so without it those cases are skipped, not failed.
_EVERY_CASE = [
    *(pytest.param(case, id=case.id) for case in _FEATURE_AND_TPCH_CASES),
    *(pytest.param(case, id=case.id, marks=requires_job_data) for case in _JOB_CASES),
]


def test_case_ids_are_unique_across_every_catalog() -> None:
    """A duplicate id would shadow a case."""
    ids = [case.id for case in _FEATURE_AND_TPCH_CASES + _JOB_CASES]  # all three

    assert len(ids) == len(set(ids))  # all distinct


@pytest.mark.parametrize("case", _EVERY_CASE)  # all three catalogs, one contract
def test_case_expected_limitation_is_set_exactly_for_limitations(case: Case) -> None:
    """A case names a limitation exactly when it stops before its last checked stage."""
    documented = case.expected_limitation is not None  # a named limitation

    assert documented == case.is_limitation(), case.id  # exactly for the limitations


@pytest.mark.parametrize("case", _EVERY_CASE)
def test_case_reaches_past_render_only_on_a_dataset_with_data(case: Case) -> None:
    """A case without data, or a `render_only` one, cannot claim EXECUTE or MATCH,
    as nothing checks them."""
    has_data = DATASETS[case.dataset].has_data  # only then can EXECUTE/MATCH run
    is_run = has_data and not case.render_only  # and only then are they run

    assert is_run or case.reaches <= Stage.RENDER, case.id  # no unchecked claim


@pytest.mark.parametrize("case", _EVERY_CASE)
def test_case_expected_fql_before_render_is_pinned_by_a_script(case: Case) -> None:
    """A script can pin the FQL of the statements before the failing one."""
    pinned = case.expected_fql is not None and case.reaches < Stage.RENDER  # FQL pinned
    is_script = len(sqlglot.parse(case.sql)) > 1  # more than one statement

    assert is_script or not pinned, case.id  # else the FQL must be reachable


def test_job_cases_gives_one_case_per_query_file_and_no_stale_outcome() -> None:
    """Each query file is a case, and each early stop in `JOB_RESULTS` names a file."""
    corpus = [query.name for query in job_query_files()]  # benchmarks/job/queries
    stops_early = {
        case.id for case in _JOB_CASES if case.reaches is not Stage.MATCH
    }  # the cases expected to stop before MATCH

    assert [case.id for case in _JOB_CASES] == corpus  # one case per file, in order
    assert stops_early == set(JOB_RESULTS)  # a stale entry would name no case
    assert len(JOB_RESULTS) == 3  # 33a-c; every other query defaults to MATCH
