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

"""`Case`, the contract of one catalog case."""

from benchmarks.tools.pipeline.stages import Stage
from tests.benchmarks.tools.testcases.case import Case


def test_case_is_limitation_is_false_for_a_case_reaching_the_last_checked_stage() -> (
    None
):
    """`special_names` has data, so MATCH is the last stage checked there."""
    sql = "SELECT 1"  # any statement: only the stage and dataset matter here
    dataset = "special_names"  # a dataset with data
    case = Case("match", sql, Stage.MATCH, dataset=dataset)  # the case under test

    assert not case.is_limitation()  # it reaches MATCH


def test_case_is_limitation_is_true_for_a_case_stopping_early_on_a_dataset_with_data() -> (
    None
):
    """`special_names` has data, so stopping at EXECUTE is a documented limitation."""
    sql = "SELECT 1"  # any statement: only the stage and dataset matter here
    dataset = "special_names"  # a dataset with data
    case = Case("stop", sql, Stage.EXECUTE, dataset=dataset)  # the case under test

    assert case.is_limitation()  # MATCH was reachable and is not reached


def test_case_is_limitation_is_false_for_render_on_a_dataset_without_data() -> None:
    """`no_tables` has no data, so RENDER is as far as a case there is checked."""
    case = Case("pin", "SELECT 1", reaches=Stage.RENDER, dataset="no_tables")  # no data

    assert not case.is_limitation()  # nothing past RENDER is measured
