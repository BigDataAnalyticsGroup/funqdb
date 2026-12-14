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

"""The pipeline's stages and their report columns."""

from benchmarks.tools.pipeline.stages import FORWARD_STAGE_COLUMNS, Stage


def test_stage_is_data_gated_for_execute_and_match_only() -> None:
    """Only a dataset with data runs the FQL and compares the results."""
    gated = [stage for stage in Stage if stage.is_data_gated]  # the gated ones

    assert gated == [Stage.EXECUTE, Stage.MATCH]  # the transpiler stages are not


def test_forward_stage_columns_name_every_stage_once() -> None:
    """A report shows one column per stage, in stage order, with distinct keys and labels."""
    columns = list(FORWARD_STAGE_COLUMNS.values())  # in insertion order
    keys = {column.key for column in columns}  # the keys a report records under
    labels = {column.label for column in columns}  # the headers a page shows

    assert list(FORWARD_STAGE_COLUMNS) == list(Stage)  # every stage, in order
    assert len(keys) == len(Stage)  # no two stages share a key
    assert len(labels) == len(Stage)  # nor a label
