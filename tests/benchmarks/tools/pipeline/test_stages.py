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

"""The pipeline's stages."""

from benchmarks.tools.pipeline.stages import Stage


def test_stage_is_data_gated_for_execute_and_match_only() -> None:
    """Only a dataset with data runs the FQL and compares the results."""
    gated = [stage for stage in Stage if stage.is_data_gated]  # the gated ones

    assert gated == [Stage.EXECUTE, Stage.MATCH]  # the transpiler stages are not
