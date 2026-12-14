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

"""The transpiler pipeline's stages, and the status column a report shows for each."""

from enum import IntEnum

from benchmarks.tools.shared.stage_column import StageColumn


class Stage(IntEnum):
    """The pipeline's stages, in the order a statement passes them."""

    PARSE_SQL = 1
    OPTIMIZE = 2
    PARSE_IR = 3
    RENDER = 4
    EXECUTE = 5
    MATCH = 6

    @property
    def is_data_gated(self) -> bool:
        """Whether only a dataset with data runs this stage."""
        return self >= Stage.EXECUTE


FORWARD_STAGE_COLUMNS: dict[Stage, StageColumn] = {
    Stage.PARSE_SQL: StageColumn("parse_sql", "SQL Parsing"),
    Stage.OPTIMIZE: StageColumn("optimize", "SQL Optimization"),
    Stage.PARSE_IR: StageColumn("parse_ir", "IR Parsing"),
    Stage.RENDER: StageColumn("render", "FQL Rendering"),
    Stage.EXECUTE: StageColumn("execute", "FQL Execution"),
    Stage.MATCH: StageColumn("match", "Result Match"),
}
