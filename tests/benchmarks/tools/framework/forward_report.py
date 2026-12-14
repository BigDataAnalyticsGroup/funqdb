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

"""The forward report's definition and a minimal passing case for it."""

from benchmarks.tools.pipeline.stages import FORWARD_STAGE_COLUMNS
from benchmarks.tools.report import (
    CodeBlockDefinition,
    CodeLanguage,
    ReportCase,
    ReportDefinition,
)

# The key of the forward report's one intermediate.
OPTIMIZED_SQL = "optimized_sql"


def forward_report_definition(name: str) -> ReportDefinition:
    """The forward report `name`: the pipeline's stages, Input SQL, Optimized SQL and FQL."""
    input_block = CodeBlockDefinition("Input SQL", CodeLanguage.SQL)
    output_block = CodeBlockDefinition("FQL", CodeLanguage.PYTHON)
    optimized_block = CodeBlockDefinition("Optimized SQL", CodeLanguage.SQL)
    stage_columns = list(FORWARD_STAGE_COLUMNS.values())
    return ReportDefinition(
        name,
        stage_columns,
        input_block,
        output_block,
        {OPTIMIZED_SQL: optimized_block},
    )


def passed_case(
    definition: ReportDefinition, case_id: str, output: str = ""
) -> ReportCase:
    """A minimal case of `definition`: every stage passed, the other code blocks empty."""
    case = definition.create_empty_case(case_id)
    case.statuses = {stage.key: True for stage in definition.stages}
    case.output = output
    return case
