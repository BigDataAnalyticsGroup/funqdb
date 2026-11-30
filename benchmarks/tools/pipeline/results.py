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

"""The status and the output of each stage, for one statement and for one script."""

from dataclasses import dataclass, field

from benchmarks.tools.pipeline.stages import Stage


@dataclass(kw_only=True)
class StatementResult:
    """One statement's status and output per stage; a data-gated stage (EXECUTE,
    MATCH) not reached and an output not produced are ``None``."""

    sql: str
    statuses: dict[Stage, bool | None] = field(
        default_factory=lambda: _statuses_before_any_stage()
    )
    optimized_sql: str | None = None
    fql: str | None = None
    sql_result: str | None = None
    fql_result: str | None = None
    error: str | None = None
    # the failure with its causes, where `error` has only its message
    traceback: str | None = None
    limitation: str | None = None
    # why MATCH stayed None although both sides ran
    not_compared: str | None = None
    mutates: bool = False


@dataclass(kw_only=True)
class ScriptResult:
    """A script as given and the results of its statements up to the first
    failing one; each output joins the statements' outputs in script order,
    ``None`` when no statement produced one."""

    sql: str
    statements: list[StatementResult]
    # sqlglot could not read the script, so no statement ran
    parse_error: str | None = None

    @property
    def statuses(self) -> dict[Stage, bool | None]:
        """The script's status of each stage."""
        return {stage: self._weakest_status(stage) for stage in Stage}

    @property
    def optimized_sql(self) -> str | None:
        """The optimized SQL, its statements separated by `;`."""
        outputs = [statement.optimized_sql for statement in self.statements]
        return _joined(outputs, ";\n")

    @property
    def fql(self) -> str | None:
        """The FQL, one line per statement."""
        outputs = [statement.fql for statement in self.statements]
        return _joined(outputs, "\n")

    @property
    def sql_result(self) -> str | None:
        """The DuckDB rows of the queries."""
        outputs = [statement.sql_result for statement in self.statements]
        return _joined(outputs, "\n")

    @property
    def fql_result(self) -> str | None:
        """The FQL rows of the queries."""
        outputs = [statement.fql_result for statement in self.statements]
        return _joined(outputs, "\n")

    @property
    def error(self) -> str | None:
        """Why the script stopped: the parse error or the failing statement's error."""
        errors = [statement.error for statement in self.statements]
        return _joined([self.parse_error, *errors], "\n")

    @property
    def traceback(self) -> str | None:
        """The traceback of the failing statement."""
        tracebacks = [statement.traceback for statement in self.statements]
        return _joined(tracebacks, "\n")

    @property
    def limitation(self) -> str | None:
        """The limitation the failing statement names."""
        limitations = [statement.limitation for statement in self.statements]
        return _joined(limitations, "\n")

    @property
    def mutates(self) -> bool:
        """Whether a statement may have changed the dataset."""
        return any(statement.mutates for statement in self.statements)

    def _weakest_status(self, stage: Stage) -> bool | None:
        """`False` beats `None` beats `True` over the statements that failed or measured `stage`."""
        # a passed write or an uncompared query has MATCH None and no error, so it does not count
        if not self.statements:
            return self.parse_error is None if stage is Stage.PARSE_SQL else None

        measured = [
            statement.statuses[stage]
            for statement in self.statements
            if statement.error is not None or statement.statuses[stage] is not None
        ]
        if False in measured:
            return False
        if not measured or None in measured:
            return None
        return True


def _statuses_before_any_stage() -> dict[Stage, bool | None]:
    """Every stage failed, except the data-gated ones, which are not measured."""
    return {stage: None if stage.is_data_gated else False for stage in Stage}


def _joined(outputs: list[str | None], separator: str) -> str | None:
    """The `outputs` that exist, joined by `separator`; ``None`` when none does."""
    present = [output for output in outputs if output is not None]
    return separator.join(present) if present else None
