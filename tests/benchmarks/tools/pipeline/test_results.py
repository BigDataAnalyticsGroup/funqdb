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

"""The result of one statement and of one script."""

from benchmarks.tools.pipeline.results import ScriptResult, StatementResult
from benchmarks.tools.pipeline.stages import Stage


def _passed(sql: str, match: bool | None = True) -> StatementResult:
    """A statement that passed every stage, with MATCH as `match`."""
    result = StatementResult(sql=sql)  # every stage failed or unmeasured
    for stage in Stage:  # mark every stage passed
        result.statuses[stage] = True  # passed
    result.statuses[Stage.MATCH] = match  # None for a write
    return result


def test_StatementResult_statuses_start_failed_and_not_measured() -> None:
    """A new result has failed every stage; EXECUTE and MATCH are not measured."""
    statuses = StatementResult(sql="SELECT 1").statuses  # before any stage ran

    assert list(statuses) == list(Stage)  # one status per stage, in order
    assert statuses[Stage.RENDER] is False  # a transpiler stage failed
    assert statuses[Stage.EXECUTE] is None  # a data-gated stage not measured
    assert statuses[Stage.MATCH] is None  # the same for MATCH


def test_StatementResult_statuses_are_not_shared_between_results() -> None:
    """Each result owns its statuses, so one result's run leaves another alone."""
    first = StatementResult(sql="SELECT 1")  # one statement
    second = StatementResult(sql="SELECT 2")  # another

    first.statuses[Stage.PARSE_SQL] = True  # only the first parsed

    assert second.statuses[Stage.PARSE_SQL] is False  # the second is unchanged


def test_ScriptResult_statuses_of_an_unparsed_script_fail_only_parse_sql() -> None:
    """No statement ran, so no later stage is measured."""
    result = ScriptResult(
        sql="SELECT FROM", statements=[], parse_error="ParseError"
    )  # as `run_script` builds it for a script sqlglot refuses

    assert result.statuses[Stage.PARSE_SQL] is False  # sqlglot refused it
    assert result.statuses[Stage.OPTIMIZE] is None  # no statement reached it
    assert result.error == "ParseError"  # the parse error is the script's error


def test_ScriptResult_statuses_of_a_script_without_statements_pass_only_parse_sql() -> (
    None
):
    """An empty script parsed, but no stage after it ran."""
    result = ScriptResult(sql=";", statements=[])  # sqlglot found no statement

    assert result.statuses[Stage.PARSE_SQL] is True  # the text was read
    assert result.statuses[Stage.RENDER] is None  # nothing was rendered
    assert result.error is None  # nothing failed


def test_ScriptResult_statuses_are_none_after_a_statement_failed_before_them() -> None:
    """A statement that failed at PARSE_IR never reached EXECUTE or MATCH."""
    failed = StatementResult(sql="b", error="UnsupportedSql")  # a failed statement
    failed.statuses[Stage.PARSE_SQL] = True  # it parsed
    failed.statuses[Stage.OPTIMIZE] = True  # and was optimized, then PARSE_IR failed
    result = ScriptResult(sql="a; b", statements=[_passed("a"), failed])  # two

    assert result.statuses[Stage.PARSE_IR] is False  # the failed stage
    assert result.statuses[Stage.EXECUTE] is None  # not reached by the second
    assert result.statuses[Stage.MATCH] is None  # though the first matched


def test_ScriptResult_statuses_fail_a_stage_any_statement_failed() -> None:
    """False beats None and True."""
    failed = _passed("b", match=False)  # its rows differ
    failed.error = "ResultMismatch"  # and it says so
    result = ScriptResult(sql="a; b", statements=[_passed("a"), failed])  # two

    assert result.statuses[Stage.MATCH] is False  # the second's mismatch
    assert result.statuses[Stage.EXECUTE] is True  # both executed


def test_ScriptResult_statuses_prefer_False_to_None() -> None:
    """One statement failed a stage, another did not reach it: the stage failed."""
    unreached = StatementResult(sql="a", error="UnsupportedSql")  # MATCH None
    failed = _passed("b", match=False)  # its rows differ
    failed.error = "ResultMismatch"  # and it says so
    result = ScriptResult(sql="a; b", statements=[unreached, failed])  # both

    assert result.statuses[Stage.MATCH] is False  # False beats None


def test_ScriptResult_statuses_skip_a_passed_statement_that_was_not_compared() -> None:
    """A passed write's MATCH is None, which does not weaken the script."""
    write = _passed("INSERT", match=None)  # nothing to compare
    query = _passed("SELECT")  # matched
    only_write = ScriptResult(sql="INSERT", statements=[write])  # the write alone
    both = ScriptResult(sql="INSERT; SELECT", statements=[write, query])  # then a query

    assert only_write.statuses[Stage.MATCH] is None  # no statement compared rows
    assert both.statuses[Stage.MATCH] is True  # the query decides


def test_ScriptResult_outputs_join_the_statements_in_script_order() -> None:
    """Each output joins the statements that produced one; none gives None."""
    first = _passed("a")  # passed
    first.fql = "fql_a"  # its FQL
    first.optimized_sql = "sql_a"  # its optimized SQL
    second = StatementResult(
        sql="b", error="boom", limitation="SET_OPERATION"
    )  # failed with a limitation
    second.optimized_sql = "sql_b"  # it got that far
    result = ScriptResult(sql="a; b", statements=[first, second])  # two statements

    assert result.optimized_sql == "sql_a;\nsql_b"  # separated as in a script
    assert result.fql == "fql_a"  # only the first rendered
    assert result.sql_result is None  # no statement produced rows
    assert result.error == "boom"  # the failing statement's error
    assert result.limitation == "SET_OPERATION"  # and its limitation
    assert result.traceback is None  # none was recorded


def test_ScriptResult_mutates_when_any_statement_mutates() -> None:
    """One statement that may have changed the data suffices."""
    reader = _passed("SELECT")  # changes nothing
    writer = _passed("INSERT", match=None)  # a write
    writer.mutates = True  # it ran

    assert ScriptResult(sql="", statements=[reader]).mutates is False  # no write
    assert ScriptResult(sql="", statements=[reader, writer]).mutates is True  # one
