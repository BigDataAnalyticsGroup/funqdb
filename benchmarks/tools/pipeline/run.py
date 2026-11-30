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

"""Runs an SQL script through every stage of the transpiler and, on a dataset with
data, compares the FQL rows with DuckDB's."""

import ast as python_ast
import traceback

import duckdb
import sqlglot
from sqlglot import Expr, exp
from sqlglot.errors import SqlglotError
from sqlglot.optimizer import optimizer

from benchmarks.datasets.dataset import Dataset, LoadedDataset
from benchmarks.datasets.dataset_types import SqlSchema
from benchmarks.datasets.query_result import (
    FQLExecutionFailed,
    NotTabular,
    QueryResult,
    ReferenceValue,
    ResultMismatch,
    describe_error,
)
from benchmarks.datasets.registry import LiveDatasets
from benchmarks.tools.ir.query import Query
from benchmarks.tools.limitations import Limitation, UnsupportedSql
from benchmarks.tools.parse.sql_baseline import (
    SQL_READ_DIALECT,
    reject_non_baseline_sql,
)
from benchmarks.tools.parse.statement_parser import parse_statement
from benchmarks.tools.pipeline.results import ScriptResult, StatementResult
from benchmarks.tools.pipeline.row_order import RowOrder
from benchmarks.tools.pipeline.script_schema import ScriptSchema
from benchmarks.tools.pipeline.stages import Stage
from benchmarks.tools.render.config import Config
from benchmarks.tools.render.statement_renderer import StatementRenderer
from benchmarks.tools.sql.optimization import (
    OPTIMIZER_DIALECT,
    OPTIMIZER_RULES,
    quoted_schema,
)
from fdm.attribute_functions import DictionaryAttributeFunction


class ReferenceSqlFailed(Exception):
    """DuckDB refused the reference SQL; DuckDB's error is the cause."""


# the failures a stage expects; any other exception is a bug and propagates
_STAGE_FAILURES = (
    UnsupportedSql,
    SqlglotError,
    # the parser and the renderer refuse invalid SQL with a ValueError
    ValueError,
    FQLExecutionFailed,
    NotTabular,
    ResultMismatch,
    ReferenceSqlFailed,
)
# FQL that adds a computed attribute changes the stored tuples; also a prefix of
# `add_computed_per_value`
_ADDS_COMPUTED = DictionaryAttributeFunction.add_computed.__name__


def run_script(
    sql: str,
    dataset: Dataset,
    config: Config = Config(),
    render_only: bool = False,
) -> ScriptResult:
    """Run `sql` statement by statement on `dataset` up to the first failing statement."""
    try:
        asts = _parse_sql_script(sql)
    except SqlglotError as exception:
        parse_error = describe_error(exception)
        return ScriptResult(sql=sql, statements=[], parse_error=parse_error)

    script_schema = ScriptSchema(dataset)
    results: list[StatementResult] = []
    for ast in asts:
        result = _run_statement(ast, config, dataset, script_schema, render_only)
        results.append(result)
        if result.error is not None:
            break

    return ScriptResult(sql=sql, statements=results)


def run_live_script(
    live: LiveDatasets,
    dataset_key: str,
    sql: str,
    config: Config = Config(),
    render_only: bool = False,
) -> ScriptResult:
    """Run `sql` on the dataset of `dataset_key`; discard it if the run changed it or raised."""
    dataset = live.get(dataset_key)
    try:
        result = run_script(sql, dataset, config, render_only)
    except BaseException:
        # a run that stopped halfway may have written
        live.discard(dataset_key)
        raise

    if result.mutates:
        live.discard(dataset_key)
    return result


def _run_statement(
    ast: Expr,
    config: Config,
    dataset: Dataset,
    script_schema: ScriptSchema,
    render_only: bool,
) -> StatementResult:
    """Transpile one statement and, where the dataset has data, execute and compare
    it; a stage failure is recorded at its stage instead of propagating."""
    pretty_sql = ast.sql(pretty=True)
    result = StatementResult(sql=pretty_sql)
    result.statuses[Stage.PARSE_SQL] = True

    try:
        schema = script_schema.schema()
        reject_non_baseline_sql(ast)
        optimized_ast = _optimize_ast(ast, schema.columns)
        result.statuses[Stage.OPTIMIZE] = True
        result.optimized_sql = optimized_ast.sql(pretty=True)

        statement = parse_statement(optimized_ast, schema)
        result.statuses[Stage.PARSE_IR] = True

        script_schema.apply(statement)

        rendered_fql = StatementRenderer(config).render_statement(statement)
        fql = _drop_redundant_parentheses(rendered_fql)
        result.statuses[Stage.RENDER] = True
        result.fql = fql

        # not executable
        if render_only or not isinstance(dataset, LoadedDataset):
            return result

        # set before anything is written, so a statement failing halfway still counts
        result.mutates = not isinstance(statement, Query) or _ADDS_COMPUTED in fql
        result.statuses[Stage.EXECUTE] = False
        try:
            fql_result = dataset.execute_fql(fql, config.dbf_name)
        except NotTabular:
            # the FQL ran; only its result cannot be compared
            result.statuses[Stage.EXECUTE] = True
            result.statuses[Stage.MATCH] = False
            raise
        result.statuses[Stage.EXECUTE] = True
        result.statuses[Stage.MATCH] = False

        if not isinstance(statement, Query):
            _execute_reference(dataset, ast)
            result.statuses[Stage.MATCH] = None
            result.not_compared = "a write gives no rows"
            return result

        _compare_query(result, statement, ast, fql_result, dataset)

    except _STAGE_FAILURES as exc:
        result.error = describe_error(exc)
        lines = traceback.format_exception(exc)
        result.traceback = "".join(lines)
        result.limitation = _limitation_name(exc)
    return result


def _compare_query(
    result: StatementResult,
    query: Query,
    reference_ast: Expr,
    fql_result: QueryResult,
    dataset: LoadedDataset,
) -> None:
    """Record both sides' rows and their MATCH in `result`."""
    duckdb_result = _execute_reference(dataset, reference_ast)
    sql_result = _named_as_outputs(duckdb_result, query)
    fql_compared = fql_result.in_column_order_of(sql_result)
    result.sql_result = _format_rows(sql_result.rows, query.preserves_order)
    result.fql_result = _format_rows(fql_compared.rows, query.preserves_order)
    row_order = RowOrder.of(query)

    try:
        sql_result.check_matches(fql_compared)
    except ResultMismatch:
        if query.limit is None:
            raise
        # the key columns are read by position, so only from FQL rows in the SQL column
        # order; `in_column_order_of` leaves rows that do not align as they are
        if fql_compared.columns != sql_result.columns:
            raise
        # DuckDB sorts by every key, so rows that differ on a shown key never tie; rows
        # that tie on every shown key may still tie on a hidden key after them
        all_rows = _unlimited_rows(query, reference_ast, dataset)
        if not row_order.ties_at_cut(all_rows.rows, query.limit):
            raise

        # a tie decides only which rows of a key are kept, never the keys, and every
        # kept row is still a row of the query
        sql_keys = row_order.key_columns(sql_result)
        fql_keys = row_order.key_columns(fql_compared)
        sql_keys.check_matches(fql_keys, ordered=True)
        _check_found_among(fql_compared, all_rows)
        result.statuses[Stage.MATCH] = None
        result.not_compared = (
            "rows may tie on the ORDER BY keys at the LIMIT or OFFSET cut, "
            "so each side may keep other rows"
        )
        return

    _check_sorted(row_order, sql_result, "DuckDB")
    _check_sorted(row_order, fql_compared, "FQL")
    result.statuses[Stage.MATCH] = True


def _unlimited_rows(
    query: Query, reference_ast: Expr, dataset: LoadedDataset
) -> QueryResult:
    """DuckDB's rows of `reference_ast` without LIMIT and OFFSET, named as the
    outputs of `query`."""
    unlimited = reference_ast.copy()
    unlimited.set("limit", None)
    unlimited.set("offset", None)
    all_rows = _execute_reference(dataset, unlimited)
    return _named_as_outputs(all_rows, query)


def _check_found_among(fql_result: QueryResult, all_rows: QueryResult) -> None:
    """Raise `ResultMismatch` unless each row of `fql_result` matches a row of its
    own among `all_rows`, as `check_matches` matches rows."""
    unmatched = [QueryResult(all_rows.columns, [row]) for row in all_rows.rows]
    for row in fql_result.rows:
        # greedy: a row takes the first match, which a float tolerance could make the wrong one
        fql_row = QueryResult(fql_result.columns, [row])
        position = _position_of_match(fql_row, unmatched)
        if position is None:
            raise ResultMismatch(
                f"the FQL row {row!r} has no row of its own among DuckDB's rows "
                "without LIMIT and OFFSET"
            )

        del unmatched[position]


def _position_of_match(
    fql_row: QueryResult, candidates: list[QueryResult]
) -> int | None:
    """The position of the first of `candidates` that `fql_row` matches; ``None``
    if none does."""
    for position, candidate in enumerate(candidates):
        try:
            # DuckDB's row first: where it holds a float, FQL's exact number is one
            candidate.check_matches(fql_row)
        except ResultMismatch:
            continue
        return position
    return None


def _check_sorted(row_order: RowOrder, result: QueryResult, side: str) -> None:
    """Raise `ResultMismatch` unless the rows of `result` are sorted by `row_order`."""
    if not row_order.is_sorted(result.rows):
        raise ResultMismatch(f"the {side} rows are not in the ORDER BY order")


def _execute_reference(dataset: LoadedDataset, ast: Expr) -> QueryResult:
    """DuckDB's result of `ast` as written; raises `ReferenceSqlFailed` when DuckDB
    refuses it."""
    # every name quoted: DuckDB reads an unquoted keyword such as `at` as SQL, and still
    # resolves a quoted name case-insensitively
    reference_sql = ast.sql(dialect="duckdb", identify=True)
    try:
        return dataset.execute_sql(reference_sql)
    except duckdb.Error as exc:
        raise ReferenceSqlFailed(describe_error(exc)) from exc


def _named_as_outputs(sql_result: QueryResult, query: Query) -> QueryResult:
    """`sql_result` with each column named, by position, as the output of `query` that FQL names it."""
    names = tuple(output.name for output in query.outputs)
    return QueryResult(names, sql_result.rows)


def _limitation_name(exc: Exception) -> str | None:
    """The catalogued limitation `exc` stands for; ``None`` for any other failure."""
    if isinstance(exc, UnsupportedSql):
        return exc.limitation.name
    if isinstance(exc, ReferenceValue):
        return Limitation.REFERENCE_NOT_ROW_COMPARABLE.name
    return None


def _parse_sql_script(sql: str) -> list[Expr]:
    """The statements of `sql`, read in `SQL_READ_DIALECT`, without empty ones."""
    return [ast for ast in sqlglot.parse(sql, read=SQL_READ_DIALECT) if ast is not None]


def _optimize_ast(ast: Expr, columns: SqlSchema) -> Expr:
    """`ast` optimized with `OPTIMIZER_RULES` if a SELECT; any other statement unchanged."""
    if not isinstance(ast, exp.Select):
        return ast

    quoted_columns = quoted_schema(columns)
    return optimizer.optimize(
        ast,
        schema=quoted_columns,
        dialect=OPTIMIZER_DIALECT,
        rules=OPTIMIZER_RULES,
    )


def _drop_redundant_parentheses(fql: str) -> str:
    """`fql` as Python writes it again, which also normalizes its quotes and spaces."""
    tree = python_ast.parse(fql)
    return python_ast.unparse(tree)


def _format_rows(rows: tuple[tuple, ...], ordered: bool) -> str:
    """`rows` one per line, sorted by their text unless `ordered`; ``(0 rows)`` when empty."""
    display = list(rows) if ordered else sorted(rows, key=repr)
    if not display:
        return "(0 rows)"
    lines = [repr(tuple(row)) for row in display]
    return "\n".join(lines)
