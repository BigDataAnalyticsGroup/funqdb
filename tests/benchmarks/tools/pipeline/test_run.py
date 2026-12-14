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

"""Running a script through the pipeline: statement by statement, and the stage
a failure is recorded at."""

from decimal import Decimal
from pathlib import Path
from typing import Any, Callable, Iterator, NoReturn

import duckdb
import pytest

from benchmarks.datasets.dataset import (
    Dataset,
    DatasetClosed,
    DatasetDefinition,
    LoadedDataset,
)
from benchmarks.datasets.query_result import (
    FQLExecutionFailed,
    NotATable,
    QueryResult,
    ReferenceValue,
)
from benchmarks.datasets.registry import DATASETS, LiveDatasets
from benchmarks.datasets.schema import PrimaryKey
from benchmarks.tools.pipeline import run
from benchmarks.tools.pipeline.run import run_live_script, run_script
from benchmarks.tools.pipeline.stages import Stage
from benchmarks.tools.render.config import Config


def _one_title_connection() -> duckdb.DuckDBPyConnection:
    """A connection holding the single title (1, 1999)."""
    connection = duckdb.connect()  # in memory
    connection.execute(
        "CREATE TABLE title (id INTEGER, production_year INTEGER)"
    )  # one table
    connection.execute("INSERT INTO title VALUES (1, 1999)")  # its one row
    return connection  # the dataset reads both sides from it


def _two_prices_connection() -> duckdb.DuckDBPyConnection:
    """A connection holding two products with DECIMAL prices."""
    connection = duckdb.connect()  # in memory
    connection.execute(
        "CREATE TABLE product (id INTEGER, price DECIMAL(4, 2))"
    )  # one DECIMAL column
    connection.execute(
        "INSERT INTO product VALUES (1, 1.10), (2, 2.25)"
    )  # prices 1.10 and 2.25
    return connection  # the dataset reads both sides from it


def _ranked_connection() -> duckdb.DuckDBPyConnection:
    """A connection holding three items, two of them in group 0."""
    connection = duckdb.connect()  # in memory
    connection.execute("CREATE TABLE item (id INTEGER, g INTEGER)")  # a group key
    connection.execute(
        "INSERT INTO item VALUES (1, 0), (2, 0), (3, 1)"
    )  # items 1 and 2 tie on g
    return connection  # the dataset reads both sides from it


def _ratio_connection() -> duckdb.DuckDBPyConnection:
    """A connection holding one row whose DECIMAL ratio DuckDB rounds differently."""
    connection = duckdb.connect()  # in memory
    connection.execute(
        "CREATE TABLE p (id INTEGER, a DECIMAL(15, 2), b DECIMAL(15, 2))"
    )  # two DECIMAL columns
    connection.execute("INSERT INTO p VALUES (1, 99.32, 605.70)")  # the reviewed row
    return connection  # the dataset reads both sides from it


def _scores_connection() -> duckdb.DuckDBPyConnection:
    """A connection holding three scores, the first two of them in group 0:

    score
    id | g | x
    ---+---+-----
    1  | 0 | 0.1
    2  | 0 | 0.2
    3  | 1 | 0.3
    """
    connection = duckdb.connect()  # in memory
    connection.execute(
        "CREATE TABLE score (id INTEGER, g INTEGER, x DOUBLE)"
    )  # a group key and a DOUBLE column
    connection.execute(
        "INSERT INTO score VALUES (1, 0, 0.1), (2, 0, 0.2), (3, 1, 0.3)"
    )  # scores 1 and 2 tie on g
    return connection  # the dataset reads both sides from it


def _raise_not_a_table(fql: str, dbf_name: str) -> NoReturn:
    """Stands in for `execute_fql` on FQL that returns a whole database."""
    raise NotATable("a DBF")  # what execute_fql raises for a whole database


def _raise_reference_value(fql: str, dbf_name: str) -> NoReturn:
    """Stands in for `execute_fql` on FQL whose result holds a reference."""
    raise ReferenceValue("movie")  # what execute_fql raises for a reference column


def _raise_fql_execution_failed(fql: str, dbf_name: str) -> NoReturn:
    """Stands in for `execute_fql` on FQL that fails while it runs."""
    raise FQLExecutionFailed("stopped halfway")  # what execute_fql raises on a failure


def _raise_attribute_error(*args: Any) -> NoReturn:
    """Stands in for a stage with a programming error."""
    raise AttributeError("a bug")  # no stage expects this


ONE_TITLE = DatasetDefinition(
    name="one_title",  # the key a `LiveDatasets` knows it by
    primary_keys={"title": PrimaryKey.of("id")},  # the one table's key
    build_connection=_one_title_connection,  # data, so an open executes
)  # an open reads its FDM tuples out of the connection


TWO_PRICES = DatasetDefinition(
    name="two_prices",  # a dataset with one DECIMAL column
    primary_keys={"product": PrimaryKey.of("id")},  # the one table's key
    build_connection=_two_prices_connection,  # data, so an open executes
)

RANKED = DatasetDefinition(
    name="ranked",  # a dataset with a tie on its group key
    primary_keys={"item": PrimaryKey.of("id")},  # the one table's key
    build_connection=_ranked_connection,  # data, so an open executes
)

RATIO = DatasetDefinition(
    name="ratio",  # a dataset whose ratio differs in the last digit
    primary_keys={"p": PrimaryKey.of("id")},  # the one table's key
    build_connection=_ratio_connection,  # data, so an open executes
)

SCORES = DatasetDefinition(
    name="scores",  # a dataset with a tie on its group key and a DOUBLE column
    primary_keys={"score": PrimaryKey.of("id")},  # the one table's key
    build_connection=_scores_connection,  # data, so an open executes
)


@pytest.fixture
def one_title() -> Iterator[LoadedDataset]:
    """A data-backed dataset of the single title (1, 1999), on both sides."""
    dataset = ONE_TITLE.open()  # a fresh copy per test
    assert isinstance(dataset, LoadedDataset)  # data-backed
    yield dataset
    dataset.close()  # the fixture owns the dataset it opened


@pytest.fixture
def two_prices() -> Iterator[LoadedDataset]:
    """A data-backed dataset of two products, priced 1.10 and 2.25."""
    dataset = TWO_PRICES.open()  # a fresh copy per test
    assert isinstance(dataset, LoadedDataset)  # data-backed
    yield dataset
    dataset.close()  # the fixture owns the dataset it opened


@pytest.fixture
def ranked() -> Iterator[LoadedDataset]:
    """A data-backed dataset of the items (1, 0), (2, 0) and (3, 1)."""
    dataset = RANKED.open()  # a fresh copy per test
    assert isinstance(dataset, LoadedDataset)  # data-backed
    yield dataset
    dataset.close()  # the fixture owns the dataset it opened


@pytest.fixture
def scores() -> Iterator[LoadedDataset]:
    """A data-backed dataset of the scores (1, 0, 0.1), (2, 0, 0.2) and (3, 1, 0.3)."""
    dataset = SCORES.open()  # a fresh copy per test
    assert isinstance(dataset, LoadedDataset)  # data-backed
    yield dataset  # the test runs here
    dataset.close()  # the fixture owns the dataset it opened


@pytest.fixture
def live() -> Iterator[LiveDatasets]:
    """The live datasets of `ONE_TITLE`, closed after the test."""
    datasets = LiveDatasets({"one_title": ONE_TITLE})  # one data-backed definition
    yield datasets
    datasets.close()  # also when the test failed


def _returning(
    columns: tuple[str, ...], rows: list[tuple]
) -> Callable[..., QueryResult]:
    """A stand-in for `execute_fql` or `execute_sql` that returns `rows`."""

    def execute(*args: Any) -> QueryResult:
        """Returns the given rows, whatever it is asked to run."""
        return QueryResult(columns, rows)  # the same result for every call

    return execute  # the stand-in


def test_run_script_unparsable_script_runs_no_statement() -> None:
    """A script sqlglot cannot read keeps its text and fails only PARSE_SQL."""
    dataset = Dataset(primary_keys={"a": PrimaryKey.of("id")})  # no data needed

    result = run_script("SELECT FROM", dataset)  # sqlglot refuses it

    assert result.error.startswith("ParseError")  # sqlglot's own error
    assert result.statuses[Stage.PARSE_SQL] is False  # the first stage failed
    assert result.statuses[Stage.OPTIMIZE] is None  # no statement reached it
    assert result.statuses[Stage.MATCH] is None  # nor any later stage
    assert result.statements == []  # no statement ran
    assert result.sql == "SELECT FROM"  # the script as given
    assert result.mutates is False  # nothing ran, so nothing changed


def test_run_script_propagates_an_exception_no_stage_expects(
    one_title: LoadedDataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A programming error is no stage failure: it reaches the caller."""
    monkeypatch.setattr(run, "parse_statement", _raise_attribute_error)  # a bug

    with pytest.raises(AttributeError, match="a bug"):  # not recorded as PARSE_IR
        run_script("SELECT t.id FROM title AS t", one_title)  # raises


def test_run_script_propagates_DatasetClosed(one_title: LoadedDataset) -> None:
    """A closed dataset is the caller's error, not a failure of OPTIMIZE."""
    one_title.close()  # the caller closed it

    with pytest.raises(DatasetClosed):  # reaches the caller
        run_script("SELECT t.id FROM title AS t", one_title)  # raises


def test_run_script_fails_parse_ir_for_sql_the_parser_refuses(
    one_title: LoadedDataset,
) -> None:
    """The parser refuses invalid SQL with a `ValueError`, which is a stage failure."""
    sql = "INSERT INTO title (id, id) VALUES (1, 2)"  # names a column twice

    result = run_script(sql, one_title)  # stops at the parser

    assert result.statuses[Stage.OPTIMIZE] is True  # a write skips the optimizer
    assert result.statuses[Stage.PARSE_IR] is False  # the parser refused it
    assert result.error.startswith("ValueError")  # recorded, not raised
    assert result.limitation is None  # invalid SQL, not a limitation


def test_run_script_fails_parse_ir_for_a_quantified_comparison() -> None:
    """`= ANY (subquery)` passes the baseline and the type checks on `movies`, then
    stops as open work."""
    sql = (
        "SELECT t.id FROM title AS t WHERE t.production_year = "
        "ANY (SELECT a.production_year FROM aka_title AS a)"
    )  # valid SQL-92 over two INT columns
    movies = DATASETS["movies"].open()  # the dataset the catalog cases run on

    result = run_script(sql, movies)  # stops at the parser
    movies.close()  # the test owns the dataset it opened

    assert result.statuses[Stage.OPTIMIZE] is True  # no check refused two INT sides
    assert result.statuses[Stage.PARSE_IR] is False  # no IR node reads ANY
    assert result.limitation == "UNSUPPORTED_EXPRESSION"  # open work, not a dialect


@pytest.mark.parametrize(
    "quantified",
    [
        "> ANY ((SELECT a.production_year FROM aka_title AS a))",  # a quantifier
        "> ALL ((SELECT a.production_year FROM aka_title AS a))",  # read as a function
        "= SOME ((SELECT a.production_year FROM aka_title AS a))",  # the same
        "= ANY (VALUES (1999), (2003))",  # a subquery that is a VALUES table
        "> ALL ((VALUES (1999)))",  # the same, read as a function
    ],
)
def test_run_script_labels_a_quantifier_in_doubled_parentheses_as_open_work(
    quantified: str,
) -> None:
    """DuckDB runs ANY, ALL and SOME over a subquery in doubled parentheses or over a
    VALUES table, so all stop as open work, although sqlglot reads ALL and SOME as
    functions in doubled parentheses."""
    sql = f"SELECT t.id FROM title AS t WHERE t.production_year {quantified}"  # INTs
    movies = DATASETS["movies"].open()  # the dataset the catalog cases run on

    result = run_script(sql, movies)  # stops at the parser
    movies.close()  # the test owns the dataset it opened

    assert result.statuses[Stage.OPTIMIZE] is True  # valid SQL over two INT columns
    assert result.statuses[Stage.PARSE_IR] is False  # no IR node reads a quantifier
    assert result.limitation == "UNSUPPORTED_EXPRESSION"  # the same label for each


@pytest.mark.parametrize(
    "condition",
    [
        "ANY (SELECT a.production_year FROM aka_title AS a) = t.production_year",
        "t.production_year BETWEEN 1 AND ANY (SELECT a.id FROM aka_title AS a)",
        "t.production_year = ANY (SELECT a.production_year, a.id FROM aka_title AS a)",
        "(t.production_year, t.id) = ANY (SELECT a.id FROM aka_title AS a)",
        "t.production_year = ANY (VALUES (1999, 1), (2003, 2))",
    ],
)
def test_run_script_rejects_a_quantifier_DuckDB_refuses(condition: str) -> None:
    """A quantifier left of its comparison, outside a comparison or over another number
    of columns than its left side has is SQL that DuckDB refuses, so it is rejected
    and no open work."""
    sql = f"SELECT t.id FROM title AS t WHERE {condition}"  # invalid in SQL-92 too
    movies = DATASETS["movies"].open()  # the dataset the catalog cases run on

    result = run_script(sql, movies)  # stops at the baseline check
    movies.close()  # the test owns the dataset it opened

    assert result.statuses[Stage.OPTIMIZE] is False  # the baseline refused it
    assert result.limitation == "DIALECT_SPECIFIC"  # rejected, not open work


def test_run_script_labels_a_quantified_row_comparison_as_open_work() -> None:
    """A row of two values compared with ANY over a subquery of two columns is SQL-92
    that DuckDB runs, so it passes the baseline and stops as open work."""
    sql = (
        "SELECT t.id FROM title AS t WHERE (t.production_year, t.id) = "
        "ANY (SELECT a.production_year, a.id FROM aka_title AS a)"
    )  # two values on each side
    movies = DATASETS["movies"].open()  # the dataset the catalog cases run on

    result = run_script(sql, movies)  # stops after the baseline check
    movies.close()  # the test owns the dataset it opened

    assert result.limitation == "UNSUPPORTED_EXPRESSION"  # open work, not rejected


def test_run_script_fails_optimize_for_sql_outside_the_baseline(
    one_title: LoadedDataset,
) -> None:
    """The baseline check runs before the optimizer, so ILIKE fails OPTIMIZE."""
    sql = "SELECT t.id FROM title AS t WHERE t.id ILIKE 'a'"  # DuckDB-only ILIKE

    result = run_script(sql, one_title)  # stops at the baseline check

    assert result.statuses[Stage.PARSE_SQL] is True  # sqlglot read it
    assert result.statuses[Stage.OPTIMIZE] is False  # the check refused it
    assert result.limitation == "DIALECT_SPECIFIC"  # the catalogued reason
    assert result.optimized_sql is None  # the optimizer never ran


def test_run_script_fails_optimize_for_an_unknown_column(
    one_title: LoadedDataset,
) -> None:
    """sqlglot's optimizer refuses a column the schema lacks, which is a stage failure;
    would raise instead if a `SqlglotError` were no stage failure."""
    sql = "SELECT t.nope FROM title AS t"  # title has no column nope

    result = run_script(sql, one_title)  # stops at the optimizer

    assert result.statuses[Stage.OPTIMIZE] is False  # the optimizer refused it
    assert result.error.startswith("OptimizeError")  # sqlglot's own error, recorded
    assert "Unknown column: nope" in result.error  # names the column
    assert result.limitation is None  # invalid SQL, not a limitation


def test_run_script_stops_at_match_for_a_result_that_is_no_table(
    one_title: LoadedDataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The reference SQL never runs, and the failure carries no limitation."""
    sql_error = duckdb.ConversionException("bad cast")  # a DuckDB failure

    def raise_sql_error(sql: str) -> NoReturn:
        """Stands in for `execute_sql` on SQL that DuckDB refuses."""
        raise sql_error  # the reference SQL would fail

    monkeypatch.setattr(
        one_title, "execute_fql", _raise_not_a_table
    )  # a database instead of rows
    monkeypatch.setattr(one_title, "execute_sql", raise_sql_error)  # failing SQL
    query = "SELECT t.production_year FROM title AS t"  # any query
    result = run_script(query, one_title)  # executes, then compares

    assert result.statuses[Stage.EXECUTE] is True  # the FQL ran
    assert result.statuses[Stage.MATCH] is False  # the comparison failed
    assert result.error == "NotATable: a DBF"  # not the SQL error
    assert result.limitation is None  # a transpiler bug, not a limitation


def test_run_script_names_the_limitation_of_a_result_that_holds_a_reference(
    one_title: LoadedDataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A reference in the result is a catalogued limitation, not a transpiler bug."""
    monkeypatch.setattr(
        one_title, "execute_fql", _raise_reference_value
    )  # a result column holds a tuple
    query = "SELECT t.production_year FROM title AS t"  # any query

    result = run_script(query, one_title)  # executes, then compares

    assert result.statuses[Stage.EXECUTE] is True  # the FQL ran
    assert result.statuses[Stage.MATCH] is False  # its rows cannot be compared
    assert result.limitation == "REFERENCE_NOT_ROW_COMPARABLE"  # the catalogued name


def test_run_script_fails_the_comparison_for_different_rows(
    one_title: LoadedDataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Both sides are still displayed."""
    another_year = _returning(("production_year",), [(2000,)])  # SQL has 1999
    monkeypatch.setattr(one_title, "execute_fql", another_year)  # a wrong result
    sql = "SELECT t.production_year FROM title AS t"  # the one title's year

    result = run_script(sql, one_title)  # executes, then compares

    assert result.statuses[Stage.EXECUTE] is True  # the FQL ran
    assert result.statuses[Stage.MATCH] is False  # the rows differ
    assert result.error == "ResultMismatch: the rows differ"  # no shape reason
    assert result.fql_result == "(2000,)"  # both sides are still displayed
    assert result.limitation is None  # no catalogued limitation


@pytest.mark.parametrize(
    "column, fql_value",
    [
        ("production_year", 1999.0),  # DuckDB gives 1999, which equals 1999.0
        ("id", True),  # DuckDB gives 1, which equals True
    ],
)
def test_run_script_fails_the_comparison_for_an_equal_value_of_another_type(
    column: str,
    fql_value: float | bool,
    one_title: LoadedDataset,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A float or a bool where DuckDB gives an int is a mismatch, though `==` holds."""
    value_of_another_type = _returning((column,), [(fql_value,)])  # SQL has the int
    monkeypatch.setattr(one_title, "execute_fql", value_of_another_type)  # its FQL
    sql = f"SELECT t.{column} FROM title AS t"  # an INTEGER column of the title

    result = run_script(sql, one_title)  # executes, then compares

    assert result.statuses[Stage.EXECUTE] is True  # the FQL ran
    assert result.statuses[Stage.MATCH] is False  # the types differ
    assert result.error == "ResultMismatch: the rows differ"  # a plain mismatch


def test_run_script_fails_the_comparison_for_columns_beyond_the_sql_columns(
    one_title: LoadedDataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Both sides are shown as they are."""
    columns = ("production_year", "_aggregate_0")  # one extra column
    leaked_helper = _returning(columns, [(1999, 3)])  # a leaked helper attribute
    monkeypatch.setattr(one_title, "execute_fql", leaked_helper)  # a wrong shape
    sql = "SELECT t.production_year FROM title AS t"  # one column

    result = run_script(sql, one_title)  # executes, then compares

    assert result.statuses[Stage.MATCH] is False  # the columns do not align
    reason = "the columns ['production_year', '_aggregate_0'] do not align"  # both
    assert reason in result.error  # the mismatch says why
    assert result.fql_result == "(1999, 3)"  # in its own column order
    assert result.limitation is None  # no catalogued limitation


def test_run_script_fails_the_comparison_for_a_statement_result(
    one_title: LoadedDataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FQL that gives no rows never matches, not even an empty SQL result."""

    def statement_result(fql: str, dbf_name: str) -> QueryResult:
        """Stands in for `execute_fql` on FQL that is a statement."""
        return QueryResult((), (), from_statement=True)  # no rows, no result

    monkeypatch.setattr(one_title, "execute_fql", statement_result)  # no result
    sql = "SELECT t.id FROM title AS t WHERE t.id = 99"  # SQL gives 0 rows

    result = run_script(sql, one_title)  # executes, then compares

    assert result.statuses[Stage.MATCH] is False  # not two empty results
    assert "statement without rows" in result.error  # the reason


def test_run_script_fails_the_execution_for_a_computed_column_that_cannot_be_evaluated(
    one_title: LoadedDataset,
) -> None:
    """The computed attribute is lazy, so only reading the result fails."""
    sql = "SELECT t.production_year + 1 AS yr FROM title AS t"  # yr's source dropped

    result = run_script(sql, one_title)  # project('yr') drops production_year

    assert result.statuses[Stage.RENDER] is True  # the FQL was rendered
    assert result.statuses[Stage.EXECUTE] is False  # reading yr failed
    assert result.statuses[Stage.MATCH] is None  # the comparison never ran
    assert "'yr' cannot be evaluated" in result.error  # names the column
    assert "The above exception was the direct cause" in result.traceback  # chained
    assert "AttributeError" in result.traceback  # the engine's own error


@pytest.mark.parametrize(
    "key, script",
    [
        ("movies", "INSERT INTO keyword (id, keyword) VALUES (1, 'noir')"),  # id 1
        (
            "special_names",
            'INSERT INTO "order details" (id, "first name", project, class) '
            "VALUES (1, 'Eve', 'Zeus', 9)",  # id 1 is Ada's
        ),
    ],
)
def test_run_script_duplicate_key_insert_fails_instead_of_diverging(
    key: str, script: str, request: pytest.FixtureRequest
) -> None:
    """The key is declared on both sides, so DuckDB refuses what the FDM overwrites."""
    dataset = DATASETS[key].open()  # a private copy: the write must not leak
    request.addfinalizer(dataset.close)  # closed even when the run raises

    result = run_script(script, dataset)  # executes on both backends

    assert result.statuses[Stage.EXECUTE] is True  # the FDM accepted the write
    assert result.statuses[Stage.MATCH] is False  # but DuckDB refused it
    reference_failed = "ReferenceSqlFailed: ConstraintException"  # not a row diff
    assert result.error.startswith(reference_failed)  # the key, named as such


def test_run_script_keeps_duckdbs_error_as_the_cause_of_a_failing_reference_sql(
    one_title: LoadedDataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The traceback of a refused reference SQL shows DuckDB's own error below it;
    would lose DuckDB's traceback if `ReferenceSqlFailed` dropped its cause."""

    def raise_sql_error(sql: str) -> NoReturn:
        """Stands in for `execute_sql` on SQL that DuckDB refuses."""
        raise duckdb.ConversionException("bad cast")  # the reference SQL fails

    monkeypatch.setattr(one_title, "execute_sql", raise_sql_error)  # DuckDB refuses
    sql = "SELECT t.id FROM title AS t"  # FQL runs it as usual

    result = run_script(sql, one_title)  # executes, then the reference fails

    assert result.statuses[Stage.EXECUTE] is True  # the FQL ran
    assert result.statuses[Stage.MATCH] is False  # the reference SQL failed
    assert result.error.startswith("ReferenceSqlFailed")  # named as DuckDB's refusal
    assert "The above exception was the direct cause" in result.traceback  # chained
    assert "ConversionException" in result.traceback  # DuckDB's own error


def test_run_script_fails_the_comparison_for_rows_out_of_the_order_by_order(
    two_prices: LoadedDataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The same rows in another order than ORDER BY asks for do not match."""
    ascending = _returning(("id",), [(1,), (2,)])  # FQL sorted the wrong way
    monkeypatch.setattr(two_prices, "execute_fql", ascending)  # swapped rows
    sql = "SELECT p.id FROM product AS p ORDER BY p.id DESC"  # DuckDB: 2, then 1

    result = run_script(sql, two_prices)  # executes, then compares

    assert result.statuses[Stage.MATCH] is False  # the order is part of the result
    assert result.error == (
        "ResultMismatch: the FQL rows are not in the ORDER BY order"
    )  # the rows match, their order does not
    assert result.fql_result == "(1,)\n(2,)"  # shown in FQL's order


def test_run_script_fails_the_comparison_for_other_rows_without_a_tie_at_the_cut(
    ranked: LoadedDataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Without a tie at the LIMIT cut, here between g 0 and 1, the full check's
    mismatch is reported; would report another reason if other rows were judged as
    tied rows without a tie."""
    wrong_rows = _returning(("id", "g"), [(1, 0), (3, 1)])  # item 3 is beyond it
    monkeypatch.setattr(ranked, "execute_fql", wrong_rows)  # a wrong LIMIT
    sql = "SELECT i.id, i.g FROM item AS i ORDER BY i.g LIMIT 2"  # items 1 and 2

    result = run_script(sql, ranked)  # executes, then compares

    assert result.statuses[Stage.MATCH] is False  # a real difference
    assert result.statements[0].not_compared is None  # no tie to excuse it
    assert result.error == "ResultMismatch: the rows differ"  # the full check's own


def test_run_script_does_not_carry_ddl_over_to_the_next_script() -> None:
    """The DDL of one script reaches neither the next script nor the definition."""
    declared_keys = {"a": PrimaryKey.of("id")}  # stands in for a module constant
    definition = DatasetDefinition(name="a", primary_keys=declared_keys)  # registry
    dataset = definition.open()  # the dataset both scripts run on
    insert = "INSERT INTO a (id, x) VALUES (1, 2)"  # an INSERT needs a's key
    drop_then_insert = f"DROP TABLE a; {insert}"  # one script: DDL, then the INSERT

    first = run_script(drop_then_insert, dataset, render_only=True)  # fails at 2
    second = run_script(insert, dataset, render_only=True)  # the next script

    assert first.statuses[Stage.PARSE_IR] is False  # the INSERT saw the DROP before it
    assert first.limitation == "TABLE_WITHOUT_PRIMARY_KEY"  # a lost its key
    assert second.statuses[Stage.PARSE_IR] is True  # the next script knows a's key
    assert dataset.schema().primary_keys == declared_keys  # the dataset kept its keys


def test_run_script_runs_no_statement_after_the_first_failing_one(
    one_title: LoadedDataset,
) -> None:
    """Like an SQL client, the script stops at the failing statement."""
    first = "SELECT t.id FROM title AS t"  # runs
    failing = f"{first} UNION {first}"  # SET_OPERATION, a transpiler limitation
    never = "SELECT t.production_year FROM title AS t"  # would run, but must not
    script = f"{first}; {failing}; {never}"  # three statements

    result = run_script(script, one_title)  # executes, then compares

    assert len(result.statements) == 2  # the third statement never ran
    assert result.statements[0].statuses[Stage.MATCH] is True  # the first passed
    assert result.statements[1].statuses[Stage.PARSE_IR] is False  # the second failed
    assert result.statuses[Stage.PARSE_IR] is False  # as weak as its worst
    assert result.statuses[Stage.EXECUTE] is None  # the second never got there
    assert result.statuses[Stage.MATCH] is None  # so the script is not compared
    assert result.sql == script  # the whole script, the third statement too


@pytest.mark.parametrize("script", [";", "-- nothing here"])
def test_run_script_without_statements_measures_no_stage_after_parsing(
    script: str, one_title: LoadedDataset
) -> None:
    """Nothing ran, so every stage after PARSE_SQL is not applicable."""
    result = run_script(script, one_title)  # data-gated stages allowed

    assert result.statements == []  # sqlglot found no statement
    assert result.statuses[Stage.PARSE_SQL] is True  # the text was read
    assert result.statuses[Stage.RENDER] is None  # nothing was rendered
    assert result.statuses[Stage.MATCH] is None  # nothing was compared
    assert result.error is None  # nothing failed


def test_run_script_render_only_on_a_dataset_with_data_never_executes(
    one_title: LoadedDataset,
) -> None:
    """`render_only` stops after RENDER even where the data would allow more."""
    insert = "INSERT INTO title (id, production_year) VALUES (2, 2005)"  # a write

    result = run_script(insert, one_title, render_only=True)  # FQL only

    assert result.statuses[Stage.RENDER] is True  # the FQL was rendered
    assert result.statuses[Stage.EXECUTE] is None  # but never executed
    assert result.mutates is False  # so the dataset did not change
    assert one_title.execute_sql("SELECT COUNT(*) FROM title").rows == (
        (1,),
    )  # DuckDB still holds only the seed row


def test_run_script_renders_but_never_executes_on_a_dataset_without_data() -> None:
    """Execution and comparison stay unmeasured when there is no data."""
    keys = {"a": PrimaryKey.of("id")}  # the one table the query reads
    definition = DatasetDefinition(name="flat", primary_keys=keys)  # no data
    dataset = definition.open()  # a dataset without data

    result = run_script("SELECT a.x FROM a", dataset)  # data-gated stages allowed

    assert result.statuses[Stage.RENDER] is True  # FQL is still rendered
    assert result.statuses[Stage.EXECUTE] is None  # but never executed
    assert result.statuses[Stage.MATCH] is None  # nor compared


def test_run_script_parses_sql_in_the_read_dialect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The script is read in `SQL_READ_DIALECT`, the dialect the baseline checks against."""
    monkeypatch.setattr(run, "SQL_READ_DIALECT", "mysql")  # backtick names
    keys = {"a": PrimaryKey.of("id")}  # the one table the query reads
    dataset = DatasetDefinition(name="flat", primary_keys=keys).open()  # no data

    result = run_script("SELECT `a`.`x` FROM `a`", dataset)  # backticks: MySQL only

    assert result.statuses[Stage.PARSE_SQL] is True  # read as MySQL
    assert result.fql == "project(dbf.a, 'x').result"  # like the plain query


def test_run_script_renders_with_the_database_name_of_the_config(
    one_title: LoadedDataset,
) -> None:
    """The FQL reads the database by the config's name, the name it is executed
    under; would read `dbf` and fail EXECUTE if the renderer got the default config."""
    config = Config(dbf_name="db")  # not the default `dbf`

    result = run_script("SELECT t.id FROM title AS t", one_title, config)  # runs

    assert result.fql == "project(db.title, 'id').result"  # the database as `db`
    assert result.statuses[Stage.MATCH] is True  # executed under `db` and matched


def test_run_script_records_the_optimized_sql(one_title: LoadedDataset) -> None:
    """The optimizer lower-cases, quotes and aliases every name."""
    sql = "SELECT T.Production_Year FROM Title AS T"  # mixed case, no alias

    result = run_script(sql, one_title)  # executes, then compares

    assert result.statuses[Stage.OPTIMIZE] is True  # the optimizer ran
    assert result.optimized_sql == (
        'SELECT\n  "t"."production_year" AS "production_year"\nFROM "title" AS "t"'
    )  # not the input as written


def test_run_script_records_a_write_as_written(one_title: LoadedDataset) -> None:
    """Only a SELECT is optimized, so a write's SQL is the statement as sqlglot prints
    it; would quote every name if writes went through the optimizer too."""
    insert = "INSERT INTO title (id, production_year) VALUES (2, 2005)"  # a write

    result = run_script(insert, one_title, render_only=True)  # FQL only, no write

    assert result.statuses[Stage.OPTIMIZE] is True  # the stage passed
    assert result.optimized_sql == (
        "INSERT INTO title (\n  id,\n  production_year\n)\nVALUES\n  (2, 2005)"
    )  # unquoted: the optimizer never saw it


def test_run_script_shows_an_empty_result_as_zero_rows(
    one_title: LoadedDataset,
) -> None:
    """Both sides read no row, which still matches."""
    sql = "SELECT t.id FROM title AS t WHERE t.production_year > 2000"  # none

    result = run_script(sql, one_title)  # executes, then compares

    assert result.statuses[Stage.MATCH] is True  # no row on either side
    assert result.sql_result == "(0 rows)"  # the reference shows the empty result
    assert result.fql_result == "(0 rows)"  # and so does FQL


def test_run_script_matches_rows_in_any_order_without_order_by(
    two_prices: LoadedDataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Without ORDER BY the rows are a multiset, shown sorted on both sides."""
    descending = _returning(("id",), [(2,), (1,)])  # FQL's own order
    monkeypatch.setattr(two_prices, "execute_fql", descending)  # rows swapped
    sql = "SELECT p.id FROM product AS p"  # no order asked for

    result = run_script(sql, two_prices)  # executes, then compares

    assert result.statuses[Stage.MATCH] is True  # the order does not count
    assert result.fql_result == "(1,)\n(2,)"  # displayed sorted, not as FQL gave it


def test_run_script_matches_tied_rows_in_any_order_under_order_by(
    ranked: LoadedDataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    """SQL leaves the order of rows that tie on the ORDER BY keys open."""
    tie_swapped = _returning(("id", "g"), [(2, 0), (1, 0), (3, 1)])  # 2 before 1
    monkeypatch.setattr(ranked, "execute_fql", tie_swapped)  # another tie order
    sql = "SELECT i.id, i.g FROM item AS i ORDER BY i.g"  # items 1 and 2 tie

    result = run_script(sql, ranked)  # executes, then compares

    assert result.statuses[Stage.MATCH] is True  # sorted by g, the tie is free
    assert result.fql_result == "(2, 0)\n(1, 0)\n(3, 1)"  # shown in FQL's order


def test_run_script_leaves_match_unmeasured_for_a_tie_at_the_limit_cut(
    ranked: LoadedDataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Items 1 and 2 tie across the cut of LIMIT 1, so either is a valid answer."""
    sql = "SELECT i.id, i.g FROM item AS i ORDER BY i.g LIMIT 1"  # one of g 0
    (kept,) = ranked.execute_sql(sql).rows  # the tied row DuckDB keeps
    other_id = 3 - kept[0]  # the other of items 1 and 2
    other_tied_row = _returning(("id", "g"), [(other_id, 0)])  # FQL keeps it
    monkeypatch.setattr(ranked, "execute_fql", other_tied_row)  # the other one

    result = run_script(sql, ranked)  # executes, then compares

    assert result.statuses[Stage.EXECUTE] is True  # both sides ran
    assert result.statuses[Stage.MATCH] is None  # neither matched nor differed
    assert "tie" in result.statements[0].not_compared  # says why
    assert result.error is None  # not a failure


def test_run_script_leaves_match_unmeasured_for_a_tie_at_the_offset_cut(
    ranked: LoadedDataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Items 1 and 2 tie across the cut of OFFSET 1, so either is a valid answer;
    would see no tie if the rows without LIMIT still skipped the OFFSET's row."""
    sql = "SELECT i.id, i.g FROM item AS i ORDER BY i.g LIMIT 1 OFFSET 1"  # one of g 0
    (kept,) = ranked.execute_sql(sql).rows  # the tied row DuckDB keeps
    other_id = 3 - kept[0]  # the other of items 1 and 2
    other_tied_row = _returning(("id", "g"), [(other_id, 0)])  # FQL keeps it
    monkeypatch.setattr(ranked, "execute_fql", other_tied_row)  # the other one

    result = run_script(sql, ranked)  # executes, then compares

    assert result.statuses[Stage.MATCH] is None  # neither matched nor differed
    assert "tie" in result.statements[0].not_compared  # says why
    assert result.error is None  # not a failure


def test_run_script_fails_the_comparison_for_other_keys_despite_a_tie_at_the_cut(
    ranked: LoadedDataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A tie decides which rows of a key are kept, never which keys."""
    wrong_key = _returning(("id", "g"), [(3, 1)])  # g 1, where LIMIT 1 keeps g 0
    monkeypatch.setattr(ranked, "execute_fql", wrong_key)  # a wrong row
    sql = "SELECT i.id, i.g FROM item AS i ORDER BY i.g LIMIT 1"  # items 1, 2 tie

    result = run_script(sql, ranked)  # executes, then compares

    assert result.statuses[Stage.MATCH] is False  # a real difference
    assert result.statements[0].not_compared is None  # not excused by the tie


def test_run_script_fails_the_comparison_for_keys_out_of_order_despite_a_tie_at_the_cut(
    ranked: LoadedDataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A tie leaves the keys in the ORDER BY order; would pass wrongly if the key
    columns of both sides were compared as a multiset at a tie."""
    sql = "SELECT i.g, i.id FROM item AS i ORDER BY i.g DESC LIMIT 2"  # (1, 3) first
    _, (_, kept_id) = ranked.execute_sql(sql).rows  # the tied g 0 row DuckDB keeps
    other_id = 3 - kept_id  # the other of items 1 and 2
    keys_swapped = _returning(("g", "id"), [(0, other_id), (1, 3)])  # g 0 before g 1
    monkeypatch.setattr(ranked, "execute_fql", keys_swapped)  # valid rows, wrong order

    result = run_script(sql, ranked)  # executes, then compares

    assert result.statuses[Stage.MATCH] is False  # g 1 must come before g 0
    assert result.statements[0].not_compared is None  # not excused by the tie


def test_run_script_fails_the_comparison_for_another_column_despite_a_tie_at_the_cut(
    ranked: LoadedDataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A tie excuses another tied row of DuckDB, never a row DuckDB does not have;
    would pass wrongly if only the ORDER BY key columns were compared at a tie."""
    no_such_item = _returning(("g", "id"), [(0, 99)])  # g 0 is right, id 99 is not
    monkeypatch.setattr(ranked, "execute_fql", no_such_item)  # a made-up row
    sql = "SELECT i.g, i.id FROM item AS i ORDER BY i.g LIMIT 1"  # items 1, 2 tie

    result = run_script(sql, ranked)  # executes, then compares

    assert result.statuses[Stage.MATCH] is False  # no item has id 99
    assert result.statements[0].not_compared is None  # not excused by the tie
    assert result.error == (
        "ResultMismatch: the FQL row (0, 99) has no row of its own among DuckDB's "
        "rows without LIMIT and OFFSET"
    )  # the tie check ran and named the made-up row


def test_run_script_fails_the_comparison_for_an_equal_value_of_another_type_at_a_tie(
    ranked: LoadedDataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A tied row matches with the strict types of the full check, though `==` holds;
    would pass wrongly if the tied rows were compared with Python's `==`."""
    bool_id = _returning(("g", "id"), [(0, True)])  # True == 1, but is no int
    monkeypatch.setattr(ranked, "execute_fql", bool_id)  # item 1's id as a bool
    sql = "SELECT i.g, i.id FROM item AS i ORDER BY i.g LIMIT 1"  # items 1, 2 tie

    result = run_script(sql, ranked)  # executes, then compares

    assert result.statuses[Stage.MATCH] is False  # a bool is not DuckDB's int 1
    assert result.statements[0].not_compared is None  # not excused by the tie


def test_run_script_fails_the_comparison_for_a_row_kept_twice_despite_a_tie_at_the_cut(
    ranked: LoadedDataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each FQL row needs a row of DuckDB of its own; would pass wrongly if two FQL
    rows could both match DuckDB's one item 1."""
    twice = _returning(("id",), [(1,), (1,)])  # item 1 twice, item 2 never
    monkeypatch.setattr(ranked, "execute_fql", twice)  # a duplicated row
    sql = "SELECT i.id FROM item AS i ORDER BY i.g LIMIT 2"  # g is no output

    result = run_script(sql, ranked)  # executes, then compares

    assert result.statuses[Stage.MATCH] is False  # DuckDB has item 1 only once
    assert result.statements[0].not_compared is None  # not excused by the tie


@pytest.mark.parametrize(
    "columns, row, error",
    [
        (
            ("extra",),
            (5,),
            "ResultMismatch: the columns ['extra'] do not align with ['id', 'g']",
        ),  # one column, so none at the key's position 1
        (
            ("extra", "id", "g"),
            (5, 1, 0),
            "ResultMismatch: the columns ['extra', 'id', 'g'] do not align with "
            "['id', 'g']",
        ),  # id at the key's position 1, where DuckDB has g
    ],
)
def test_run_script_fails_the_comparison_for_unaligned_columns_despite_a_tie_at_the_cut(
    columns: tuple[str, ...],
    row: tuple,
    error: str,
    ranked: LoadedDataset,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Columns that do not align with DuckDB's fail as the full check found, tie or
    not; would break if the key columns were read by position from FQL's columns."""
    unaligned = _returning(columns, [row])  # not the columns id, g
    monkeypatch.setattr(ranked, "execute_fql", unaligned)  # a wrong shape
    sql = "SELECT i.id, i.g FROM item AS i ORDER BY i.g LIMIT 1"  # key g at 1

    result = run_script(sql, ranked)  # executes, then compares

    assert result.statuses[Stage.MATCH] is False  # the columns do not align
    assert result.error == error  # the full check's mismatch, naming both sides


def test_run_script_leaves_match_unmeasured_for_a_tied_row_in_another_column_order(
    ranked: LoadedDataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FQL's columns are put in the SQL column order before a tie is judged; would
    fail if the columns or the key columns were read in FQL's own column order."""
    sql = "SELECT i.id, i.g FROM item AS i ORDER BY i.g LIMIT 1"  # one of g 0
    (kept,) = ranked.execute_sql(sql).rows  # the tied row DuckDB keeps
    other_id = 3 - kept[0]  # the other of items 1 and 2
    swapped = _returning(("g", "id"), [(0, other_id)])  # FQL keeps it, g first
    monkeypatch.setattr(ranked, "execute_fql", swapped)  # the other one, swapped

    result = run_script(sql, ranked)  # executes, then compares

    assert result.statuses[Stage.MATCH] is None  # another tied row, as valid
    assert result.error is None  # the columns were aligned by name


def test_run_script_leaves_match_unmeasured_for_a_tie_under_a_name_the_ir_writes_otherwise(
    ranked: LoadedDataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    """DuckDB's rows without LIMIT get the IR's names, as its kept rows do; would
    fail if they kept DuckDB's name `Ident`, which FQL's `ident` does not match."""
    sql = "SELECT i.id AS Ident, i.g FROM item AS i ORDER BY i.g LIMIT 1"  # one of g 0
    (kept,) = ranked.execute_sql(sql).rows  # the tied row DuckDB keeps, as Ident
    other_id = 3 - kept[0]  # the other of items 1 and 2
    other_tied_row = _returning(("ident", "g"), [(other_id, 0)])  # the IR's names
    monkeypatch.setattr(ranked, "execute_fql", other_tied_row)  # the other one

    result = run_script(sql, ranked)  # executes, then compares

    assert result.statuses[Stage.MATCH] is None  # another tied row, as valid
    assert result.error is None  # found among DuckDB's rows under the IR's names


def test_run_script_leaves_match_unmeasured_for_a_tied_row_fql_gives_as_a_decimal(
    scores: LoadedDataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    """DuckDB's tied row is the side whose float reads FQL's exact x as a float;
    would fail if FQL's Decimal were compared with DuckDB's float the other way."""
    sql = "SELECT s.g, s.x FROM score AS s ORDER BY s.g LIMIT 1"  # one of g 0
    (kept,) = scores.execute_sql(sql).rows  # the tied row DuckDB keeps
    other_x = Decimal("0.2") if kept[1] == 0.1 else Decimal("0.1")  # the other
    other_tied_row = _returning(("g", "x"), [(0, other_x)])  # FQL keeps it, exact
    monkeypatch.setattr(scores, "execute_fql", other_tied_row)  # the other one

    result = run_script(sql, scores)  # executes, then compares

    assert result.statuses[Stage.MATCH] is None  # another tied row, as valid
    assert result.error is None  # the Decimal matched DuckDB's float


def test_run_script_fails_the_comparison_for_duckdb_rows_out_of_order(
    two_prices: LoadedDataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Both sides are checked, so a wrong key position cannot pass unnoticed."""
    unsorted = _returning(("id",), [(1,), (2,)])  # ascending, under DESC
    monkeypatch.setattr(two_prices, "execute_sql", unsorted)  # stub DuckDB
    monkeypatch.setattr(two_prices, "execute_fql", unsorted)  # the same rows
    sql = "SELECT p.id FROM product AS p ORDER BY p.id DESC"  # 2, then 1

    result = run_script(sql, two_prices)  # executes, then compares

    assert result.statuses[Stage.MATCH] is False  # DuckDB's rows are not sorted
    assert result.error == (
        "ResultMismatch: the DuckDB rows are not in the ORDER BY order"
    )  # the side named


def test_run_script_leaves_match_unmeasured_for_a_limit_on_a_key_no_output_shows(
    ranked: LoadedDataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The key g is not selected, so a tie at the cut cannot be ruled out."""
    other_rows = _returning(("id",), [(1,), (3,)])  # differs from DuckDB's 1, 2
    monkeypatch.setattr(ranked, "execute_fql", other_rows)  # other rows
    sql = "SELECT i.id FROM item AS i ORDER BY i.g LIMIT 2"  # g is no output

    result = run_script(sql, ranked)  # executes, then compares

    assert result.statuses[Stage.MATCH] is None  # cannot tell
    assert result.statements[0].not_compared is not None  # says why


def test_run_script_fails_the_comparison_for_a_row_duckdb_lacks_under_a_hidden_key(
    ranked: LoadedDataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A key no output shows may hide a tie, but not a row DuckDB does not have;
    would pass wrongly if a hidden key excused any rows at all."""
    no_such_item = _returning(("id",), [(999,)])  # no item has id 999
    monkeypatch.setattr(ranked, "execute_fql", no_such_item)  # a made-up row
    sql = "SELECT i.id FROM item AS i ORDER BY i.g LIMIT 1"  # g is no output

    result = run_script(sql, ranked)  # executes, then compares

    assert result.statuses[Stage.MATCH] is False  # item 999 is no row of DuckDB
    assert result.statements[0].not_compared is None  # not excused by a tie
    assert result.error == (
        "ResultMismatch: the FQL row (999,) has no row of its own among DuckDB's "
        "rows without LIMIT and OFFSET"
    )  # the tie check ran and named the made-up row


def test_run_script_fails_the_comparison_without_a_tie_on_the_keys_an_output_shows(
    ranked: LoadedDataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A hidden key after a shown one decides nothing when the shown key never ties,
    so the full check's mismatch is reported; would report another reason if any
    hidden key were taken as a possible tie."""
    wrong_h = _returning(("id", "h"), [(1, 99)])  # DuckDB gives (1, 1)
    monkeypatch.setattr(ranked, "execute_fql", wrong_h)  # a wrong h
    sql = (
        "SELECT i.id, i.g + 1 AS h FROM item AS i "  # h is no ORDER BY key
        "ORDER BY i.id, i.g LIMIT 1"  # g is no output, and the ids never tie
    )

    result = run_script(sql, ranked)  # executes, then compares

    assert result.statuses[Stage.MATCH] is False  # no tie to excuse it
    assert result.error == "ResultMismatch: the rows differ"  # the full check's own


def test_run_script_matches_an_order_by_query_run_in_fql(
    two_prices: LoadedDataset,
) -> None:
    """The FQL of an ORDER BY query gives its rows in that order."""
    sql = "SELECT p.id FROM product AS p ORDER BY p.price DESC"  # 2, then 1

    result = run_script(sql, two_prices)  # executes, then compares

    assert result.statuses[Stage.MATCH] is True  # same rows, both sorted
    assert result.sql_result == "(2,)\n(1,)"  # DuckDB's order
    assert result.fql_result == "(2,)\n(1,)"  # FQL's order


def test_run_script_matches_an_average_over_decimals_that_duckdb_reads_as_float(
    two_prices: LoadedDataset,
) -> None:
    """DuckDB gives AVG over DECIMAL as DOUBLE, FQL keeps a `Decimal`: `check_matches`
    reads the Decimal as a float, and FQL's rows are shown as FQL gave them."""
    sql = "SELECT AVG(p.price) AS average FROM product AS p"  # 1.675

    result = run_script(sql, two_prices)  # executes, then compares

    assert result.statuses[Stage.MATCH] is True  # check_matches reads it as 1.675
    assert result.fql_result == "(Decimal('1.675'),)"  # shown as FQL gave it


def test_run_script_matches_a_ratio_that_duckdb_rounds_at_each_step(
    request: pytest.FixtureRequest,
) -> None:
    """DuckDB divides two DOUBLEs, FQL two Decimals: the last digit differs."""
    dataset = RATIO.open()  # a fresh copy
    request.addfinalizer(dataset.close)  # closed even when the run raises

    sql = "SELECT SUM(p.a) / SUM(p.b) AS r FROM p AS p"  # 99.32 / 605.70

    result = run_script(sql, dataset)  # executes, then compares

    assert result.statuses[Stage.MATCH] is True  # within the float tolerance
    assert result.sql_result == "(0.16397556546144954,)"  # DuckDB's digits
    assert (
        result.fql_result == "(Decimal('0.1639755654614495624896813604'),)"
    )  # FQL's exact quotient, shown as FQL gave it


@pytest.mark.parametrize(
    "fql_rows, matches",
    [
        ([(0,), (Decimal("0.5"),)], True),  # an int and a Decimal read as floats
        ([(0.0,), (0.5,)], True),  # floats stay floats
        ([(False,), (0.5,)], False),  # a bool is not read as a float
    ],
)
def test_run_script_reads_exact_numbers_as_floats_where_duckdb_gives_floats(
    fql_rows: list[tuple],
    matches: bool,
    one_title: LoadedDataset,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """As in `SUM(CASE ... THEN fl ELSE 0 END)` over no matching row: DuckDB gives
    0.0, FQL the int 0."""
    duckdb_floats = _returning(("n",), [(0.0,), (0.5,)])  # a DOUBLE column
    fql_exact = _returning(("n",), fql_rows)  # FQL's exact numbers
    monkeypatch.setattr(one_title, "execute_sql", duckdb_floats)  # stub DuckDB
    monkeypatch.setattr(one_title, "execute_fql", fql_exact)  # stub FQL
    sql = "SELECT t.id AS n FROM title AS t"  # any query naming one column n

    result = run_script(sql, one_title)  # executes, then compares

    assert result.statuses[Stage.MATCH] is matches  # by type after the reading


def test_run_script_reads_floats_in_a_column_whose_first_value_is_null(
    one_title: LoadedDataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each value is compared on its own, so a NULL in the first row does not stop
    the Decimal in the next row from being read as DuckDB's float."""
    duckdb_floats = _returning(("n",), [(None,), (0.5,)])  # NULL, then a DOUBLE
    fql_exact = _returning(("n",), [(None,), (Decimal("0.5"),)])  # exact
    monkeypatch.setattr(one_title, "execute_sql", duckdb_floats)  # stub DuckDB
    monkeypatch.setattr(one_title, "execute_fql", fql_exact)  # stub FQL
    sql = "SELECT t.id AS n FROM title AS t"  # any query naming one column n

    result = run_script(sql, one_title)  # executes, then compares

    assert result.statuses[Stage.MATCH] is True  # the Decimal was read as a float


def test_run_script_reads_an_int_beyond_the_float_range_as_infinity_where_duckdb_gives_floats(
    one_title: LoadedDataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An int too large for a float, in a column where DuckDB gives a float, is a
    mismatch, not a crash; would fail if the pipeline read it with `float()`, which
    raises OverflowError."""
    duckdb_float = _returning(("n",), [(1.0,)])  # a DOUBLE column
    fql_huge = _returning(("n",), [(10**400,)])  # an int beyond the float range
    monkeypatch.setattr(one_title, "execute_sql", duckdb_float)  # stub DuckDB
    monkeypatch.setattr(one_title, "execute_fql", fql_huge)  # stub FQL
    sql = "SELECT t.id AS n FROM title AS t"  # any query naming one column n

    result = run_script(sql, one_title)  # executes, then compares, without raising

    assert result.statuses[Stage.MATCH] is False  # 10**400 reads as infinity, not 1.0
    assert result.fql_result == f"({10**400!r},)"  # shown as FQL gave it, an int


def test_run_script_matches_an_integral_decimal_where_duckdb_gives_an_int(
    one_title: LoadedDataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An int and an integral Decimal are one exact number in both engines."""
    decimal_year = _returning(("production_year",), [(Decimal("1999"),)])  # exact
    monkeypatch.setattr(one_title, "execute_fql", decimal_year)  # a Decimal result
    sql = "SELECT t.production_year FROM title AS t"  # DuckDB gives 1999 as an int

    result = run_script(sql, one_title)  # executes, then compares

    assert result.statuses[Stage.MATCH] is True  # matched by value
    assert result.fql_result == "(Decimal('1999'),)"  # shown as FQL gives it


@pytest.mark.parametrize(
    "sql, sql_result",
    [
        ("SELECT COUNT(*) FROM title AS t", "(1,)"),  # DuckDB names it count_star()
        ("SELECT T.Production_Year FROM Title AS T", "(1999,)"),  # mixed case
        ("SELECT t.id AS at FROM title AS t", "(1,)"),  # a DuckDB keyword as alias
        ("SELECT at.id FROM title at", "(1,)"),  # a DuckDB keyword as table alias
        (
            "SELECT *, t.production_year + 1 FROM title AS t",
            "(1, 1999, 2000)",
        ),  # DuckDB numbers the expression before expanding *, the optimizer after
    ],
)
def test_run_script_matches_with_the_output_names_of_the_ir(
    sql: str, sql_result: str, one_title: LoadedDataset
) -> None:
    """DuckDB's columns get, by position, the names of the query's outputs in the IR,
    which FQL uses too, so both sides name their columns alike."""
    result = run_script(sql, one_title)  # executes, then compares

    assert result.error is None  # DuckDB ran the reference SQL
    assert result.statuses[Stage.MATCH] is True  # the columns aligned by name
    assert result.sql_result == sql_result  # the reference read the one title


def test_run_script_matches_an_aggregate_selected_after_an_output_computed_from_it(
    one_title: LoadedDataset,
) -> None:
    """An aggregate that an output selects by itself takes that output's name, so no
    helper column is left over."""
    sql = """SELECT COUNT(*) + 1 AS c, COUNT(*) AS "it's" FROM title AS t"""  # c first

    result = run_script(sql, one_title)  # executes, then compares

    assert result.error is None  # no stage failed
    assert result.statuses[Stage.MATCH] is True  # FQL has the columns c and it's only
    assert result.fql_result == "(2, 1)"  # one title: c is 1 + 1, it's is the count 1


def test_run_script_leaves_match_unmeasured_for_a_write(
    one_title: LoadedDataset,
) -> None:
    """A write gives no rows to compare; a query after it compares its effect."""
    insert = "INSERT INTO title (id, production_year) VALUES (2, 2005)"  # a new row
    query = "SELECT t.id FROM title AS t"  # reads the written table

    write_only = run_script(insert, one_title)  # the write alone
    write_then_read = run_script(
        f"INSERT INTO title (id, production_year) VALUES (3, 2010); {query}",
        one_title,
    )  # a write, then a query of its effect

    assert write_only.statuses[Stage.EXECUTE] is True  # both sides ran the write
    assert write_only.statuses[Stage.MATCH] is None  # but nothing was compared
    write_result = write_only.statements[0]  # the one statement
    assert write_result.not_compared == "a write gives no rows"  # says why
    assert write_then_read.statements[1].statuses[Stage.MATCH] is True  # the query
    assert write_then_read.statuses[Stage.MATCH] is True  # the write does not weaken it
    assert write_then_read.sql_result == "(1,)\n(2,)\n(3,)"  # both writes are read


def test_run_script_runs_ddl_writes_and_queries_on_data(
    one_title: LoadedDataset,
) -> None:
    """A table the script creates is written, read and dropped on both sides."""
    script = (
        "CREATE TABLE genre (id INTEGER PRIMARY KEY, label VARCHAR(20)); "
        "INSERT INTO genre (id, label) VALUES (1, 'noir'); "
        "SELECT g.label FROM genre AS g; "
        "DROP TABLE genre; "
        "SELECT t.id FROM title AS t"
    )  # DDL, a write, a query, DDL, a query

    result = run_script(script, one_title)  # executes, then compares

    assert len(result.statements) == 5  # every statement ran
    assert result.statuses[Stage.MATCH] is True  # both queries matched
    assert result.sql_result == "('noir',)\n(1,)"  # the new row, then the title
    assert "genre" not in one_title.schema().primary_keys  # dropped on DuckDB's side


def test_run_script_joins_each_output_of_its_statements_in_script_order(
    one_title: LoadedDataset,
) -> None:
    """The FQL lines follow each other; the optimized SQL ends each statement with `;`."""
    script = "SELECT t.id FROM title AS t; SELECT t.production_year FROM title AS t"  # two queries

    result = run_script(script, one_title)  # two passing queries

    first, second = result.statements  # one result per statement
    assert result.fql == f"{first.fql}\n{second.fql}"  # one FQL line each
    assert result.optimized_sql == (
        f"{first.optimized_sql};\n{second.optimized_sql}"
    )  # SQL statements separated as in a script
    assert result.sql_result == "(1,)\n(1999,)"  # both reference results, in order
    assert result.fql_result == "(1,)\n(1999,)"  # both FQL results, in order
    assert result.error is None  # no statement failed


@pytest.mark.parametrize(
    "script, mutates",
    [
        ("SELECT t.id FROM title AS t", False),  # a query writes nothing
        ("INSERT INTO title (id, production_year) VALUES (2, 2005)", True),  # DML
        ("SELECT t.id FROM title AS t; DROP TABLE title", True),  # one write suffices
        (  # counted even when a later statement fails (views are unsupported)
            "DROP TABLE title; CREATE VIEW v AS SELECT 1 AS x",
            True,
        ),
        (  # adds the computed attribute to the stored tuples
            "SELECT *, t.production_year + 1 FROM title AS t",
            True,
        ),
        ("SELECT FROM", False),  # a script that does not parse ran nothing
    ],
)
def test_run_script_mutates_when_an_executed_statement_may_change_the_data(
    script: str, mutates: bool, one_title: LoadedDataset
) -> None:
    """A caller throws the dataset away once a write or a computed attribute ran."""
    result = run_script(script, one_title)  # executes on both backends

    assert result.mutates is mutates  # the aggregate over the statements


def test_run_script_mutates_when_a_write_fails_halfway(
    one_title: LoadedDataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A write that fails while it runs may have written part of its rows; would not
    count it if `mutates` were set only after the FQL ran."""
    monkeypatch.setattr(
        one_title, "execute_fql", _raise_fql_execution_failed
    )  # the write fails halfway
    insert = "INSERT INTO title (id, production_year) VALUES (2, 2005)"  # a write

    result = run_script(insert, one_title)  # executes, which fails

    assert result.statuses[Stage.EXECUTE] is False  # the FQL failed
    assert result.mutates is True  # the caller still throws the dataset away


def test_run_script_shows_no_file_content_that_the_optimizer_dropped(
    tmp_path: Path, request: pytest.FixtureRequest
) -> None:
    """FQL runs the optimized SQL, DuckDB the input SQL: a file named as a table in
    a subquery the optimizer drops must not reach DuckDB's error message."""
    secret = tmp_path / "secret.csv"  # a local file named as a table
    secret.write_text("id,kind\n1,SECRET\n")  # a column the dataset also has
    path = secret.as_posix()  # DuckDB takes forward slashes
    sql = (
        "SELECT kind FROM kind_type WHERE 1 = 1 OR EXISTS "
        f'(SELECT 1 FROM "{path}" WHERE CAST(kind AS INT) = 1)'
    )  # `1 = 1 OR ...` lets the optimizer drop the subquery
    dataset = DATASETS["movies"].open()  # a private copy
    request.addfinalizer(dataset.close)  # closed even when the run raises

    result = run_script(sql, dataset)  # FQL runs, then DuckDB

    assert result.statuses[Stage.EXECUTE] is True  # FQL never saw the file
    assert result.statuses[Stage.MATCH] is False  # DuckDB refused to read it
    assert "PermissionException" in result.error  # file access is off
    assert "SECRET" not in result.error  # the content did not leak


def test_run_live_script_unknown_key_raises_KeyError(live: LiveDatasets) -> None:
    """Naming a dataset `live` does not define is a caller bug."""

    with pytest.raises(KeyError):  # no such definition
        run_live_script(live, "nope", "SELECT 1")  # raises


@pytest.mark.parametrize(
    "exception_type",
    [AttributeError, KeyboardInterrupt],  # a bug, and Ctrl-C, which is no Exception
)
def test_run_live_script_discards_the_dataset_when_the_run_raises(
    exception_type: type[BaseException],
    live: LiveDatasets,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A run that stops halfway may have written: the next run gets a fresh copy;
    would keep the dataset after Ctrl-C if only an `Exception` discarded it."""
    before = live.get("one_title")  # the dataset of the failing run

    def raise_it(*args: Any) -> NoReturn:
        """Stands in for a stage that stops the run."""
        raise exception_type("stopped")  # neither is a stage failure

    monkeypatch.setattr(run, "parse_statement", raise_it)  # stops at PARSE_IR

    with pytest.raises(exception_type):  # the exception reaches the caller
        run_live_script(live, "one_title", "SELECT t.id FROM title AS t")  # raises

    assert live.get("one_title") is not before  # reopened
    with pytest.raises(DatasetClosed):  # the old copy was closed
        before.schema()  # unusable


def test_run_live_script_replaces_a_dataset_a_caller_closed(
    live: LiveDatasets,
) -> None:
    """A closed dataset fails one run, and the next run gets a fresh copy."""
    live.get("one_title").close()  # a caller closed the shared dataset
    sql = "SELECT t.id FROM title AS t"  # any query

    with pytest.raises(DatasetClosed):  # the caller's error
        run_live_script(live, "one_title", sql)  # raises
    result = run_live_script(live, "one_title", sql)  # the next run

    assert result.statuses[Stage.MATCH] is True  # ran on a fresh copy


def test_run_live_script_keeps_a_dataset_a_query_ran_on(live: LiveDatasets) -> None:
    """A query changes nothing, so the dataset it ran on serves the next run."""
    before = live.get("one_title")  # the dataset before the run
    sql = "SELECT t.production_year FROM title t"  # a query

    result = run_live_script(live, "one_title", sql)  # runs on `before`

    assert result.statuses[Stage.MATCH] is True  # it ran through every stage
    assert live.get("one_title") is before  # not reopened: nothing was written


def test_run_live_script_keeps_a_dataset_a_write_was_only_rendered_for(
    live: LiveDatasets,
) -> None:
    """With `render_only` nothing is written, so nothing needs a reload."""
    before = live.get("one_title")  # the dataset before the run
    insert = "INSERT INTO title (id, production_year) VALUES (2, 2005)"  # a write

    run_live_script(live, "one_title", insert, render_only=True)  # FQL only

    assert live.get("one_title") is before  # not reopened


def test_run_live_script_discards_a_dataset_a_script_wrote_to(
    live: LiveDatasets,
) -> None:
    """A mutating script's dataset is discarded, so the next run sees none of its
    writes."""
    written = live.get("one_title")  # the dataset the script will write to
    insert = "INSERT INTO title (id, production_year) VALUES (2, 2005)"  # a new row
    count_sql = "SELECT COUNT(*) AS n FROM title AS t"  # how many titles now

    result = run_live_script(live, "one_title", insert)  # the write
    count = run_live_script(live, "one_title", count_sql)  # on a fresh copy

    assert result.mutates is True  # the INSERT marks the script as mutating
    assert count.fql_result == "(1,)"  # the fresh copy holds only the seed row
    with pytest.raises(DatasetClosed):  # run_live_script discarded the copy
        written.schema()  # the written copy is unusable


def test_run_live_script_discards_a_dataset_a_computed_output_changed(
    live: LiveDatasets,
) -> None:
    """A computed output is added to the stored tuples, so the next run must not
    see them."""
    before = live.get("one_title")  # the dataset the query runs on
    sql = "SELECT *, t.production_year + 1 FROM title AS t"  # a computed output

    result = run_live_script(live, "one_title", sql)  # adds _col_2 to the tuples
    after = live.get("one_title")  # the dataset of the next run

    assert result.statuses[Stage.MATCH] is True  # the query itself matched
    assert after is not before  # reopened, without the computed attribute
