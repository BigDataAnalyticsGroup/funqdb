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

"""The rewrites before the parser: factoring shared conjuncts out of a disjunction,
the type checks as an optimizer rule, and the optimizer rules the pipeline keeps."""

from dataclasses import dataclass

import duckdb
import pytest
import sqlglot
from sqlglot import exp
from sqlglot.optimizer.optimizer import optimize
from sqlglot.optimizer.qualify import qualify
from sqlglot.schema import MappingSchema

from benchmarks.tools.limitations import Limitation, UnsupportedSql
from benchmarks.tools.sql.optimization import (
    OPTIMIZER_DIALECT,
    OPTIMIZER_RULES,
    factor_common_conjuncts,
    ill_typed_sql_rule,
    quoted_schema,
)


def factored_where(predicate: str) -> str:
    """`predicate` as a WHERE clause, factored and rendered back to SQL."""
    ast = sqlglot.parse_one(f"SELECT 1 FROM t WHERE {predicate}")  # one WHERE clause
    factored = factor_common_conjuncts(ast)  # the member under test
    return factored.args["where"].this.sql()  # the predicate alone, as SQL text


@dataclass(frozen=True, order=True)
class PkLk:
    """One result row of a query over the tables l and p: p's key and l's key."""

    pk: int
    lk: int


def rows_from_l_and_p(sql: str) -> list[PkLk]:
    """The rows DuckDB returns for `sql` (which selects `p.pk, l.lk`), sorted, from
    the tables l(lk) = {1, 7} and p(pk, size) = {(1, 9), (3, 2)} in a fresh
    in-memory database."""
    with duckdb.connect() as connection:  # in memory, closed after use
        connection.execute("CREATE TABLE l (lk INT)")  # one key column
        connection.execute("INSERT INTO l VALUES (1), (7)")  # 1 matches p, 7 does not
        connection.execute("CREATE TABLE p (pk INT, size INT)")  # a key and a size
        connection.execute("INSERT INTO p VALUES (1, 9), (3, 2)")  # 2 in 1..3, 9 not
        rows = connection.execute(sql).fetchall()  # each row as (pk, lk)
    return sorted(PkLk(*row) for row in rows)  # sorted: SQL sets no order


def test_factor_common_conjuncts_leaves_a_disjunction_without_a_shared_conjunct_alone():
    """With nothing in common there is nothing to lift, so the predicate is
    returned unchanged."""
    assert (  # branches share no conjunct
        factored_where("(a AND x) OR (b AND y)") == "(a AND x) OR (b AND y)"
    )


def test_factor_common_conjuncts_lifts_a_conjunct_shared_by_both_branches():
    """The conjunct both branches carry moves in front of the disjunction."""
    assert factored_where("(a AND x) OR (a AND y)") == "a AND (x OR y)"  # a is shared


def test_factor_common_conjuncts_collapses_a_branch_of_only_shared_conjuncts():
    """`(a AND x) OR a` is `a`: the bare branch is implied by the other, so the
    disjunction collapses to the shared conjuncts alone."""
    assert factored_where("(a AND x) OR a") == "a"  # absorption law


def test_factor_common_conjuncts_matches_conjuncts_in_any_order():
    """Conjuncts are matched structurally, not positionally: the branches are the
    same predicate written in either order, so both lift and nothing remains."""
    assert factored_where("(a AND x) OR (x AND a)") == "a AND x"  # same set, reordered


def test_factor_common_conjuncts_matches_a_comparison_with_swapped_operands():
    """`b = a` is `a = b`; the first branch's way of writing it is the one lifted."""
    assert (  # fails if compared as written, or if a = b lifts instead of b = a
        factored_where("(b = a AND x) OR (a = b AND y)") == "b = a AND (x OR y)"
    )


def test_factor_common_conjuncts_matches_a_comparison_flipped_in_direction():
    """`b > a` is `a < b`: the operator flips with its operands."""
    assert (  # fails if only the operands of = are put in order
        factored_where("(a < b AND x) OR (b > a AND y)") == "a < b AND (x OR y)"
    )


def test_factor_common_conjuncts_lifts_the_first_of_two_alike_conjuncts_in_a_branch():
    """`b = a` and `a = b` in the first branch are one conjunct; the first one lifts."""
    assert (  # fails if the later of the two alike conjuncts is kept
        factored_where("(b = a AND a = b AND x) OR (a = b AND y)")
        == "b = a AND (x OR y)"
    )


def test_factor_common_conjuncts_keeps_a_remainder_as_written_and_once():
    """What stays in a branch keeps its spelling, and alike conjuncts there stay once."""
    assert (  # fails if the remainder is built from simplified text, or keeps b = c
        factored_where("(a AND c = b AND b = c) OR (a AND y)") == "a AND (c = b OR y)"
    )


def test_factor_common_conjuncts_keeps_a_comparison_and_its_reverse_apart():
    """`a < b` and `b < a` are different conjuncts, so nothing is lifted."""
    assert (  # fails if the operands are put in order without flipping the operator
        factored_where("(a < b AND x) OR (b < a AND y)")
        == "(a < b AND x) OR (b < a AND y)"
    )


def test_factor_common_conjuncts_matches_what_simplify_folds_alike():
    """`simplify` folds `1 + 1` into `2`, so `x = 1 + 1` and `x = 2` match too."""
    assert (  # pins sqlglot's folding: fails if an upgrade stops writing both alike
        factored_where("(x = 1 + 1 AND p) OR (x = 2 AND q)") == "x = 1 + 1 AND (p OR q)"
    )


def test_factor_common_conjuncts_matches_float_arithmetic_that_simplify_folds():
    """A known hazard (see `_simplified_sql`): `simplify` folds `x + 0.1 = 0.3` into
    `x = 0.2` without knowing the type of `x`, so the two match, although for a DOUBLE
    `x` they differ, as 0.3 - 0.1 is not exactly 0.2 in floating point."""
    assert (  # pins the hazard: once matching knows types, this test must change
        factored_where("(x + 0.1 = 0.3 AND p) OR (x = 0.2 AND q)")
        == "x + 0.1 = 0.3 AND (p OR q)"
    )


def test_factor_common_conjuncts_does_not_match_a_qualified_and_an_unqualified_column():
    """Columns compare as written; in `OPTIMIZER_RULES`, `qualify` runs first."""
    assert (  # alone, the rule does not know that a is t.a
        factored_where("(t.a = 1 AND x) OR (a = 1 AND y)")
        == "(t.a = 1 AND x) OR (a = 1 AND y)"
    )


def test_factor_common_conjuncts_keeps_a_conjunct_missing_from_one_branch_in_place():
    """Only the intersection of the branches lifts: `b` is in two of three and stays."""
    assert (  # only a is shared; b must not be lifted out
        factored_where("(a AND b AND x) OR (a AND b AND y) OR (a AND z)")
        == "a AND ((b AND x) OR (b AND y) OR z)"
    )


def test_factor_common_conjuncts_lifts_every_shared_conjunct_across_all_branches():
    """Every shared conjunct lifts, leaving each branch only what is unique to it."""
    assert (  # a and b are in all three branches, x/y/z in one each
        factored_where("(a AND b AND x) OR (a AND b AND y) OR (a AND b AND z)")
        == "a AND b AND (x OR y OR z)"
    )


def test_factor_common_conjuncts_factors_a_disjunction_nested_under_a_conjunction():
    """Factoring reaches disjunctions anywhere in the tree, not just at the root
    of the WHERE clause."""
    assert (  # the inner Or is factored while the outer z is untouched
        factored_where("z AND ((a AND x) OR (a AND y))") == "z AND (a AND (x OR y))"
    )


def test_factor_common_conjuncts_factors_a_disjunction_inside_a_factored_one():
    """The inner disjunction is factored before the outer one moves it into a new node."""
    assert (  # a lifts out of the outer Or, b out of the inner one
        factored_where("(a AND ((b AND x) OR (b AND y))) OR (a AND z)")
        == "a AND ((b AND (x OR y)) OR z)"
    )


def test_factor_common_conjuncts_factors_a_disjunction_at_the_root():
    """A disjunction handed in directly is factored and returned as the new root."""
    ast = sqlglot.parse_one("(a AND x) OR (a AND y)")  # no statement around it

    factored = factor_common_conjuncts(ast)  # the member under test

    assert factored.sql() == "a AND (x OR y)"  # the replacement, not the old root


def test_factor_common_conjuncts_keeps_literals_that_differ_in_case_apart():
    """sqlglot's equality ignores the case of N'...', but the values differ."""
    assert (  # nothing shared: lifting the name would lose the rows of 'foo'
        factored_where("(t.name = N'Foo' AND t.x = 1) OR (t.name = N'foo' AND t.y = 2)")
        == "(t.name = N'Foo' AND t.x = 1) OR (t.name = N'foo' AND t.y = 2)"
    )


def test_ill_typed_sql_rule_rejects_what_a_later_rule_would_coerce():
    """It runs after `qualify`, which gives `d` its table and type, and before
    `canonicalize`, which would read this text as a date."""
    ast = sqlglot.parse_one("SELECT t.id FROM t WHERE d = '2020-01-01'")  # unqualified
    columns = {"t": {"id": "INT", "d": "DATE"}}  # d is typed DATE

    with pytest.raises(UnsupportedSql) as raised:  # as the pipeline optimizes it
        optimize(
            ast, schema=columns, dialect=OPTIMIZER_DIALECT, rules=OPTIMIZER_RULES
        )  # raises

    assert raised.value.limitation is Limitation.DIALECT_SPECIFIC  # the catalog entry


def test_ill_typed_sql_rule_rejects_a_sub_day_shift_a_later_rule_would_fold():
    """`simplify` folds such an INTERVAL into a literal, so the check must run first."""
    ast = sqlglot.parse_one(
        "SELECT t.id FROM t WHERE DATE '1995-03-01' + INTERVAL '1' HOUR < t.d"
    )  # a constant shift
    columns = {"t": {"id": "INT", "d": "DATE"}}  # d is typed DATE

    with pytest.raises(UnsupportedSql) as raised:  # as the pipeline optimizes it
        optimize(
            ast, schema=columns, dialect=OPTIMIZER_DIALECT, rules=OPTIMIZER_RULES
        )  # raises

    assert raised.value.limitation is Limitation.DIALECT_SPECIFIC  # the catalog entry


def test_ill_typed_sql_rule_leaves_the_statement_unchanged():
    """The check types a copy, so the optimizer's later rules see the statement as
    `qualify` left it: the same object, still untyped."""
    ast = sqlglot.parse_one(
        "SELECT t.id FROM t WHERE t.d + INTERVAL '1' DAY < DATE '1995-03-01'"
    )  # whole days shift a date exactly, so the check passes
    schema = MappingSchema({"t": {"id": "INT", "d": "DATE"}})  # d is typed DATE
    qualified = qualify(ast, schema=schema, dialect=OPTIMIZER_DIALECT)  # as rule 1

    checked = ill_typed_sql_rule(qualified, schema, OPTIMIZER_DIALECT)  # no raise
    column = checked.find(exp.Column)  # any column of the statement

    assert checked is qualified  # handed on unchanged
    assert column.type is None  # the types went onto the copy only


def test_optimizer_dialect_resolves_names_case_insensitively():
    """Upper-case names in the query still find the lower-case schema names."""
    ast = sqlglot.parse_one("SELECT T.ID FROM T")  # the names in upper case
    columns = {"t": {"id": "INT"}}  # the schema in lower case

    optimized = optimize(
        ast, schema=columns, dialect=OPTIMIZER_DIALECT, rules=OPTIMIZER_RULES
    )  # as the pipeline optimizes a query

    assert (  # normalized to the schema names; snowflake would give "T"."ID"
        optimized.sql() == 'SELECT "t"."id" AS "id" FROM "t" AS "t"'
    )


def test_optimizer_dialect_types_a_timestamp_column_as_duckdb_does():
    """A TIMESTAMP column is typed TIMESTAMPNTZ, as DuckDB reads TIMESTAMP as a datetime
    without time zone. The sqlglot type name guards the dialect setting: sqlite would
    type the column TIMESTAMP."""
    ast = sqlglot.parse_one("SELECT t.shown FROM t")  # one datetime column
    columns = {"t": {"shown": "TIMESTAMP"}}  # declared as plain TIMESTAMP

    optimized = optimize(
        ast, schema=columns, dialect=OPTIMIZER_DIALECT, rules=OPTIMIZER_RULES
    )  # as the pipeline optimizes a query, typing included
    selected_type = optimized.selects[0].type.this  # the type of the one output

    assert (  # sqlite would type it TIMESTAMP
        selected_type is exp.DataType.Type.TIMESTAMPNTZ
    )


def test_optimizer_rules_keep_a_subquery_and_the_join_order_without_two_rules():
    """Without `optimize_joins`, which would raise a `Cycle error` here, and without
    `unnest_subqueries`, which would turn the IN into a join."""
    ast = sqlglot.parse_one(
        "SELECT a.id FROM a JOIN b ON a.id = b.id AND b.x IN (SELECT d.x FROM d) "
        "JOIN d ON b.id = d.id"
    )  # the subquery's alias d is also the outer table joined after b
    columns = {name: {"id": "INT", "x": "INT"} for name in ("a", "b", "d")}  # typed

    optimized = optimize(
        ast, schema=columns, dialect=OPTIMIZER_DIALECT, rules=OPTIMIZER_RULES
    )  # as the pipeline optimizes a query; no Cycle error
    joined = [join.alias_or_name for join in optimized.args["joins"]]  # in order
    subquery_holder = optimized.find(exp.In).find_ancestor(exp.Join)  # its ON

    assert joined == ["b", "d"]  # both outer joins kept, as declared
    assert subquery_holder.alias_or_name == "b"  # the IN stays in b's ON


def test_optimizer_rules_keep_a_star_of_a_table_without_columns():
    """sqlglot 30.21 and later raise here, so pyproject.toml pins 30.20."""
    ast = sqlglot.parse_one("SELECT * FROM t")  # no SQL columns known for t

    optimized = optimize(
        ast, schema={}, dialect=OPTIMIZER_DIALECT, rules=OPTIMIZER_RULES
    )  # raises "requires star-free selections" from 30.21 on

    assert optimized.find(exp.Star) is not None  # the star stays unexpanded


@pytest.mark.parametrize(
    "first_equality",
    [
        "p.pk = l.lk",  # written as the other branches write it
        "pk = lk",  # unqualified: matches only after `qualify`
        "P.pk = L.lk",  # other case: matches only after `qualify`
    ],
)
def test_optimizer_rules_lift_a_join_equality_out_of_an_or_too_large_for_cnf(
    first_equality: str,
) -> None:
    """As in TPC-H Q19: `normalize` leaves this OR alone, so only
    `factor_common_conjuncts` makes the join equality a conjunct, also when
    one branch spells it otherwise."""
    branches = [
        f"({equality} AND p.brand = '{brand}' AND l.qty >= {low} AND l.qty <= {low + 10} "
        f"AND p.size BETWEEN 1 AND {size} AND l.mode IN ('air', 'reg air'))"
        for equality, brand, low, size in (
            (first_equality, "a", 1, 5),
            ("p.pk = l.lk", "b", 10, 10),
            ("p.pk = l.lk", "c", 20, 15),
        )
    ]  # three branches that share the equality and the IN, and differ elsewhere
    where = " OR ".join(branches)  # the OR of TPC-H Q19's shape
    ast = sqlglot.parse_one(f"SELECT l.qty FROM l, p WHERE {where}")  # as written
    columns = {
        "p": {"pk": "INT", "brand": "TEXT", "size": "INT"},
        "l": {"lk": "INT", "qty": "INT", "mode": "TEXT"},
    }  # typed, so the type checks pass; distinct key names, so `pk = lk` resolves

    optimized = optimize(
        ast, schema=columns, dialect=OPTIMIZER_DIALECT, rules=OPTIMIZER_RULES
    )  # as the pipeline optimizes a query
    equalities = [
        eq for eq in optimized.find_all(exp.EQ) if isinstance(eq.expression, exp.Column)
    ]  # the comparisons of two columns: only the join equality

    assert len(equalities) == 1  # lifted once out of the three branches
    assert equalities[0].find_ancestor(exp.Or) is None  # a conjunct, outside every OR


@pytest.mark.parametrize(
    "sql",
    [
        pytest.param(
            "SELECT p.pk, l.lk FROM l, p "
            "WHERE p.size BETWEEN 1 AND 3 OR p.pk = l.lk",
            id="comma-join",
        ),  # the OR in WHERE, over a comma join
        pytest.param(
            "SELECT p.pk, l.lk FROM l JOIN p "
            "ON p.size BETWEEN 1 AND 3 OR p.pk = l.lk",
            id="join-on",
        ),  # the OR already in p's ON
        pytest.param(
            "SELECT p.pk, l.lk FROM l JOIN p ON TRUE "
            "WHERE p.size BETWEEN 1 AND 3 OR p.pk = l.lk",
            id="join-on-true",
        ),  # the OR in WHERE, over an explicit JOIN
        pytest.param(
            "SELECT p.pk, l.lk FROM l CROSS JOIN p "
            "WHERE p.size BETWEEN 1 AND 3 OR p.pk = l.lk",
            id="cross-join",
        ),  # the OR in WHERE, over a CROSS JOIN
    ],
)
def test_optimizer_rules_keep_the_rows_of_an_or_branch_that_joins_two_tables(
    sql: str,
) -> None:
    """The optimized query keeps every row that either branch of the OR keeps.

      l: lk     p: pk  size
         1          1     9
         7          3     2

      pair (pk, lk)   size in 1..3   pk = lk   kept
      (1, 1)          no             yes       yes
      (1, 7)          no             no        no
      (3, 1)          yes            no        yes
      (3, 7)          yes            no        yes

    This failed while sqlglot's `pushdown_predicates` was in `OPTIMIZER_RULES`: the
    OR ends up in p's join condition, and the rule then pushes only
    `p.size BETWEEN 1 AND 3` down onto p as a filter, skipping the branch
    `p.pk = l.lk` as it also names l. So p's row (1, 9) is gone before the join,
    and the row (1, 1), which only that branch keeps, is lost: DuckDB returns
    [(3, 1), (3, 7)] for the optimized SQL instead of [(1, 1), (3, 1), (3, 7)].
    BETWEEN matters: sqlglot splits it into `<=` AND `>=`, and only such a
    conjunction in a branch takes the faulty path."""
    ast = sqlglot.parse_one(sql)  # as written
    columns = {"l": {"lk": "INT"}, "p": {"pk": "INT", "size": "INT"}}  # typed
    kept = [PkLk(1, 1), PkLk(3, 1), PkLk(3, 7)]  # the rows the table marks kept

    optimized = optimize(
        ast, schema=columns, dialect=OPTIMIZER_DIALECT, rules=OPTIMIZER_RULES
    )  # as the pipeline optimizes a query
    optimized_sql = optimized.sql(dialect=OPTIMIZER_DIALECT)  # as DuckDB reads it

    assert rows_from_l_and_p(sql) == kept  # SQL's own answer matches the table
    assert rows_from_l_and_p(optimized_sql) == kept  # fails if (1, 1) is lost


@pytest.mark.parametrize(
    "where",
    [
        "t.title = 5",  # ill-typed as written
        "(t.qty > 1 AND t.title = 5) OR t.qty > 1",  # in a branch that factoring absorbs
        # a sub-day shift that factoring would drop as a later spelling of the CAST
        "(t.d >= CAST('2020-01-01 01:00:00' AS DATE) AND t.qty > 1) "
        "OR (DATE '2020-01-01' + INTERVAL '1' HOUR <= t.d AND t.qty < 0)",
    ],
)
def test_optimizer_rules_check_types_before_factoring(where: str) -> None:
    """The type checks see every branch as written, also one that factoring drops."""
    columns = {
        "t": {"id": "INT", "qty": "INT", "title": "TEXT", "d": "DATE"}
    }  # TEXT title, DATE d
    ast = sqlglot.parse_one(f"SELECT t.id FROM t WHERE {where}")  # as written

    with pytest.raises(UnsupportedSql):  # TEXT against INT, or a sub-day shift
        optimize(
            ast, schema=columns, dialect=OPTIMIZER_DIALECT, rules=OPTIMIZER_RULES
        )  # the pipeline's rules, in order


def test_quoted_schema_keeps_the_quotes_of_a_column_name():
    """sqlglot reads a plain key as SQL, so `"quoted"` would become `quoted`."""
    columns = {"t": {"id": "INT", '"quoted"': "INT"}}  # a name with quotes in it
    ast = sqlglot.parse_one("SELECT * FROM t")  # the star expands to both columns

    schema = quoted_schema(columns)  # the member under test
    optimized = optimize(
        ast, schema=schema, dialect=OPTIMIZER_DIALECT, rules=OPTIMIZER_RULES
    )  # as the pipeline optimizes a query
    names = [column.alias_or_name for column in optimized.selects]  # the outputs

    assert names == ["id", '"quoted"']  # the quotes kept, not stripped


def test_quoted_schema_still_matches_names_case_insensitively():
    """A quoted key would match only its own case in a case-sensitive dialect."""
    columns = {"Orders": {"First Name": "TEXT"}}  # names in mixed case
    ast = sqlglot.parse_one('SELECT "first name" FROM orders')  # written in lower case

    schema = quoted_schema(columns)  # the member under test
    optimized = optimize(
        ast, schema=schema, dialect=OPTIMIZER_DIALECT, rules=OPTIMIZER_RULES
    )  # resolves the column, or raises an unknown-column error
    column = optimized.find(exp.Column)  # the one column read

    assert column.type.this is exp.DataType.Type.TEXT  # typed from the schema
