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

"""The ORDER BY of a query as result positions: which keys are outputs, whether
rows are sorted, and whether rows tie at a LIMIT cut."""

import pytest
import sqlglot
from sqlglot.optimizer.optimizer import optimize

from benchmarks.datasets.query_result import QueryResult
from benchmarks.datasets.schema import PrimaryKey, Schema
from benchmarks.tools.ir.query import Limit, Query
from benchmarks.tools.parse.statement_parser import parse_statement
from benchmarks.tools.pipeline.row_order import RowOrder, SortKey
from benchmarks.tools.sql.optimization import (
    OPTIMIZER_DIALECT,
    OPTIMIZER_RULES,
    quoted_schema,
)

SCHEMA = Schema(
    references={},
    primary_keys={"t": PrimaryKey.of("id")},
    columns={"t": {"id": "INTEGER", "g": "INTEGER", "qty": "INTEGER"}},
)  # the one table below


def _order_of(sql: str) -> RowOrder:
    """The `RowOrder` of the IR that the pipeline parses `sql` into."""
    ast = sqlglot.parse_one(sql)  # as written
    columns = quoted_schema(SCHEMA.columns)  # each name read as written
    optimized = optimize(
        ast, schema=columns, dialect=OPTIMIZER_DIALECT, rules=OPTIMIZER_RULES
    )  # as the pipeline optimizes it
    query = parse_statement(optimized, SCHEMA)  # the IR
    assert isinstance(query, Query)  # a query
    return RowOrder.of(query)  # the member under test


ASCENDING = RowOrder((SortKey(0, False),))  # by column 0, NULLs first
DESCENDING = RowOrder((SortKey(0, True),))  # by column 0, NULLs last


@pytest.mark.parametrize(
    "sql, keys",
    [
        ("SELECT t.id FROM t", ()),  # no ORDER BY, no key
        (
            "SELECT t.id, t.g FROM t ORDER BY t.g DESC",
            (SortKey(1, True),),
        ),  # a selected column
        (
            "SELECT t.id AS x FROM t ORDER BY x",
            (SortKey(0, False),),
        ),  # an output alias
        (
            "SELECT t.id, t.qty + 1 FROM t ORDER BY 2",
            (SortKey(1, False),),
        ),  # a position, which the optimizer turns into the alias
        (
            "SELECT t.qty + 1 AS q FROM t ORDER BY t.qty + 1",
            (SortKey(0, False),),
        ),  # the selected expression repeated
        (
            "SELECT t.id, t.id AS y FROM t ORDER BY y",
            (SortKey(0, False),),
        ),  # a copy: the first output of the same column
        (
            "SELECT t.g, COUNT(*) AS n FROM t GROUP BY t.g ORDER BY COUNT(*) DESC",
            (SortKey(1, True),),
        ),  # an aggregate the optimizer names by its alias
    ],
)
def test_RowOrder_of_maps_each_key_to_its_output_position(
    sql: str, keys: tuple[SortKey, ...]
) -> None:
    """Every key here is an output, so each one maps to its position."""
    order = _order_of(sql)  # the order of the optimized query

    assert order.keys == keys  # the positions, directions and NULL places


def test_RowOrder_of_stops_at_the_first_key_that_is_no_output() -> None:
    """Only the keys before the first one that is not selected are kept, as only
    that prefix can be seen in the rows; t.qty after the hidden t.g is left out."""
    order = _order_of("SELECT t.id, t.qty FROM t ORDER BY t.id, t.g, t.qty")  # g hidden

    assert order.keys == (SortKey(0, False),)  # only t.id, though t.qty is selected


@pytest.mark.parametrize(
    "order, rows, is_sorted",
    [
        (ASCENDING, ((1,), (2,), (2,)), True),  # ascending, with a tie
        (ASCENDING, ((2,), (1,)), False),  # descending under an ascending key
        (DESCENDING, ((2,), (1,)), True),  # descending
        (ASCENDING, ((None,), (1,)), True),  # NULL first when ascending
        (ASCENDING, ((1,), (None,)), False),  # NULL last is out of order
        (DESCENDING, ((1,), (None,)), True),  # NULL last when descending
        (DESCENDING, ((None,), (None,)), True),  # two NULLs tie
        (ASCENDING, (), True),  # no rows
        (ASCENDING, ((1.0,), (float("nan"),)), True),  # NaN above every float
        (ASCENDING, ((float("nan"),), (1.0,)), False),  # NaN first is out of order
        (DESCENDING, ((float("nan"),), (1.0,)), True),  # NaN first when descending
        (ASCENDING, ((float("nan"),), (float("nan"),)), True),  # two NaNs tie
        (ASCENDING, ((None,), (float("nan"),)), True),  # NULL below NaN ascending
        (DESCENDING, ((float("nan"),), (None,)), True),  # NULL last when descending
    ],
)
def test_RowOrder_is_sorted_follows_direction_and_null_place(
    order: RowOrder, rows: tuple[tuple, ...], is_sorted: bool
) -> None:
    """Each key sorts by its direction, and NULL by its own place."""
    assert order.is_sorted(rows) is is_sorted  # the member under test


def test_RowOrder_is_sorted_breaks_ties_with_the_next_key() -> None:
    """Rows equal on the first key are sorted by the second."""
    by_two = RowOrder(
        (SortKey(0, False), SortKey(1, True))
    )  # g ascending, then id descending

    assert by_two.is_sorted(((0, 2), (0, 1), (1, 3))) is True  # 2 before 1 in g 0
    assert by_two.is_sorted(((0, 1), (0, 2), (1, 3))) is False  # 1 before 2


def test_RowOrder_key_columns_keeps_the_key_columns_in_key_order() -> None:
    """The key columns both sides must agree on, in order, at a tie."""
    by_two = RowOrder(
        (SortKey(1, False), SortKey(0, True))
    )  # by column 1, then column 0
    result = QueryResult(("id", "g", "x"), [(1, 0, "a"), (2, 0, "b")])  # three

    keys = by_two.key_columns(result)  # the member under test

    assert keys.columns == ("g", "id")  # in key order, x left out
    assert keys.rows == ((0, 1), (0, 2))  # the key values of each row


@pytest.mark.parametrize(
    "limit, ties",
    [
        (Limit(1), True),  # rows 0 and 1 tie across the end of LIMIT 1
        (Limit(2), False),  # rows 1 and 2 differ across the end of LIMIT 2
        (Limit(1, offset=1), True),  # rows 0 and 1 tie across the start
        (Limit(5), False),  # the cut lies beyond the last row
        (Limit(3), False),  # the cut lies at the last row
        (
            Limit(2, offset=1),
            True,
        ),  # only the start ties: rows 1 and 2 differ at the end
    ],
)
def test_RowOrder_ties_at_cut_compares_the_rows_on_both_sides_of_each_cut(
    limit: Limit, ties: bool
) -> None:
    """Only a tie across the start or the end of the kept rows counts."""
    rows = ((0,), (0,), (1,))  # rows 0 and 1 tie

    assert ASCENDING.ties_at_cut(rows, limit) is ties  # the member under test


@pytest.mark.parametrize(
    "limit, ties",
    [
        (Limit(1), True),  # the cut lies between rows 0 and 1
        (Limit(2), False),  # no row before the start cut 0, none after the end cut 2
    ],
)
def test_RowOrder_ties_at_cut_without_a_key_ties_at_every_inner_cut(
    limit: Limit, ties: bool
) -> None:
    """With no ORDER BY key an output shows, any two rows may tie, so every cut
    between two rows does; would fail if rows with no key were told apart by values."""
    no_key = RowOrder(())  # no leading key is an output column
    rows = ((1,), (2,))  # different values, but no key to tell them apart by

    assert no_key.ties_at_cut(rows, limit) is ties  # the member under test
