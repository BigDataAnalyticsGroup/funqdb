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

"""The ORDER BY of a query as positions in its result, to check that rows are
sorted and to find ties at a LIMIT or OFFSET cut."""

import math
from dataclasses import dataclass
from typing import Any

from benchmarks.datasets.query_result import QueryResult
from benchmarks.tools.ir.expressions import Expression
from benchmarks.tools.ir.query import Limit, Query


@dataclass(frozen=True)
class SortKey:
    """One ORDER BY key that is the output column at `position`."""

    position: int
    descending: bool


@dataclass(frozen=True)
class RowOrder:
    """The leading ORDER BY keys that are output columns. NULL sorts lowest, as the
    baseline admits only that NULL order."""

    keys: tuple[SortKey, ...]

    @classmethod
    def of(cls, query: Query) -> "RowOrder":
        """The order of `query`: its keys up to the first one that is no output column."""
        keys = []
        for order_key in query.order_keys:
            position = _output_position(query, order_key.expression)
            if position is None:
                break

            keys.append(SortKey(position, order_key.descending))
        return cls(tuple(keys))

    def is_sorted(self, rows: tuple[tuple, ...]) -> bool:
        """Whether `rows` are sorted by `keys`."""
        pairs = zip(rows, rows[1:])
        return all(self._compare(row, next_row) <= 0 for row, next_row in pairs)

    def key_columns(self, result: QueryResult) -> QueryResult:
        """The columns of `result` that `keys` sort by, in key order; read by position,
        so `result` must be in the output column order of the query."""
        names = tuple(result.columns[key.position] for key in self.keys)
        rows = [tuple(row[key.position] for key in self.keys) for row in result.rows]
        return QueryResult(names, rows)

    def ties_at_cut(self, rows: tuple[tuple, ...], limit: Limit) -> bool:
        """Whether two of the sorted `rows` tie on `keys` across a cut of `limit`."""
        start = limit.offset or 0
        end = start + limit.count
        return self._ties_across(rows, start) or self._ties_across(rows, end)

    def _ties_across(self, rows: tuple[tuple, ...], cut: int) -> bool:
        """Whether the rows on both sides of `cut` tie; ``False`` at either end."""
        if not 0 < cut < len(rows):
            return False
        return self._compare(rows[cut - 1], rows[cut]) == 0

    def _compare(self, row: tuple, other_row: tuple) -> int:
        """Negative when `row` sorts before `other_row`, positive after, 0 on a tie."""
        for key in self.keys:
            value = row[key.position]
            other = other_row[key.position]
            ascending = _ascending_order(value, other)
            order = -ascending if key.descending else ascending
            if order != 0:
                return order
        return 0


def _output_position(query: Query, key: Expression) -> int | None:
    """The position of the first output whose column `key` is; ``None`` if none."""
    # an expression an output computes again is that output's computed column
    column = query.computed_columns.by_expression.get(key, key)
    for position, output in enumerate(query.outputs):
        if output.column == column:
            return position
    return None


def _ascending_order(value: Any, other: Any) -> int:
    """How `value` sorts against `other` ascending: -1, 0 or 1; NULL lowest, NaN
    above every other float, as in DuckDB."""
    if value == other or _is_nan(value) and _is_nan(other):
        return 0
    if value is None:
        return -1
    if other is None:
        return 1
    if _is_nan(value):
        return 1
    if _is_nan(other):
        return -1
    return -1 if value < other else 1


def _is_nan(value: Any) -> bool:
    """Whether `value` is a float NaN."""
    return isinstance(value, float) and math.isnan(value)
