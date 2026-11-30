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

"""A query's result as SQL and FQL results are compared: rows under named columns."""

from __future__ import annotations

import math
from decimal import Decimal
from typing import Any, Collection, Iterable

from fdm.attribute_functions import RF, TF, DictionaryAttributeFunction
from fql.operators.APIs import Operator

# DuckDB rounds a DOUBLE at each step, FQL once at the end: the last digits can differ
_FLOAT_TOLERANCE = 1e-9
# a sum that cancels to about 0 keeps only rounding noise, which no relative tolerance accepts;
# the noise grows with the terms, so this fits only terms of about 1 or less
_FLOAT_NEAR_ZERO = 1e-12


class FQLExecutionFailed(Exception):
    """An FQL string failed to run or its result to be read; the engine error is
    its cause."""


class NotTabular(Exception):
    """An FQL result that cannot be read as rows under named columns."""


class ReferenceValue(NotTabular):
    """A result attribute holds a tuple or a relation, not a value."""

    def __init__(self, attribute: str) -> None:
        super().__init__(
            f"the result attribute {attribute!r} holds a tuple or relation, not a value"
        )
        self.attribute = attribute


class NotATable(NotTabular):
    """The result is an attribute function other than a tuple or a relation."""


class NotExecuted(NotTabular):
    """The result is an operator that was never applied to its input."""


class ResultMismatch(AssertionError):
    """Two results that do not hold the same rows."""


class QueryResult:
    """Rows under named columns; two values match when they are equal and of the
    same type, also inside a tuple, list, dict or set, but an int and a Decimal match
    by value alone, floats up to a relative 1e-9 or an absolute 1e-12, and NaN matches
    NaN. Dict keys and set items match only as Python compares them (the same object,
    or `==`): no float tolerance, no NaN rule. A result `from_statement` is the empty
    result of a statement that gives no rows (DDL, DML, or FQL that is not one
    expression): it has nothing to compare."""

    def __init__(
        self,
        columns: tuple[str, ...],
        rows: Iterable[tuple],
        *,
        from_statement: bool = False,
    ) -> None:
        self.columns = columns
        self.rows = tuple(rows)
        self.from_statement = from_statement
        for row in self.rows:
            _check_width(row, columns)

    @classmethod
    def of_fql(cls, value: Any) -> QueryResult:
        """`value` as rows: a tuple is one row, a relation one per tuple, anything
        else one value in a column named ``""``. The columns are every attribute of
        any row, in first-seen order; a row that does not map one reads it as
        `None`. Reads every value before checking for references."""
        if isinstance(value, Operator):
            raise NotExecuted(f"the result is an unexecuted {type(value).__name__}")
        if not isinstance(value, DictionaryAttributeFunction):
            return cls(("",), [(value,)])

        tuples = _tuples_of(value)
        rows = [_evaluated(tf) for tf in tuples]
        for row in rows:
            _check_values(row)
        attributes = dict.fromkeys(column for row in rows for column in row)
        columns = tuple(attributes)
        return cls(
            columns, [tuple(row.get(column) for column in columns) for row in rows]
        )

    def check_matches(self, other: QueryResult, ordered: bool = False) -> None:
        """Raise `ResultMismatch` unless `other` holds the same rows, as a multiset
        unless `ordered`. Two empty results match. Otherwise `other` is put in the
        column order of these rows, as `other.in_column_order_of(self)` does: a column
        `other` lacks reads as `None` (SQL's NULL), and a column these rows lack is a
        mismatch. A result `from_statement`, on either side, never matches. Where these
        rows hold a float, an int or a finite Decimal of `other` is read as a float."""
        if self.from_statement or other.from_statement:
            raise ResultMismatch("a statement without rows has no result to compare")
        if not self.rows and not other.rows:
            return
        if not other._aligns_with(self):
            raise ResultMismatch(
                f"the columns {list(other.columns)} do not align with "
                f"{list(self.columns)}"
            )

        other_rows = other._rows_in(self.columns)
        if ordered:
            _check_same_order(self.rows, other_rows)
        else:
            _check_same_multiset(self.rows, other_rows)

    def in_column_order_of(self, other: QueryResult) -> QueryResult:
        """These rows in the column order of `other`. A single unnamed column aligns by
        position, other columns by name. A column of `other` that these rows lack is
        `None`. When the rows do not align (a column `other` lacks, a duplicate name,
        or a result `from_statement` on either side), it returns `self`."""
        if not self._aligns_with(other):
            return self

        rows = self._rows_in(other.columns)
        return QueryResult(other.columns, rows)

    def _aligns_with(self, other: QueryResult) -> bool:
        """True when these rows can be put in the column order of `other`."""
        if self.from_statement or other.from_statement:
            return False
        # a scalar's column is unnamed, so it aligns with any single column by position
        if len(self.columns) == 1 and len(other.columns) == 1:
            return (
                "" in (self.columns[0], other.columns[0])
                or self.columns == other.columns
            )
        if _has_duplicates(self.columns) or _has_duplicates(other.columns):
            return False
        return set(self.columns) <= set(other.columns)

    def _rows_in(self, columns: tuple[str, ...]) -> tuple[tuple, ...]:
        """These rows in the order of `columns`, a missing column as `None`."""
        if len(self.columns) == 1 and len(columns) == 1:
            return self.rows

        rows = [dict(zip(self.columns, row)) for row in self.rows]
        return tuple(tuple(row.get(column) for column in columns) for row in rows)


def describe_error(exc: Exception) -> str:
    """`exc` as its type name and, when it has one, its message."""
    message = str(exc)
    if not message:
        return type(exc).__name__
    return f"{type(exc).__name__}: {message}"


def _check_same_order(rows: tuple[tuple, ...], other_rows: tuple[tuple, ...]) -> None:
    """Raise `ResultMismatch` unless both row sequences match in order."""
    if len(rows) != len(other_rows):
        raise ResultMismatch("the rows differ, or their order does")

    for row, other_row in zip(rows, other_rows):
        if not _values_match(row, other_row):
            raise ResultMismatch("the rows differ, or their order does")


def _check_same_multiset(
    rows: tuple[tuple, ...], other_rows: tuple[tuple, ...]
) -> None:
    """Raise `ResultMismatch` unless both row sequences match in any order."""
    unmatched = list(other_rows)
    for row in rows:
        # greedy: a row takes the first match, which a float tolerance could make the wrong one
        position = _position_of_match(row, unmatched)
        if position is None:
            raise ResultMismatch("the rows differ")

        del unmatched[position]

    if unmatched:
        raise ResultMismatch("the rows differ")


def _position_of_match(row: tuple, candidates: list[tuple]) -> int | None:
    """The position of the first of `candidates` that matches `row`; ``None`` if none does."""
    for position, candidate in enumerate(candidates):
        if _values_match(row, candidate):
            return position
    return None


def _values_match(value: Any, other: Any) -> bool:
    """Whether `value` and `other` match: of one kind and equal, inside a tuple,
    list, dict or set too; floats up to `_FLOAT_TOLERANCE` or `_FLOAT_NEAR_ZERO`, a
    float `value` reads an exact `other` as a float, and NaN matches NaN; dict keys
    and set items match only as Python compares them (see `_members_match`)."""
    # in a DOUBLE column, FQL's exact arithmetic can give an int or a Decimal
    if isinstance(value, float) and _is_finite_exact(other):
        other = _as_float(other)
    if _kind_of(value) is not _kind_of(other):
        return False
    if isinstance(value, (tuple, list)):
        pairs = zip(value, other)
        return len(value) == len(other) and all(
            _values_match(item, other_item) for item, other_item in pairs
        )
    if isinstance(value, dict):
        return _members_match(value.keys(), other.keys()) and all(
            _values_match(value[key], other[key]) for key in value
        )
    if isinstance(value, (set, frozenset)):
        return _members_match(value, other)
    if _is_nan(value) or _is_nan(other):
        return _is_nan(value) and _is_nan(other)
    if isinstance(value, float):
        return math.isclose(
            value, other, rel_tol=_FLOAT_TOLERANCE, abs_tol=_FLOAT_NEAR_ZERO
        )
    return value == other


def _members_match(members: Collection, other_members: Collection) -> bool:
    """Whether two sets, or the keys of two dicts, hold equal members of matching kinds."""
    if members != other_members:
        return False

    other_by_member = {member: member for member in other_members}
    return all(_values_match(member, other_by_member[member]) for member in members)


def _is_finite_exact(value: Any) -> bool:
    """Whether `value` is an int (not a bool) or a finite Decimal."""
    if type(value) is int:
        return True
    return isinstance(value, Decimal) and value.is_finite()


def _as_float(number: int | Decimal) -> float:
    """The float nearest to `number`; an infinity beyond the float range."""
    # float() raises OverflowError for an int beyond the float range, but not for a Decimal
    exact = Decimal(number)
    return float(exact)


def _kind_of(value: Any) -> type:
    """The type of `value`, which an int shares with a Decimal."""
    # ISO SQL calls both exact numerics: an engine can give an integral value as either
    if type(value) is int:
        return Decimal
    return type(value)


def _is_nan(value: Any) -> bool:
    """Whether `value` is a float or Decimal NaN."""
    if isinstance(value, float):
        return math.isnan(value)
    return isinstance(value, Decimal) and value.is_nan()


def _tuples_of(value: Any) -> list[TF]:
    """The tuples of `value`: itself if a tuple, its tuples if a relation."""
    if isinstance(value, TF):
        return [value]
    if isinstance(value, RF):
        return _tuples_in(value)

    raise NotATable(
        f"the result is a {type(value).__name__}, not a tuple or a relation"
    )


def _tuples_in(relation: RF) -> list[TF]:
    """The tuples of `relation`."""
    try:
        return [item.value for item in relation]
    except Exception as exc:
        raise FQLExecutionFailed(
            f"the result relation cannot be read: {describe_error(exc)}"
        ) from exc


def _evaluated(tf: TF) -> dict[str, Any]:
    """The attributes of `tf` with their values read."""
    attributes = _attributes_of(tf)
    return {attribute: _read(tf, attribute) for attribute in attributes}


def _attributes_of(tf: TF) -> list[str]:
    """The attribute names of `tf`."""
    try:
        return list(tf.keys())
    except Exception as exc:
        raise FQLExecutionFailed(
            f"the attributes of a result tuple cannot be read: {describe_error(exc)}"
        ) from exc


def _read(tf: TF, attribute: str) -> Any:
    """The value of `attribute` in `tf`."""
    try:
        return tf[attribute]
    except Exception as exc:
        raise FQLExecutionFailed(
            f"the result attribute {attribute!r} cannot be evaluated: "
            f"{describe_error(exc)}"
        ) from exc


def _check_values(row: dict[str, Any]) -> None:
    """Raise `ReferenceValue` when a value of `row` is a reference."""
    for attribute, value in row.items():
        if isinstance(value, DictionaryAttributeFunction):
            raise ReferenceValue(attribute)


def _check_width(row: tuple, columns: tuple[str, ...]) -> None:
    """Raise `ValueError` unless `row` has one value per column."""
    if len(row) != len(columns):
        raise ValueError(f"the row {row!r} does not have the columns {columns!r}")


def _has_duplicates(columns: tuple[str, ...]) -> bool:
    """True when a name occurs twice in `columns`."""
    return len(set(columns)) < len(columns)
