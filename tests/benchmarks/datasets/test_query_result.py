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

"""How a result is read, compared and displayed: rows under named columns."""

from datetime import date, datetime
from decimal import Decimal

import pytest

from benchmarks.datasets import (
    FQLExecutionFailed,
    NotATable,
    NotExecuted,
    QueryResult,
    ReferenceValue,
    ResultMismatch,
)
from fdm.attribute_functions import DBF, RF, TF
from fql.operators.APIs import Operator


class _UnlistableTF(TF):
    """A tuple whose attributes cannot be listed."""

    def keys(self):
        raise RuntimeError()


def test_QueryResult_init_row_of_other_width_raises_ValueError():
    """A row of another width cannot be a row of the result."""
    with pytest.raises(ValueError, match="does not have the columns"):  # refused
        QueryResult(("a", "b"), [(1,)])  # one value for two columns


def test_QueryResult_init_keeps_decimal_and_float_as_given():
    """A DECIMAL stays a Decimal; a float keeps all its digits."""
    values = (Decimal("1.50"), 2007.8666666666666)  # as DuckDB and FDM give them

    result = QueryResult(("p", "f"), [values])  # stored as they are

    assert result.rows == (values,)  # both values unchanged, unrounded
    assert isinstance(result.rows[0][0], Decimal)  # still a Decimal


def test_QueryResult_of_fql_database_raises_NotATable():
    """Of the attribute functions, only a tuple and a relation read as rows."""
    with pytest.raises(NotATable, match="DBF"):  # names the type
        QueryResult.of_fql(DBF({}))  # the whole database


def test_QueryResult_of_fql_tuples_with_other_attributes_read_missing_as_None():
    """A row reads an attribute it does not map, but another row does, as None."""
    relation = RF({1: TF({"a": 1}), 2: TF({"a": 2, "b": 3})})  # b unmapped in row 1

    result = QueryResult.of_fql(relation)  # read

    assert result.columns == ("a", "b")  # every attribute, in first-seen order
    assert sorted(result.rows) == [(1, None), (2, 3)]  # the unmapped b as None


def test_QueryResult_of_fql_reference_value_raises_ReferenceValue():
    """A tuple-valued attribute raises `ReferenceValue`, naming the attribute."""
    genre = TF({"id": 1})  # a referenced tuple
    title = RF({1: TF({"id": 1, "genre_id": genre})})  # a swizzled reference

    with pytest.raises(ReferenceValue, match="'genre_id'") as raised:  # named
        QueryResult.of_fql(title)  # read

    assert raised.value.attribute == "genre_id"  # the caller can read the name


def test_QueryResult_of_fql_unlistable_attributes_raise_FQLExecutionFailed():
    """A failure to list attributes is a read error, named by the error type."""
    unlistable = "attributes .* cannot be read: RuntimeError$"  # the type, no ":"
    with pytest.raises(FQLExecutionFailed, match=unlistable) as raised:  # wrapped
        QueryResult.of_fql(_UnlistableTF({"a": 1}))  # its keys() fails

    assert isinstance(raised.value.__cause__, RuntimeError)  # kept as cause


def test_QueryResult_of_fql_unevaluable_attribute_raises_before_reference():
    """A read error wins over a reference, and keeps the engine error as cause."""
    row = TF({"r": TF({"id": 1})})  # a reference value
    row.add_computed("x", lambda tf: 1 // 0)  # and an attribute that fails

    unevaluable = "'x' cannot be evaluated: ZeroDivisionError"  # names x and cause
    with pytest.raises(FQLExecutionFailed, match=unevaluable) as raised:  # first
        QueryResult.of_fql(row)  # reads r and x, then checks r

    assert isinstance(raised.value.__cause__, ZeroDivisionError)  # kept as cause


def test_QueryResult_of_fql_failing_relation_entry_raises_FQLExecutionFailed():
    """An error while iterating the relation is a read error too."""
    relation = RF({1: TF({"a": 1})})  # one stored tuple
    relation.add_computed(2, lambda rf: 1 // 0)  # a computed tuple that fails

    with pytest.raises(FQLExecutionFailed, match="relation") as raised:  # wrapped
        QueryResult.of_fql(relation)  # iterates the relation

    assert isinstance(raised.value.__cause__, ZeroDivisionError)  # kept as cause


@pytest.mark.parametrize("value", [15, None, [1, 2]], ids=["scalar", "NULL", "list"])
def test_QueryResult_of_fql_other_value_is_one_row_in_unnamed_column(value):
    """Anything but an attribute function is one value, as in DuckDB."""
    result = QueryResult.of_fql(value)  # read

    assert result.columns == ("",)  # one unnamed column
    assert result.rows == ((value,),)  # holding the value as it is


def test_QueryResult_of_fql_empty_relation_has_no_columns():
    """An empty relation has no attributes to read."""
    result = QueryResult.of_fql(RF({}))  # nothing selected

    assert result.columns == ()  # no attributes
    assert result.rows == ()  # no rows


def test_QueryResult_of_fql_tuple_is_one_row_and_relation_one_row_per_tuple():
    """A relation's rows take the first tuple's attribute order."""
    heat = TF({"id": 1, "title": "Heat"})  # one FDM tuple
    ran = TF({"title": "Ran", "id": 2})  # another, its attributes in another order
    relation = RF({1: TF({"id": 1, "title": "Heat"}), 2: ran})  # two tuples

    one = QueryResult.of_fql(heat)  # read as one row
    many = QueryResult.of_fql(relation)  # read as two rows

    assert one.columns == ("id", "title")  # the tuple's attributes
    assert one.rows == ((1, "Heat"),)  # one row
    assert many.columns == ("id", "title")  # the first row's attribute order
    assert sorted(many.rows) == [(1, "Heat"), (2, "Ran")]  # aligned by name


@pytest.mark.parametrize(
    "fql_columns",
    [("id", "name"), ("id", "title", "extra")],  # a column SQL lacks, each time
    ids=["other name", "more columns"],  # fewer columns now align: missing is NULL
)
def test_QueryResult_check_matches_unaligned_columns_raise_ResultMismatch(
    fql_columns,
):
    """An FQL column SQL does not have never matches, even with equal values."""
    sql = QueryResult(("id", "title"), [(1, 1)])  # two columns
    values = (1,) * len(fql_columns)  # the same value in every column
    fql = QueryResult(fql_columns, [values])  # columns that do not align

    with pytest.raises(ResultMismatch):  # no alignment, no match
        sql.check_matches(fql)  # raises


@pytest.mark.parametrize(
    "sql_columns, fql_columns",
    [
        (("a", "a", "b"), ("a", "b")),
        (("a", "b"), ("a", "a", "b")),
        (("a", "a", "b"), ("a", "b", "b")),
    ],
    ids=["calling side", "other side", "both sides"],
)
def test_QueryResult_check_matches_duplicate_names_raise_ResultMismatch(
    sql_columns, fql_columns
):
    """A duplicate name never aligns, even when the column sets are equal."""
    sql = QueryResult(sql_columns, [(1,) * len(sql_columns)])  # set {a, b}
    fql = QueryResult(fql_columns, [(1,) * len(fql_columns)])  # set {a, b} too

    with pytest.raises(ResultMismatch):  # no alignment, no match
        sql.check_matches(fql)  # raises


def test_QueryResult_check_matches_rows_on_one_side_only_raise_ResultMismatch():
    """Rows against no rows are a mismatch, from either side."""
    rows = QueryResult(("x",), [(1,)])  # one row
    empty = QueryResult((), [])  # an empty relation

    with pytest.raises(ResultMismatch):  # FQL found nothing
        rows.check_matches(empty)  # raises
    with pytest.raises(ResultMismatch):  # SQL found nothing
        empty.check_matches(rows)  # raises


def test_QueryResult_check_matches_date_matches_only_date():
    """A date matches only a date: neither its ISO text nor a timestamp at midnight."""
    fql = QueryResult(("d",), [(date(1995, 12, 15),)])  # the FDM date
    text = QueryResult(("d",), [("1995-12-15",)])  # its ISO text
    midnight = QueryResult(("d",), [(datetime(1995, 12, 15),)])  # a timestamp

    with pytest.raises(ResultMismatch):  # text is no date
        text.check_matches(fql)  # raises
    with pytest.raises(ResultMismatch):  # nor is a timestamp at midnight
        midnight.check_matches(fql)  # raises


def test_QueryResult_check_matches_mismatch_names_its_reason():
    """The error says whether the columns, the rows or their order differ."""
    sql = QueryResult(("title", "id"), [("Heat", 1)])  # the reference
    renamed = QueryResult(("name", "id"), [("Heat", 1)])  # another column name
    other_row = QueryResult(("id", "title"), [(2, "Ran")])  # another row

    columns = r"\['name', 'id'\] do not align"  # the FQL columns, named
    with pytest.raises(ResultMismatch, match=columns):  # the columns differ
        sql.check_matches(renamed)  # names both column lists
    with pytest.raises(ResultMismatch, match="^the rows differ$"):  # values
        sql.check_matches(other_row)  # aligned, but not equal
    with pytest.raises(ResultMismatch, match="order"):  # ordered: the order counts
        sql.check_matches(other_row, ordered=True)  # aligned, but not equal


def test_QueryResult_check_matches_two_empty_results_match_whatever_columns():
    """Two empty results match, also when only one side knows its columns."""
    sql = QueryResult(("title",), [])  # a SELECT that found nothing
    fql = QueryResult((), [])  # an empty relation

    sql.check_matches(fql)  # passes: nothing on either side


def test_QueryResult_check_matches_aligns_columns_by_name():
    """The same columns in another order hold the same rows."""
    sql = QueryResult(("title", "id"), [("Heat", 1), ("Ran", 2)])  # SQL order
    fql = QueryResult(("id", "title"), [(2, "Ran"), (1, "Heat")])  # FQL order

    sql.check_matches(fql)  # passes: aligned by name, compared as a multiset


def test_QueryResult_check_matches_missing_column_matches_only_NULL():
    """A column FQL does not have reads as None: SQL's NULL, and nothing else."""
    fql = QueryResult(("id",), [(1,)])  # the note is unmapped
    null_note = QueryResult(("id", "note"), [(1, None)])  # SQL: the note is NULL
    some_note = QueryResult(("id", "note"), [(1, "x")])  # SQL: the note is 'x'

    null_note.check_matches(fql)  # passes: the missing note is NULL
    with pytest.raises(ResultMismatch, match="^the rows differ$"):  # aligned, unequal
        some_note.check_matches(fql)  # a missing note is not 'x'


def test_QueryResult_check_matches_attribute_unmapped_in_every_row_matches_NULL_column():
    """An attribute no FQL row maps still lines up with an all-NULL SQL column."""
    relation = RF({1: TF({"id": 1}), 2: TF({"id": 2})})  # no row maps the note
    fql = QueryResult.of_fql(relation)  # its columns are ('id',) only
    sql = QueryResult(("id", "note"), [(1, None), (2, None)])  # every note NULL

    sql.check_matches(fql)  # passes: the SQL columns define the row shape


def test_QueryResult_check_matches_tuple_without_attributes_matches_NULL_row():
    """A tuple that maps nothing is one row of NULLs, as an aggregate over no rows."""
    fql = QueryResult.of_fql(TF({}))  # one row, no attributes
    sql = QueryResult(("s",), [(None,)])  # SELECT SUM(...) over no rows

    sql.check_matches(fql)  # passes: the missing s is NULL


def test_QueryResult_check_matches_stored_None_matches_NULL():
    """A stored None, as a computed value gives it, still matches SQL's NULL."""
    fql = QueryResult.of_fql(TF({"id": 1, "c": None}))  # c is mapped to None
    sql = QueryResult(("id", "c"), [(1, None)])  # SQL: c is NULL

    sql.check_matches(fql)  # passes: None equals NULL


def test_QueryResult_check_matches_aligns_one_column_by_position():
    """A scalar's unnamed column aligns with any single column by position; two
    named single columns align only by name."""
    sql = QueryResult(("c",), [(15,)])  # SELECT COUNT(*) AS c
    fql = QueryResult(("",), [(15,)])  # the scalar FQL value
    renamed = QueryResult(("n",), [(15,)])  # a named column, another name
    other = QueryResult(("",), [(16,)])  # another scalar value

    sql.check_matches(fql)  # passes: positions agree
    fql.check_matches(sql)  # passes: from the other side, too
    with pytest.raises(ResultMismatch):  # two names that differ
        sql.check_matches(renamed)  # raises, although the values agree
    with pytest.raises(ResultMismatch):  # values still count
        sql.check_matches(other)  # raises


def test_QueryResult_check_matches_statement_result_raises_ResultMismatch():
    """A statement without rows has no result: it matches nothing, not even an
    empty result or another statement."""
    statement = QueryResult((), (), from_statement=True)  # e.g. FQL `del dbf.t[1]`
    empty = QueryResult(("title",), [])  # a SELECT that found nothing

    with pytest.raises(ResultMismatch, match="statement"):  # on the other side
        empty.check_matches(statement)  # raises
    with pytest.raises(ResultMismatch, match="statement"):  # on the calling side
        statement.check_matches(empty)  # raises
    with pytest.raises(ResultMismatch, match="statement"):  # on both sides
        statement.check_matches(statement)  # raises


def test_QueryResult_check_matches_different_numbers_raise_ResultMismatch():
    """A float differing by more than the tolerance, or any other int, is a mismatch."""
    sql = QueryResult(("avg",), [(1.0,)])  # the exact average
    off = QueryResult(("avg",), [(1.001,)])  # off by 1e-3
    big_id = QueryResult(("id",), [(10**12,)])  # a large integer key
    next_id = QueryResult(("id",), [(10**12 + 1,)])  # one more

    with pytest.raises(ResultMismatch):  # a real difference
        sql.check_matches(off)  # raises
    with pytest.raises(ResultMismatch):  # ints compare exactly
        big_id.check_matches(next_id)  # raises


@pytest.mark.parametrize("ordered", [False, True])
def test_QueryResult_check_matches_nested_values_of_other_types_raise_ResultMismatch(
    ordered: bool,
) -> None:
    """The type check reaches inside a list, a dict and a set, not only the top level."""
    ints = QueryResult(("v",), [([1],)])  # a list of an int
    floats = QueryResult(("v",), [([1.0],)])  # 1 == 1.0 in Python
    bools = QueryResult(("v",), [([True],)])  # 1 == True in Python
    mapped_int = QueryResult(("v",), [({"a": 1},)])  # a dict with an int
    mapped_bool = QueryResult(("v",), [({"a": True},)])  # the same with a bool
    int_key = QueryResult(("v",), [({1: "a"},)])  # a DuckDB MAP with an INTEGER key
    float_key = QueryResult(("v",), [({1.0: "a"},)])  # {1: "a"} == {1.0: "a"} in Python
    bool_key = QueryResult(
        ("v",), [({True: "a"},)]
    )  # {1: "a"} == {True: "a"} in Python
    int_set = QueryResult(("v",), [({1},)])  # a set of an int
    float_set = QueryResult(("v",), [({1.0},)])  # {1} == {1.0} in Python
    bool_frozenset = QueryResult(
        ("v",), [(frozenset([True]),)]
    )  # a frozenset of a bool
    int_frozenset = QueryResult(("v",), [(frozenset([1]),)])  # equal in Python

    with pytest.raises(ResultMismatch):  # a float inside a list is no int
        ints.check_matches(floats, ordered)  # raises in both comparisons
    with pytest.raises(ResultMismatch):  # a bool inside a list is no int
        ints.check_matches(bools, ordered)  # raises in both comparisons
    with pytest.raises(ResultMismatch):  # a bool inside a dict is no int
        mapped_int.check_matches(mapped_bool, ordered)  # raises in both comparisons
    with pytest.raises(ResultMismatch):  # a float key is no int key
        int_key.check_matches(float_key, ordered)  # raises in both comparisons
    with pytest.raises(ResultMismatch):  # a bool key is no int key
        int_key.check_matches(bool_key, ordered)  # raises in both comparisons
    with pytest.raises(ResultMismatch):  # a float item is no int item
        int_set.check_matches(float_set, ordered)  # raises in both comparisons
    with pytest.raises(ResultMismatch):  # an int item is no bool item
        bool_frozenset.check_matches(
            int_frozenset, ordered
        )  # raises in both comparisons


@pytest.mark.parametrize("ordered", [False, True])
def test_QueryResult_check_matches_nested_values_of_same_type_match(
    ordered: bool,
) -> None:
    """A list, a dict or a set matches one with the same keys and matching values."""
    sql = QueryResult(("l", "d"), [([1, 2.5], {"a": "x"})])  # nested values
    same = QueryResult(("l", "d"), [([1, 2.5], {"a": "x"})])  # equal copies
    longer = QueryResult(("l", "d"), [([1, 2.5, 3], {"a": "x"})])  # one more item
    other_key = QueryResult(("l", "d"), [([1, 2.5], {"b": "x"})])  # another key
    int_key = QueryResult(("d",), [({1: "x"},)])  # a MAP with an INTEGER key
    decimal_key = QueryResult(("d",), [({Decimal("1.0"): "x"},)])  # an exact key too
    ints = QueryResult(("s",), [({1, 2},)])  # a set of ints
    decimals = QueryResult(("s",), [({Decimal("2"), Decimal("1")},)])  # the same values

    sql.check_matches(same, ordered)  # passes: every item matches
    int_key.check_matches(decimal_key, ordered)  # passes: keys of one exact value
    ints.check_matches(decimals, ordered)  # passes: items of the same exact values
    with pytest.raises(ResultMismatch):  # the lists differ in length
        sql.check_matches(longer, ordered)  # raises
    with pytest.raises(ResultMismatch):  # the dicts differ in their keys
        sql.check_matches(other_key, ordered)  # raises


@pytest.mark.parametrize("ordered", [False, True])
def test_QueryResult_check_matches_dict_keys_and_set_items_get_no_float_tolerance(
    ordered: bool,
) -> None:
    """A dict key or a set item matches only when Python's `==` holds: no float
    tolerance, and a NaN matches no other NaN; a list item does get the tolerance."""
    duckdb_key = QueryResult(("d",), [({0.6000000000000001: "a"},)])  # 0.1 + 0.2 + 0.3
    fql_key = QueryResult(("d",), [({0.6: "a"},)])  # 1 unit in the last place off
    duckdb_item = QueryResult(("s",), [({0.6000000000000001},)])  # the same as an item
    fql_item = QueryResult(("s",), [({0.6},)])  # 1 unit in the last place off
    # two separate NaN objects: Python's set lookup checks identity before `==`,
    # so one NaN object on both sides would match
    duckdb_nan = QueryResult(("s",), [({float("nan")},)])  # one NaN object
    fql_nan = QueryResult(("s",), [({float("nan")},)])  # another NaN object
    duckdb_list = QueryResult(("l",), [([0.6000000000000001],)])  # the same as a list
    fql_list = QueryResult(("l",), [([0.6],)])  # 1 unit in the last place off

    duckdb_list.check_matches(fql_list, ordered)  # passes: a list gets the tolerance
    with pytest.raises(ResultMismatch):  # a dict key must be equal
        duckdb_key.check_matches(fql_key, ordered)  # raises: no tolerance for keys
    with pytest.raises(ResultMismatch):  # a set item must be equal
        duckdb_item.check_matches(fql_item, ordered)  # raises: no tolerance for items
    with pytest.raises(ResultMismatch):  # NaN != NaN for two separate objects
        duckdb_nan.check_matches(fql_nan, ordered)  # raises: no NaN rule for items


@pytest.mark.parametrize("ordered", [False, True])
def test_QueryResult_check_matches_floats_match_within_tolerance(
    ordered: bool,
) -> None:
    """DuckDB rounds a DOUBLE at each step, FQL once: the last digits may differ."""
    duckdb_ratio = QueryResult(("r",), [(0.16397556546144954,)])  # SUM(a) / SUM(b)
    fql_ratio = QueryResult(("r",), [(0.16397556546144956,)])  # the same, exact
    duckdb_sum = QueryResult(("s",), [(0.6000000000000001,)])  # 0.1 + 0.2 + 0.3
    fql_sum = QueryResult(("s",), [(0.6,)])  # summed in another order
    off = QueryResult(("s",), [(0.6000006,)])  # off by about 1e-6, relative
    close = QueryResult(("s",), [(0.6000000003,)])  # off by 5e-10, relative
    just_off = QueryResult(("s",), [(0.600000003,)])  # off by 5e-9, relative
    duckdb_noise = QueryResult(("s",), [(5.551115123125783e-17,)])  # 0.1 + 0.2 - 0.3
    fql_noise = QueryResult(("s",), [(2.7755575615628914e-17,)])  # another order
    small = QueryResult(("s",), [(1e-11,)])  # a real value, not rounding noise
    tiny = QueryResult(("s",), [(1e-13,)])  # 8e-13 from 9e-13
    positive_noise = QueryResult(("s",), [(9e-13,)])  # 8e-13 from 1e-13
    negative_noise = QueryResult(("s",), [(-9e-13,)])  # 1.8e-12 from 9e-13

    duckdb_ratio.check_matches(fql_ratio, ordered)  # passes: 2 units in the last place
    duckdb_sum.check_matches(fql_sum, ordered)  # passes: 1 unit in the last place
    fql_sum.check_matches(close, ordered)  # passes: inside the relative 1e-9
    duckdb_noise.check_matches(fql_noise, ordered)  # passes: both about 0
    tiny.check_matches(positive_noise, ordered)  # passes: 8e-13 is inside 1e-12
    with pytest.raises(ResultMismatch):  # beyond the tolerance of 1e-9
        fql_sum.check_matches(off, ordered)  # raises
    with pytest.raises(ResultMismatch):  # 5e-9 is outside the relative 1e-9, too
        fql_sum.check_matches(just_off, ordered)  # raises
    with pytest.raises(ResultMismatch):  # beyond the absolute 1e-12
        fql_noise.check_matches(small, ordered)  # raises
    with pytest.raises(ResultMismatch):  # 1.8e-12 is beyond the absolute 1e-12
        negative_noise.check_matches(positive_noise, ordered)  # raises, though both ~0


@pytest.mark.parametrize("ordered", [False, True])
def test_QueryResult_check_matches_float_reads_exact_number_of_other_as_float(
    ordered: bool,
) -> None:
    """Where SQL has a float, FQL's int or finite Decimal is read as a float; not the reverse."""
    duckdb_avg = QueryResult(("a",), [(2.0,)])  # AVG over a DECIMAL column
    fql_avg = QueryResult(("a",), [(Decimal("2.00"),)])  # the FDM's exact average
    other_avg = QueryResult(("a",), [(Decimal("2.5"),)])  # another value
    duckdb_sum = QueryResult(("s",), [(0.0,)])  # SUM(CASE ... ELSE 0 END) over a DOUBLE
    fql_sum = QueryResult(("s",), [(0,)])  # no row took the DOUBLE branch
    duckdb_third = QueryResult(("t",), [(1 / 3,)])  # a rounded third
    fql_third = QueryResult(
        ("t",), [(Decimal(1) / Decimal(3),)]
    )  # 28 digits of a third
    duckdb_list = QueryResult(("l",), [([2.0, 1],)])  # a LIST with a DOUBLE item
    fql_list = QueryResult(("l",), [([2, 1],)])  # FQL's int in its place
    duckdb_huge = QueryResult(("h",), [(1e308,)])  # near the largest float
    fql_huge = QueryResult(("h",), [(10**400,)])  # float() raises OverflowError on it
    fql_huge_decimal = QueryResult(("h",), [(Decimal("1e400"),)])  # the same, a Decimal
    duckdb_inf = QueryResult(("h",), [(float("inf"),)])  # a DOUBLE that overflowed
    duckdb_bool = QueryResult(("b",), [(1.0,)])  # a DOUBLE
    fql_bool = QueryResult(("b",), [(True,)])  # a bool is no exact number

    duckdb_avg.check_matches(fql_avg, ordered)  # passes: 2.00 read as 2.0
    duckdb_sum.check_matches(fql_sum, ordered)  # passes: 0 read as 0.0
    duckdb_third.check_matches(fql_third, ordered)  # passes: inside the relative 1e-9
    duckdb_list.check_matches(fql_list, ordered)  # passes: only the float item converts
    duckdb_inf.check_matches(fql_huge, ordered)  # passes: 10**400 reads as infinity
    duckdb_inf.check_matches(fql_huge_decimal, ordered)  # passes: as infinity too
    with pytest.raises(ResultMismatch):  # the value still counts
        duckdb_avg.check_matches(other_avg, ordered)  # raises
    with pytest.raises(ResultMismatch):  # an exact SQL value never reads a float
        fql_avg.check_matches(duckdb_avg, ordered)  # raises
    with pytest.raises(ResultMismatch):  # an int beyond the floats reads as infinity
        duckdb_huge.check_matches(fql_huge, ordered)  # raises, not OverflowError
    with pytest.raises(ResultMismatch):  # a bool stays a bool
        duckdb_bool.check_matches(fql_bool, ordered)  # raises


@pytest.mark.parametrize("ordered", [False, True])
def test_QueryResult_check_matches_NaN_matches_only_NaN(ordered: bool) -> None:
    """NaN is not equal to itself in Python, but a NaN result matches a NaN result."""
    float_nan = QueryResult(("n",), [(float("nan"),)])  # DuckDB makes one per fetch
    other_float_nan = QueryResult(("n",), [(float("nan"),)])  # another object
    decimal_nan = QueryResult(("n",), [(Decimal("NaN"),)])  # a Decimal NaN
    other_decimal_nan = QueryResult(("n",), [(Decimal("NaN"),)])  # another one
    zero = QueryResult(("n",), [(0.0,)])  # a number

    float_nan.check_matches(other_float_nan, ordered)  # passes: both NaN
    decimal_nan.check_matches(other_decimal_nan, ordered)  # passes: both NaN
    with pytest.raises(ResultMismatch):  # a NaN is no number
        float_nan.check_matches(zero, ordered)  # raises
    with pytest.raises(ResultMismatch):  # a number is no NaN
        zero.check_matches(float_nan, ordered)  # raises
    with pytest.raises(ResultMismatch):  # a float NaN is no Decimal NaN
        float_nan.check_matches(decimal_nan, ordered)  # raises


@pytest.mark.parametrize("ordered", [False, True])
def test_QueryResult_check_matches_equal_values_of_other_types_raise_ResultMismatch(
    ordered: bool,
) -> None:
    """A float or a bool never matches an int, even when Python's `==` holds."""
    sql = QueryResult(("n",), [(1,)])  # an INTEGER from DuckDB
    as_float = QueryResult(("n",), [(1.0,)])  # 1 == 1.0 in Python
    as_bool = QueryResult(("n",), [(True,)])  # 1 == True in Python
    float_sql = QueryResult(("n",), [(1.0,)])  # a DOUBLE from DuckDB

    with pytest.raises(ResultMismatch):  # a float is not an int
        sql.check_matches(as_float, ordered)  # raises in both comparisons
    with pytest.raises(ResultMismatch):  # a bool is not an int
        sql.check_matches(as_bool, ordered)  # raises in both comparisons
    with pytest.raises(ResultMismatch):  # a bool is not a float
        float_sql.check_matches(as_bool, ordered)  # raises in both comparisons


def test_QueryResult_check_matches_counts_rows_by_value_and_type():
    """A multiset of rows that Python's `==` sees as equal still differs by type."""
    mixed = QueryResult(("n",), [(1,), (1.0,)])  # one int, one float
    swapped = QueryResult(("n",), [(1.0,), (1,)])  # the same rows, other order
    ints = QueryResult(("n",), [(1,), (1,)])  # two ints
    floats = QueryResult(("n",), [(1.0,), (1.0,)])  # two floats

    mixed.check_matches(swapped)  # passes: each row finds its own type
    with pytest.raises(ResultMismatch):  # the int row finds no int
        mixed.check_matches(floats)  # raises
    with pytest.raises(ResultMismatch):  # the reverse direction as well
        ints.check_matches(mixed)  # raises


@pytest.mark.parametrize("ordered", [False, True])
def test_QueryResult_check_matches_int_matches_decimal_of_same_value(
    ordered: bool,
) -> None:
    """An int and a Decimal are both exact numbers: they match by value alone."""
    sql = QueryResult(("total",), [(3,)])  # an integral sum from DuckDB
    same = QueryResult(("total",), [(Decimal("3.00"),)])  # the FDM's Decimal sum
    other = QueryResult(("total",), [(Decimal("3.5"),)])  # another value

    sql.check_matches(same, ordered)  # passes: 3 and 3.00 are one exact number
    same.check_matches(sql, ordered)  # passes in the reverse direction too
    with pytest.raises(ResultMismatch):  # the value still counts
        sql.check_matches(other, ordered)  # raises


def test_QueryResult_check_matches_compares_multiset_unless_ordered():
    """Without ORDER BY the order is free; duplicates still count."""
    sql = QueryResult(("x",), [(1,), (2,), (2,)])  # the reference rows
    swapped = QueryResult(("x",), [(2,), (1,), (2,)])  # same multiset
    fewer = QueryResult(("x",), [(1,), (2,)])  # one duplicate less

    sql.check_matches(swapped)  # passes: a multiset by default
    with pytest.raises(ResultMismatch):  # but not row by row
        sql.check_matches(swapped, ordered=True)  # raises
    sql.check_matches(sql, ordered=True)  # passes: equal rows in equal order
    with pytest.raises(ResultMismatch):  # multiplicities differ
        sql.check_matches(fewer)  # raises


def test_QueryResult_in_column_order_of_unaligned_columns_keeps_own_order():
    """Rows that cannot be aligned are shown as they are."""
    sql = QueryResult(("title", "id"), [("Heat", 1)])  # two columns
    fql = QueryResult(("id", "name"), [(1, "Heat")])  # another name

    shown = fql.in_column_order_of(sql)  # no alignment

    assert shown.columns == ("id", "name")  # its own columns
    assert shown.rows == ((1, "Heat"),)  # in its own order


def test_QueryResult_in_column_order_of_duplicate_name_keeps_own_order():
    """Rows with a duplicate column name cannot be aligned by name."""
    sql = QueryResult(("id", "id"), [(1, 2)])  # the same name twice
    fql = QueryResult(("id",), [(1,)])  # one column of that name

    shown = fql.in_column_order_of(sql)  # no alignment

    assert shown is fql  # the rows are shown as they are


def test_QueryResult_in_column_order_of_statement_result_keeps_own_order():
    """A statement without rows has no columns to align, on either side."""
    statement = QueryResult((), (), from_statement=True)  # e.g. an INSERT
    named = QueryResult(("title",), (), from_statement=True)  # names `title` as well
    sql = QueryResult(("title",), [("Heat",)])  # a SELECT

    shown = statement.in_column_order_of(sql)  # no alignment
    reverse = sql.in_column_order_of(named)  # the columns fit, the flag refuses

    assert shown is statement  # still the statement result, `from_statement` kept
    assert reverse is sql  # the flag of `other` alone keeps the SELECT rows


def test_QueryResult_in_column_order_of_scalar_aligns_by_position():
    """An FQL scalar's unnamed column takes the name of the single SQL column."""
    sql = QueryResult(("count",), [(4,)])  # SQL names its one column
    fql = QueryResult(("",), [(3,)])  # an FQL scalar has no column name

    shown = fql.in_column_order_of(sql)  # aligned by position

    assert shown.columns == ("count",)  # the SQL name
    assert shown.rows == ((3,),)  # its own value, not the SQL value


def test_QueryResult_in_column_order_of_shows_missing_column_as_None():
    """A column FQL does not have is shown as None, so both sides read alike."""
    sql = QueryResult(("title", "note"), [("Heat", "sequel")])  # SQL has a note
    fql = QueryResult(("title",), [("Ronin",)])  # the note is unmapped

    shown = fql.in_column_order_of(sql)  # aligned to the SQL columns

    assert shown.columns == ("title", "note")  # the SQL columns
    assert shown.rows == (("Ronin", None),)  # own title, the missing note as None


def test_QueryResult_in_column_order_of_follows_other_column_order():
    """FQL rows are shown in the SQL column order, so both read alike."""
    sql = QueryResult(("title", "id"), [("Heat", 1)])  # SQL order
    fql = QueryResult(("id", "title"), [(2, "Ronin")])  # FQL order

    shown = fql.in_column_order_of(sql)  # reordered for display

    assert shown.columns == ("title", "id")  # the SQL order
    assert shown.rows == (("Ronin", 2),)  # own values follow their columns
    assert fql.columns == ("id", "title")  # the original is unchanged


class _PendingOperator(Operator):
    """An operator that was never applied."""

    def _compute(self):
        raise AssertionError("must not run")


def test_QueryResult_of_fql_unexecuted_operator_raises_NotExecuted():
    """An operator is not a value: it must be called to give its result."""
    with pytest.raises(NotExecuted, match="_PendingOperator"):  # named in the message
        QueryResult.of_fql(_PendingOperator())  # not called, so no result


def test_QueryResult_check_matches_unorderable_values_do_not_raise_TypeError():
    """Values that Python cannot order still compare, as a multiset."""
    sql = QueryResult(("v",), [([1],), ([2],)])  # lists cannot be ordered with <
    fql = QueryResult(("v",), [([2],), ([1],)])  # the same rows, other order

    sql.check_matches(fql)  # passes: equal as multisets


def test_QueryResult_check_matches_different_exact_values_raise_ResultMismatch():
    """Two different texts never match, whatever the other values are."""
    sql = QueryResult(("t", "f"), [("a", 1.0)])  # text a
    fql = QueryResult(("t", "f"), [("b", 1.0)])  # text b, same float

    with pytest.raises(ResultMismatch):  # the texts differ
        sql.check_matches(fql)  # refuses


def test_QueryResult_check_matches_decimal_does_not_match_float_error():
    """A Decimal equals the same Decimal, not the float nearest to it."""
    sql = QueryResult(("p",), [(Decimal("0.10"),)])  # DuckDB's DECIMAL
    same = QueryResult(("p",), [(Decimal("0.1"),)])  # the FDM's Decimal, another scale
    as_float = QueryResult(("p",), [(0.1,)])  # a float, which is not exactly 0.1

    sql.check_matches(same)  # passes: equal as numbers
    with pytest.raises(ResultMismatch):  # a float is not the Decimal
        sql.check_matches(as_float)  # raises


def test_QueryResult_check_matches_duplicate_rows_count_on_both_sides():
    """A multiset: a row twice on one side is not the same as once."""
    twice = QueryResult(("x",), [(1,), (1,)])  # one row twice
    once = QueryResult(("x",), [(1,)])  # the same row once
    other = QueryResult(("x",), [(1,), (2,)])  # same length as `twice`

    with pytest.raises(ResultMismatch):  # different lengths
        twice.check_matches(once)  # raises
    with pytest.raises(ResultMismatch):  # a row on one side only
        twice.check_matches(other)  # raises


@pytest.mark.parametrize("ordered", [False, True])
def test_QueryResult_check_matches_extra_row_on_either_side_raises_ResultMismatch(
    ordered: bool,
) -> None:
    """Every row of the shorter result is found, but the longer one has one more: a
    surplus row on the other side, or a row missing there, is a mismatch."""
    fewer = QueryResult(("x",), [(1,)])  # one row
    more = QueryResult(("x",), [(1,), (2,)])  # that row, and another

    with pytest.raises(ResultMismatch):  # the surplus row on the other side counts
        fewer.check_matches(more, ordered)  # raises, though row 1 finds its match
    with pytest.raises(ResultMismatch):  # a row missing on the other side counts too
        more.check_matches(fewer, ordered)  # raises, though row 1 finds its match
