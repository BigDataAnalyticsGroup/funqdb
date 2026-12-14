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

"""The events dataset: one table with a timestamp column."""

from collections.abc import Iterator
from datetime import datetime

import duckdb
import pytest

from benchmarks.datasets import DATASETS, LoadedDataset
from benchmarks.datasets.events.events_dataset import EVENTS, EVENTS_DATA


@pytest.fixture
def events() -> Iterator[LoadedDataset]:
    """A private open events dataset, closed after the test."""
    dataset = EVENTS.open()  # a private copy: a write must not leak
    yield dataset  # one test writes, so each test gets its own
    dataset.close()  # the fixture owns the dataset it opened


def test_EVENTS_is_registered() -> None:
    """The transpiler finds the dataset by its name."""
    assert DATASETS["events"] is EVENTS  # this definition


def test_EVENTS_DATA_holds_no_null() -> None:
    """Each cell holds a value, so no timestamp case meets SQL's NULL semantics."""
    cells = [value for row in EVENTS_DATA["events"] for value in row.values()]  # all

    assert None not in cells  # 6 rows of 3 values each
    assert len(cells) == 18  # fails if a row lost a column


def test_EVENTS_open_duplicate_key_write_fails_in_sql(events: LoadedDataset) -> None:
    """The reference database enforces the key `id`."""
    insert = "INSERT INTO events (id, label, ts) VALUES (1, 'x', NULL)"  # id 1 again

    with pytest.raises(duckdb.ConstraintException):  # id 1 exists
        events.execute_sql(insert)  # a duplicate key


def test_EVENTS_open_reads_timestamps_as_datetimes_on_both_sides(
    events: LoadedDataset,
) -> None:
    """A timestamp is a `datetime` with its fraction of a second on both sides."""
    sql = "SELECT ts FROM events WHERE id IN (2, 5) ORDER BY id"  # a fraction, a late hour
    all_sql = "SELECT ts FROM events"  # every row of DuckDB
    all_fql = "dbf.events.project('ts')"  # every row of the FDM

    sql_result = events.execute_sql(sql)  # DuckDB's rows 2 and 5
    all_sql_result = events.execute_sql(all_sql)  # DuckDB's 6 rows
    all_fql_result = events.execute_fql(all_fql)  # the FDM's 6 rows

    expected = (
        (datetime(1998, 12, 1, 12, 30, 0, 250000),),
        (datetime(1998, 12, 31, 22, 45, 30),),
    )  # the values of rows 2 and 5, not rounded to the second
    assert sql_result.rows == expected  # DuckDB keeps the microseconds
    all_sql_result.check_matches(
        all_fql_result
    )  # passes: the FDM holds the same values
