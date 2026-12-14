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

"""The small hand-written `events` dataset: one table with a timestamp column."""

from datetime import datetime

import duckdb

from benchmarks.datasets.dataset import DatasetDefinition, declare_primary_keys
from benchmarks.datasets.dataset_types import DatasetRowData
from benchmarks.datasets.schema import PrimaryKey

EVENTS_PRIMARY_KEYS: dict[str, PrimaryKey] = {"events": PrimaryKey.of("id")}
# the rows differ in each time field, two of them only in the fraction of the second,
# and the 'backup' row is less than two hours before the end of a year
EVENTS_DATA: DatasetRowData = {
    "events": [
        {"id": 1, "label": "deploy", "ts": datetime(1998, 12, 1, 12, 30, 0)},
        {"id": 2, "label": "alert", "ts": datetime(1998, 12, 1, 12, 30, 0, 250000)},
        {"id": 3, "label": "rollback", "ts": datetime(1998, 12, 1, 12, 30, 0, 750000)},
        {"id": 4, "label": "restart", "ts": datetime(1998, 12, 1, 12, 31, 7)},
        {"id": 5, "label": "backup", "ts": datetime(1998, 12, 31, 22, 45, 30)},
        {"id": 6, "label": "audit", "ts": datetime(1999, 3, 14, 6, 5, 9)},
    ]
}


def build_events_connection() -> duckdb.DuckDBPyConnection:
    """A fresh DuckDB connection holding `EVENTS_DATA`."""
    connection = duckdb.connect()
    connection.execute("CREATE TABLE events (id INTEGER, label VARCHAR, ts TIMESTAMP)")
    declare_primary_keys(connection, EVENTS_PRIMARY_KEYS)
    for row in EVENTS_DATA["events"]:
        values = list(row.values())
        connection.execute(
            "INSERT INTO events (id, label, ts) VALUES (?, ?, ?)", values
        )
    return connection


EVENTS = DatasetDefinition(
    name="events",
    primary_keys=EVENTS_PRIMARY_KEYS,
    build_connection=build_events_connection,
)
