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

"""The schema of one script: the dataset's, with the keys that the script's DDL changed."""

from dataclasses import replace

from benchmarks.datasets.dataset import Dataset
from benchmarks.datasets.schema import PrimaryKey, Schema
from benchmarks.tools.ir.statements import CreateTable, DropTable, Statement


class ScriptSchema:
    """The schema the statements of one script are parsed against: the dataset's,
    with the keys of the tables the script created or dropped so far. The columns
    are the dataset's alone: unless the script executes, a later statement does
    not see the columns of a created table and still sees those of a dropped one."""

    def __init__(self, dataset: Dataset) -> None:
        self._dataset = dataset
        self._primary_keys: dict[str, PrimaryKey] = dict(dataset.primary_keys)

    def schema(self) -> Schema:
        """The dataset's schema, taken now, with this script's keys."""
        current = self._dataset.schema()
        primary_keys = dict(self._primary_keys)
        return replace(current, primary_keys=primary_keys)

    def apply(self, statement: Statement) -> None:
        """Record the key change of a CREATE or DROP TABLE; any other statement
        changes no key."""
        if isinstance(statement, CreateTable):
            self._primary_keys[statement.table] = statement.primary_key
        elif isinstance(statement, DropTable):
            self._primary_keys.pop(statement.table, None)
