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

"""The keys one script sees: the dataset's, changed by the script's own DDL."""

from benchmarks.datasets.dataset import Dataset
from benchmarks.datasets.dataset_types import Reference
from benchmarks.datasets.schema import PrimaryKey
from benchmarks.tools.ir.statements import CreateTable, DropTable, Insert
from benchmarks.tools.pipeline.script_schema import ScriptSchema

ID = PrimaryKey.of("id")  # the key of most tables below


def test_script_schema_apply_follows_create_and_drop_and_ignores_the_rest() -> None:
    """`apply` records a created table's key and forgets a dropped table; dropping
    a table that is not there, or any other statement, leaves the keys as they are."""
    script_schema = ScriptSchema(Dataset(primary_keys={"a": ID}))  # one table a
    composite = PrimaryKey(("x", "y"))  # the new table's two-column key
    insert = Insert(
        written_table="b", primary_key=ID, columns=("id",), rows=()
    )  # into b

    script_schema.apply(CreateTable(table="b", primary_key=composite))  # b added
    script_schema.apply(DropTable(table="a"))  # the declared table goes
    script_schema.apply(DropTable(table="a"))  # dropping it again changes nothing
    script_schema.apply(DropTable(table="never_there"))  # nor an unknown table
    script_schema.apply(insert)  # an INSERT into b neither drops nor re-keys b

    assert script_schema.schema().primary_keys == {"b": composite}  # b, as created


def test_script_schema_schema_takes_references_and_columns_from_the_dataset() -> None:
    """Only the keys are the script's own."""
    b_reference = Reference("b_id", "b")  # a.b_id references b
    references = {"a": {"b_id": b_reference}}  # the dataset's references
    dataset = Dataset(references=references, primary_keys={"a": ID})  # no data
    script_schema = ScriptSchema(dataset)  # the schema of one script

    script_schema.apply(DropTable(table="a"))  # the script drops a
    before = script_schema.schema()  # what the next statement is parsed against
    dataset.references["a"]["c_id"] = Reference("c_id", "c")  # the dataset changes
    after = script_schema.schema()  # read again

    assert before.references == {"a": {"b_id": b_reference}}  # the dataset's own
    assert before.columns == {}  # no data, so no columns
    assert after.references["a"].keys() == {"b_id", "c_id"}  # read afresh
    assert dataset.schema().primary_keys == {"a": ID}  # the dataset is unchanged
