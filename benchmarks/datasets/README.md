# benchmarks.datasets

The datasets that the benchmarks and the SQL-to-FQL transpiler run on.
A dataset with data holds each row twice:

- in an FDM database (`DBF`), which FQL reads;
- in an in-memory DuckDB database, the SQL reference.

The two copies are independent. A write through one engine does not reach the other.
A dataset without data has only its keys and references: its FQL renders but never executes.

## Usage

Code outside the package imports every name from the package root.
The submodules are internal; only tests may import them.

```python
from benchmarks.datasets import DATASETS, LoadedDataset

dataset = DATASETS["movies"].open()
assert isinstance(dataset, LoadedDataset)

sql = dataset.execute_sql("SELECT t.title FROM title AS t")
fql = dataset.execute_fql("dbf.title.project('title')")
sql.check_matches(fql)  # raises ResultMismatch when the rows differ

dataset.close()
```

To share open datasets between callers, use `LiveDatasets`.
After a script writes to a dataset, discard it, so that the next `get` opens a fresh copy.
Do not `close()` a dataset from `LiveDatasets`: every later `get` would return the closed dataset; discard it instead.
A caller that still holds a discarded dataset must call `get` again.
`LiveDatasets` is not thread-safe: a caller that shares it between threads holds a lock around every call.

```python
from benchmarks.datasets import DATASETS, LiveDatasets

live = LiveDatasets(DATASETS)
dataset = live.get("movies")  # opens on first use, then reuses
live.discard("movies")        # closes it; the next get opens a fresh copy
live.close()                  # closes every open dataset
```

## Interfaces

| Name                                   | Purpose                                                                                                                                                |
|----------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------|
| `DATASETS`                             | Every registered `DatasetDefinition`, by name.                                                                                                         |
| `LiveDatasets`                         | Opens each dataset on first `get` and reuses it until `discard` or `close`. `close` closes the datasets for all callers.                               |
| `DatasetDefinition`                    | The declaration of a dataset: name, foreign keys, primary keys, connection builder. `has_data` tells if it executes. `open()` returns a new `Dataset`. |
| `Dataset`                              | An open dataset without data: `schema()` and `close()`. `schema()` returns copies, so a change to it does not change the dataset.                      |
| `LoadedDataset`                        | A `Dataset` with data: also `execute_sql(sql)` and `execute_fql(fql, dbf_name="dbf")`.                                                                 |
| `DatasetClosed`                        | Raised by every call on a closed dataset, except `close`: it returns `False` and does nothing.                                                         |
| `Schema`, `PrimaryKey`                 | The keys, references and columns that a statement is parsed against.                                                                                   |
| `References`, `Reference`, `SqlSchema` | The types of `Schema.references` (a `Reference` holds its `ref_key` and its target table) and `Schema.columns`.                                        |
| `QueryResult`                          | Rows under named columns. `check_matches` compares two results; `in_column_order_of` aligns them for display. A column the FQL side lacks is NULL.     |
| `FQLExecutionFailed`                   | The FQL string or the read of its result failed. The engine error is its cause.                                                                        |
| `NotTabular`                           | The FQL result cannot be read as rows. Subtypes: `ReferenceValue`, `NotATable`, `NotExecuted`.                                                         |
| `ResultMismatch`                       | Raised by `check_matches`.                                                                                                                             |
| `FQL_RUNTIME`                          | Every name that an FQL string can use. FQL runs without other builtins.                                                                                |
| `check_database_name`                  | Check a name before an FQL string reads the database under it. It rejects a non-Python name, a dunder name and every name in `FQL_RUNTIME`.            |
| `is_python_name`                       | Whether Python reads a name as itself: an identifier, no keyword, and unchanged by NFKC normalization.                                                 |

A `Reference`'s `ref_key` is the attribute that holds the referenced tuple, not the foreign-key column:
in `join_graph`, the column `b_r_id` has the `ref_key` `renamed`.

`build_dbf` stores the key of each tuple twice: as the key in its relation, and as the key attribute of the tuple
(`dbf.title[7].id == 7`). The FDM does not keep the two equal; the datasets do, and the transpiler relies on it.
It reads the value of a foreign key as the key attribute of the referenced tuple (`movie_id.id`),
and `SELECT t.id` reads the same attribute.
The exception is a key column that is a foreign key with a `ref_key` of its own name: it holds the referenced tuple.

`execute_sql` raises DuckDB's own errors.
After `open()`, the connection reaches no file or URL, not even DuckDB's temp folder `.tmp`:
`FROM "data.csv"` raises a `duckdb.PermissionException`.
SQL cannot switch file access on again (`duckdb.InvalidInputException`)
nor set a temp folder again (`duckdb.PermissionException`).
`INSTALL`, or a `LOAD` of an extension that is not loaded yet, fails with a `duckdb.PermissionException`;
a query that needs such an extension (e.g. `read_xlsx`) fails with a plain `duckdb.Error`.
Install and load extensions in `build_connection`.
`execute_fql` raises `FQLExecutionFailed` or `NotTabular`, and `ValueError` for an unusable `dbf_name`.
Both raise `DatasetClosed` after `close`.
`open()` raises `ValueError` for a foreign key without a target row, for a reference from or to a table
without a primary key, or for a reference on a column its table does not have, and closes its connection.
`execute_fql` raises `NotExecuted` for an operator that was not called.
`check_matches` matches two values when they are equal and of the same type, also inside a tuple, list or dict,
and in dict keys and set items: `1`, `1.0` and `True` do not match, nor do `Decimal("0.1")` and the float `0.1`.
An `int` and a `Decimal` are both exact numbers and match by value: `1` matches `Decimal("1.00")`.
Where the SQL result holds a float, an `int` or a finite `Decimal` of the FQL result is read as a float
(as infinity when it is too large for a float):
`AVG` over a DECIMAL column gives `2.0` in DuckDB and matches `Decimal("2.00")` in FQL.
The reverse is not true: an `int` or a `Decimal` in the SQL result never matches a float.
Two floats match up to a relative difference of 1e-9, because DuckDB rounds a DOUBLE at each step,
or up to an absolute 1e-12, because a sum that cancels to about 0 keeps only rounding noise.
The noise grows with the terms, so the absolute 1e-12 fits only terms of about 1 or less:
for terms of about 1e5, DuckDB's `SUM` can give `-1.8e-9` where FQL gives `0.0`, which is a mismatch.
Two floats that differ by at most 1e-12 match, even `1e-13` and `9e-13`; `-9e-13` and `9e-13` do not.
A row takes the first row that matches it. Near the tolerance, this can report a mismatch
although another pairing of the rows would match.
NaN matches NaN of the same type.
Dict keys and set items match only as Python compares them (the same object, or `==`):
no float tolerance, and a NaN key or item matches no other NaN.
A statement without rows (DDL, DML, or FQL that is not one expression) returns an empty `QueryResult`
with `from_statement` set. `check_matches` refuses it: it has no result to compare.
A single column aligns by position only with the unnamed column of an FQL scalar; otherwise columns align by name.

## Limits

- FQL is trusted code. `FQL_RUNTIME` withholds the builtins, but this is no security boundary:
  an FQL object reaches `__import__` through `__globals__`. Do not run FQL from an untrusted source.
  Put strings and names into FQL as `repr(...)`, never by string formatting;
  write dates and times as `date(...)`, `datetime(...)` and `timedelta(...)`.

- A `Reference` covers one foreign key column. A multi-column foreign key, such as TPC-H `lineitem` to `partsupp`,
  cannot be declared.

- `tpch` needs DuckDB's `tpch` extension, which DuckDB downloads in `open()` unless it is already installed.
  It needs network access and a writable extension directory (`~/.duckdb/extensions/` by default);
  otherwise that `open()` raises `duckdb.IOException`.

- SQL in `execute_sql` can still break its own dataset: once DuckDB's profiling output or file logging is on,
  every later statement fails, and once file logging was on, `close()` can abort the Python process
  (a DuckDB bug). Avoid `SET profiling_output` and `CALL enable_logging(storage = 'file')`.

- An open dataset has no temp folder, so DuckDB cannot spill to disk: a query beyond DuckDB's memory limit fails.
  If `build_connection` already spilled to disk, `open()` raises `duckdb.NotImplementedException`.

## Datasets

| Name                    | Data                        | Content                                                                                                                                  |
|-------------------------|-----------------------------|------------------------------------------------------------------------------------------------------------------------------------------|
| `movies`                | always                      | A small hand-written database in the IMDB schema of the JOB queries. Use it for cases that must execute and match.                       |
| `job`                   | never                       | The full IMDB dump (about 4 GB of CSV), schema-only: 93 `aka_title.movie_id` values refer to no `title` row.                             |
| `job_seeds`             | if `job/.data_seeds` exists | Up to 3 rows of the join of every JOB query, plus every row that they reference.                                                         |
| `tpch`                  | after download, see Limits  | Derived from TPC-H: generated by DuckDB's `dbgen` at scale factor 0.01.                                                                  |
| `special_names`         | always                      | One table `order details`. The names `order details` and `first name` need quotes in SQL. The column `class` is a Python keyword.        |
| `events`                | always                      | One table `events` with a `TIMESTAMP` column `ts`: 6 rows, no NULL. Use it for the cases that read a time of day.                        |
| `no_tables`             | never                       | No tables.                                                                                                                               |
| `join_graph`            | never                       | The synthetic tables `a`, `b`, `c`, `d` with self-references and a renamed reference.                                                    |

All IMDB-based datasets share `imdb/schema.py`.

In `special_names`, the column `project` shadows the FDM method `project`, the column `it's` holds a quote
in its name, the column `"quoted"` holds two double quotes in its name,
and one row holds a quote, a backslash and a line break.
`join_graph` holds the cycle `a` <-> `b`, the diamond `a` -> `b` -> `d` / `a` -> `c` -> `d`, and parallel edges.

### JOB data setup

The JOB data folders (`job/.data` and `job/.data_seeds`) are not in git. Run these commands once,
from the repository root; they need about 8 GB of free disk space:

```
python -m benchmarks.datasets.job.setup.download_job_data
python -m benchmarks.datasets.job.setup.downscale_job_data
```

The first command downloads the dump (1.26 GB) into `job/.data` over HTTPS.
It checks the SHA-256 of the archive (`DATA_SHA256`) before it keeps or extracts the archive,
and stops when the server sends more or fewer bytes than the archive's size, or nothing for a minute.
It does not extract the archive's `schematext.sql`: every load runs the committed `job/schematext.sql`,
so no SQL from a data folder ever runs.
The second command writes `job/.data_seeds`. The CSV files have no header row.

Whether `job_seeds` has data is decided when `benchmarks.datasets` is first imported:
after writing `job/.data_seeds`, start a new Python process (e.g. restart the notebook kernel).
Importing again in the same process changes nothing.

### How `downscale_job_data` works

The downscaler writes the seeds: a copy of the full dump that is small enough to open on both sides,
with two properties:

- every JOB query whose join finds rows on the full dump still finds rows;
- no foreign key refers to a row that the copy does not keep.

It does these steps:

1. **Load.** It refuses to load while `job/.data/imdb.tgz` still exists: then the extraction did not finish.
   It loads the CSV files of `job/.data` into `job/.data/job.duckdb.part`, then renames that file to
   `job.duckdb`. A later run uses `job.duckdb` again. An interrupted load leaves only the `.part` file,
   and the next run loads again. Once `job.duckdb` exists, the CSV files in `job/.data` are no longer read.
2. **Harvest the seeds.** For each JOB query, it runs a changed query that keeps the original query from `FROM` on.
   That query returns the `id` of each table alias, for the first 3 rows of the join in id order.
   These rows are the seeds. A query whose join finds no rows is noted.
3. **Close the seeds.** It adds every row that a seed row refers to, and repeats until no rows are added.
4. **Write and check.** It writes one CSV file per table into `job/.data_seeds.part`.
   Then it loads that folder and stops with `GuaranteeViolated` in two cases:
   a JOB query whose join finds rows on the full dump finds none, or a foreign key refers to a row that is not kept.
   Only when both checks pass does it replace `job/.data_seeds` with that folder;
   until then, the seeds of an earlier run stay as they were.

The seed closure (step 3) adds every row that a kept foreign key refers to.
The full dump itself has foreign keys without a target row (see the `job` dataset above):
if a seed row had one, the check in step 4 would stop the run.

### Source and terms of the JOB data

Information courtesy of IMDb (https://www.imdb.com). Used with permission.

The JOB data is the IMDb snapshot of May 2013 that the Join Order Benchmark
([Leis et al., PVLDB 9(3), 2015](https://www.vldb.org/pvldb/vol9/p204-leis.pdf)) runs on.
`download_job_data` fetches it from CWI (<https://event.cwi.nl/da/job/>); it is not part of this repository,
and the AGPL of funqDB does not apply to it.

- IMDb allows only personal and non-commercial use of its data
  ([Can I use IMDb data in my software?](https://help.imdb.com/article/imdb/general-information/can-i-use-imdb-data-in-my-software/G5JTRESSHJBBHTGX)).
- CWI provides this copy only for query optimizer experiments in database systems engineering or scientific research
  ([readme.txt](https://event.cwi.nl/da/job/readme.txt)). Use it for nothing else.
- Do not commit, upload or publish the folders `job/.data*` (including `job.duckdb`) or files made from them:
  they are copies of IMDb data. git ignores these folders.
- `job/schematext.sql` is `schema.sql` of [viktorleis/job](https://github.com/viktorleis/job) (commit `fa6f033`),
  under the MIT License, Copyright (c) 2023 Viktor Leis (see [`LICENSE`](../job/queries/LICENSE)),
  without the `NOT NULL` of four columns that the CWI copy's own schema leaves nullable too.

### TPC-H

This workload is derived from the TPC-H Benchmark and is not comparable to published TPC-H Benchmark results,
as this implementation does not comply with all requirements of the TPC-H Benchmark.

The data is generated by `dbgen`, which DuckDB's `tpch` extension ships under the
[TPC End User License Agreement](https://www.tpc.org/TPC_Documents_Current_Versions/txt/EULA_v2.2.0.txt).
`dbgen` is not part of this repository; DuckDB downloads it with its `tpch` extension.

## Adding a dataset

A dataset subpackage is inside the package, so it can import the internal module `benchmarks.datasets.dataset`.

1. Declare a `DatasetDefinition` in a new subpackage. Give it a `build_connection` that returns a populated
   DuckDB connection in memory (`duckdb.connect()` without a file name): the file-access block of `open()`
   leaves a database file reachable. Leave it out for a dataset without data, such as `join_graph`.
2. In `build_connection`, call `declare_primary_keys` from `benchmarks.datasets.dataset`,
   so that DuckDB also rejects a duplicate key. The JOB datasets need not: `job/schematext.sql` declares the keys.
   Write every name into SQL with `quote_identifier`, and every value as a `?` parameter.
3. Add the definition to `DATASETS` in `registry.py`.
