# Benchmark Tools

This directory holds the SQL transpiler (`ir/`, `parse/`, `render/`, `sql/`, `pipeline/`, `limitations.py`),
its app (`app/`) and the code that writes reports (`report/`, `shared/`).
See [report/README.md](report/README.md) for the reports. This file describes the transpiler.

## SQL Transpiler

The transpiler changes SQL into FQL. It shows which SQL FQL can already express.
It is not an SQL interface for funqDB.

`pipeline/run.py` calls the stages below in order. On a dataset with data, it also runs the FQL and the SQL,
and compares their rows (see [The pipeline](#the-pipeline)).

### The app

`app/server.py` is a local web page: type SQL, select a dataset and the `Config` styles,
and see the result of each stage while you type. Start it from the repository root:

```bash
uv run python -m benchmarks.tools.app.server
```

Then open http://127.0.0.1:8000. The app listens only on `127.0.0.1`.
It answers only its own page: a request under another `Host` than `127.0.0.1:8000` or `localhost:8000`,
from another `Origin`, or with a body that is not `application/json` gets status 403.
A script that writes changes only a copy of the dataset: the next run reads the original data again.


### Files

| Path                              | Purpose                                                                         |
|-----------------------------------|---------------------------------------------------------------------------------|
| `app/server.py`                   | `TranspilerApp`, `TranspilerServer`: the local web app over `run_live_script`.  |
| `app/index.html`                  | The page of the app.                                                            |
| `pipeline/run.py`                 | `run_script`, `run_live_script`: run a script through all stages.               |
| `pipeline/stages.py`              | `Stage`: the stages in order, and the status column of each.                    |
| `pipeline/results.py`             | `StatementResult`, `ScriptResult`: the status and the output of each stage.     |
| `pipeline/row_order.py`           | `RowOrder`: the ORDER BY keys as result positions, to check the row order.      |
| `pipeline/script_schema.py`       | `ScriptSchema`: the schema of a script, with the keys that its DDL changed.     |
| `limitations.py`                  | `Limitation`, the catalogue, and `UnsupportedSql`, the error that names one.    |
| `Limitations.md`                  | Each limitation and why it exists; a test compares it with `limitations.py`.    |
| `sql/optimization.py`             | `OPTIMIZER_RULES`: sqlglot's rules, adapted, with `factor_common_conjuncts`.    |
| `parse/sql_baseline.py`           | `reject_non_baseline_sql`: an allow-list of the SQL the transpiler looks at.    |
| `parse/type_checks.py`            | `reject_ill_typed_sql`: rejects typed SQL that FQL would read otherwise.        |
| `parse/statement_parser.py`       | `parse_statement`: the current entry point; returns a `Statement`.              |
| `parse/query_parser.py`           | `parse_query`: returns a SELECT as a `Query`.                                   |
| `parse/join_tree_parser.py`       | `read_from`, `split_conditions`; `build_join_tree` returns the `JoinTree`.      |
| `parse/expression_parser.py`      | `parse_where_expression`, `parse_value_expression` and others: `Expression`s.   |
| `parse/cte.py`                    | `CteDefinition`: a CTE as the query that reads it inlines it.                   |
| `parse/parse_state.py`            | `ParseState`: what the parser knows about a query beyond its IR.                |
| `parse/node_args.py`              | Helpers for sqlglot nodes: `arg_names`, `sql_conjuncts`.                        |
| `render/statement_renderer.py`    | `StatementRenderer`: renders a `Statement` as FQL.                              |
| `render/query_renderer.py`        | `QueryRenderer`: renders a `Query` as one FQL expression.                       |
| `render/structured_predicates.py` | `StructuredPredicates`: a condition as `fql.predicates` objects where one fits. |
| `render/config.py`                | `Config`: the database name and the style of the rendered FQL.                  |
| `render/like.py`                  | `LikePattern`: the shape of a LIKE pattern, and its regular expression.         |
| `render/fragments.py`             | Attribute paths and literals, as both predicate forms render them.              |
| `render/fql_names.py`             | The names that rendered FQL binds, and the names FDM cannot address.            |
| `ir/statements.py`                | The IR of a statement: `Statement` and its subtypes.                            |
| `ir/query.py`                     | The IR of a query: `Query`, `Output`, `OrderKey`, `Limit`, `GeneratedColumns`.  |
| `ir/expressions.py`               | The IR of a value or condition: `Expression` and its subtypes.                  |
| `ir/join_equalities.py`           | The equalities between aliases: `Edge`, `ForeignKeyEquality`, `ReferenceRead`.  |
| `ir/join_tree.py`                 | `AliasGraph`, `JoinTree`, `Join`: see [below](#from-alias-graph-to-join-tree).  |
| `ir/paths.py`                     | `Path`: how a query reaches the tuple of an alias.                              |
| `ir/names.py`                     | Names that the transpiler makes up: `fresh_name`, `as_python_name`.             |


### Stages

| Stage            | Code                                          | Result                                         |
|------------------|-----------------------------------------------|------------------------------------------------|
| SQL Parsing      | sqlglot                                       | An sqlglot AST.                                |
| Baseline check   | `parse/sql_baseline.py`                       | `UnsupportedSql` for SQL outside the baseline. |
| SQL Optimization | `sql/optimization.py`, `parse/type_checks.py` | A normalized AST.                              |
| IR Parsing       | `parse/`                                      | A `Statement` from `ir/`.                      |
| Rendering        | `render/`                                     | FQL text.                                      |
| FQL Execution    | `pipeline/run.py`, `benchmarks.datasets`      | The FQL rows. Only with data.                  |
| Result Match     | `pipeline/run.py`, `pipeline/row_order.py`    | The FQL rows compared with DuckDB's.           |

1. **SQL Parsing.** sqlglot reads the text in its default dialect (`SQL_READ_DIALECT`).
2. **Baseline check.** The baseline is ISO SQL-92, plus what the JOB and TPC-H queries use,
   plus OFFSET and BOOLEAN. All JOB queries and all TPC-H queries but Q13 pass.
   The check also rejects a name with a schema and an alias with a column list (as in Q13),
   because the later stages would ignore them.
3. **SQL Optimization.** The rules of `OPTIMIZER_RULES` normalize the SELECT, in the DuckDB dialect,
   which resolves names case-insensitively.
   After `qualify`, every column names its alias.
   The schema reaches sqlglot through `quoted_schema`, so that a name with quotes in it, such as `"quoted"`, keeps them.
   The rule `ill_typed_sql_rule` then runs the type checks on the statement as written,
   because later rules convert values. Other ill-typed SQL is not looked for.
   Next, `factor_common_conjuncts` moves the conjuncts that all branches of an OR share out of the OR.
   sqlglot's `normalize` does not do this when the CNF of the OR is too large, as in TPC-H Q19.
   `OPTIMIZER_RULES` leaves out three of sqlglot's rules:
   - `unnest_subqueries` turns EXISTS and IN into a LEFT JOIN on a CTE, which do not translate.
     The IR holds the subquery instead.
   - `optimize_joins` raises a `Cycle error` when a subquery reuses an outer alias.
   - `pushdown_predicates` loses rows when one branch of an OR joins two tables:
     of `p.size BETWEEN 1 AND 3 OR p.pk = l.lk` it keeps only `p.size BETWEEN 1 AND 3` as a filter on `p`.
     The parser reads the conditions of ON and WHERE together, so it does not need the rule.
4. **IR Parsing.** `parse_statement` reads the AST:
   - `parse_query` reads FROM, ON and WHERE, and builds the join tree (see below).
   - It then reads the remaining conditions, SELECT, GROUP BY, HAVING, DISTINCT, ORDER BY and LIMIT in this order.
   - `Update` and `Delete` read their rows through a `Query`.
     `Insert` holds its values, and `Update` holds its assignments.
5. **Rendering.** `StatementRenderer` writes the `Statement` as FQL text in the style that `Config` selects:
   - A query becomes one expression on the database `dbf_name`. A write statement becomes Python statements that
     change it.
   - Each SQL name is rendered as a Python string literal (`repr`), or as a dot access with `AttributeAccess.DOT`
     where the name is a plain attribute.
   - `PredicateForm.STRUCTURED` renders each conjunct of a filter as `fql.predicates` objects where it can, and as
     a lambda where not.
   - LIKE with `_`, or with `%` inside the pattern, becomes `re.fullmatch` with `(?s)`, so that `%` and `_` also
     match a line break.

### The pipeline

`run_script` runs a script statement by statement.
It stops at the first failing statement, as an SQL client does.
For each statement, a `StatementResult` holds a status per `Stage` and the output of each stage.
A stage failure is caught and recorded at its stage: an `UnsupportedSql`, an sqlglot error, a `ValueError` for SQL
that the parser refuses, a failed FQL run, a result that is not rows, a mismatch, or reference SQL that DuckDB refuses.
Any other exception, such as a programming error or `DatasetClosed`, reaches the caller.
The result names the `Limitation` of an `UnsupportedSql`, and `REFERENCE_NOT_ROW_COMPARABLE` for a reference
in the FQL result.
A `ScriptResult` holds the script as given and its statements. It derives the rest from them:
each output is joined in script order, and each status is the weakest of the statements that failed or measured it
(`False`, then `None`, then `True`).
A statement that failed before EXECUTE or MATCH makes that stage `None`; an earlier stage it did not reach is `False`.
Without statements, every stage after PARSE_SQL is `None`.

- **Execution and match.** Only a `LoadedDataset` has data.
  On another dataset, or with `render_only`, these two stages stay `None`.
  The reference is the input SQL, not the optimized one, run in DuckDB. sqlglot writes it again for DuckDB, with
  every name quoted, and spells out what DuckDB reads differently, such as `NULLS FIRST` after an ORDER BY key.
  Its result columns get, by position, the names of the query's outputs in the IR, which FQL uses too.
  After `open()`, DuckDB reaches no file or URL, so a file named as a table in a subquery that the optimizer
  dropped cannot be read.
  FQL rows are compared in the column order of the SQL result, as a multiset (see `check_matches`).
- **ORDER BY.** The rows are compared as a multiset. Then each side must be sorted by the ORDER BY keys,
  as far as the keys are output columns: a key that is not selected, and every key after it, is not checked.
  So tied rows can come in any order. A float NaN sorts above every other float, as in DuckDB.
  With LIMIT, the two sides can keep other rows when rows tie at the cut. If the rows differ, DuckDB runs the query
  again without LIMIT and OFFSET. If these rows tie across the start or the end of the kept rows, the ORDER BY keys
  of both sides must still match in order, and each FQL row must match a row of its own among them;
  then MATCH stays `None`, and `not_compared` says why. FQL columns that do not align with DuckDB's, or any other
  difference, are a mismatch.
  Only the selected keys decide a tie. Rows that tie on them may still differ on a key that is not selected; the
  rows do not show it, so the check cannot tell them apart and counts them as tied.
- **Floats.** DuckDB gives AVG and a DECIMAL division as DOUBLE, but ISO SQL and FQL keep an exact `Decimal`.
  Where DuckDB has a `float`, `check_matches` reads an FQL `int` or `Decimal` as a `float`, and it compares floats
  up to a relative 1e-9, because DuckDB rounds at each step. The FQL rows are shown as FQL gives them.
- **MATCH of a write.** A write gives no rows, so its MATCH stays `None` when both sides ran it.
  A query later in the same script compares its effect. A passed write does not weaken the script's MATCH.
- **DDL.** `ScriptSchema` gives each statement the keys after the DDL before it. The dataset keeps its own keys.
  The columns are the dataset's: without execution, a later statement does not see the columns of a created table,
  and still sees those of a dropped one.
- **Writes.** A statement `mutates` when it was executed and is a write, or its FQL adds a computed attribute,
  which changes the stored tuples. `run_live_script` discards the dataset after a script that mutates or raised,
  so that the next run reads the original data.

### Write statements

Stage 3 applies only to a SELECT. A write statement skips the optimizer,
so `parse_statement` does this part itself:
it normalizes the names, qualifies and types the statement, and runs the type checks.

A value that INSERT or UPDATE writes must have exactly the type of its column:
`2` into a DOUBLE is rejected, as SQL would convert it and FQL stores it as it is.
A literal key written into a foreign key becomes a `ReferencedTupleExpression`, the tuple that the key names.

### The schema

The parser reads a `Schema` from `benchmarks.datasets`. It has three parts:

| Part           | Needed for                                                       | Without it                                                                                                                                                                                                |
|----------------|------------------------------------------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `references`   | Optional. Reading a foreign key as a reference, and join edges.  | The column is a plain value: its equality stays a filter, and both aliases stay roots.                                                                                                                    |
| `primary_keys` | Required for INSERT, and for the target table of each reference. | INSERT raises `TABLE_WITHOUT_PRIMARY_KEY`. A join along the reference, or a read of its value, raises `FOREIGN_KEY_AS_VALUE`. UPDATE does not protect the key.                                            |
| `columns`      | Optional. SQL types, star expansion and unqualified columns.     | Every type is unknown and trusted, so no type check refuses it. A star stays unexpanded, an unqualified column of several tables raises `OptimizeError`, and INSERT and UPDATE do not check column names. |

A dataset without a reference database has empty `columns`.
Table and column names in the schema must be lower case: a write lowercases the unquoted names of its statement
and then looks them up as written, so a mixed-case name such as `Orders` is not found.


### The IR

The IR holds one statement in terms of FDM: it reads tuples along references, not rows of joined tables.
It holds no sqlglot node. The parts nest as follows:

```text
Statement
├── Query                 a SELECT
│   ├── JoinTree          the aliases, as a tree with at most one join
│   │   └── Path          how to reach the tuple of an alias from a root
│   └── Expression        conditions and values, which read a Column along a Path
├── Insert                the table, its key, its columns and its rows of Expressions
├── Update                a Query for the rows to change, and its Assignments
├── Delete                a Query for the rows to delete
├── CreateTable           the table and its key
└── DropTable             the table
```

**`Query`** (`ir/query.py`) holds one clause per field:

| Field                        | SQL clause or meaning                                                   |
|------------------------------|-------------------------------------------------------------------------|
| `tree`                       | The join tree. (see [below](#from-alias-graph-to-join-tree))            |
| `enclosing`                  | The query this subquery is nested in; `None` for the outermost.         |
| `stated_condition`           | The conjuncts of ON and WHERE that are no join equality.                |
| `outputs`                    | The SELECT list: each `Output` is a `Column`, shown under a name.       |
| `computed_columns`           | Values computed per tuple, such as `t.year + 1`.                        |
| `aggregates`                 | Aggregates, such as `SUM(t.year)`.                                      |
| `aggregate_computed_columns` | Values computed from aggregates, such as `SUM(t.year) + 1`.             |
| `group_keys`                 | GROUP BY, and the selected columns of a DISTINCT query.                 |
| `having_condition`           | HAVING.                                                                 |
| `regroups`                   | True for DISTINCT on a grouped query: its groups are grouped once more. |
| `order_keys`, `limit`        | ORDER BY, and LIMIT with OFFSET.                                        |

The property `condition` gives the tree's identities, its reference tests, then `stated_condition`.
A reference test (`ref IS NOT NULL`) makes sure that each reference the tree follows outside the join is mapped.
The SQL join drops a row without the referenced tuple, and a read in one branch of an OR may never happen.
A test is left out where a WHERE conjunct is an IS NOT NULL test or a comparison other than `<>`, and that conjunct
itself checks a column of the chain end: not below CASE, IS NULL or a nested comparison, and not as an IN option.
The three `GeneratedColumns` fields give each expression a `Column` that the other clauses read by name.
An expression that a query uses twice gets one column.

**`Expression`** (`ir/expressions.py`) is one node of a value or a condition:

| Kind       | Nodes                                                                                                               |
|------------|---------------------------------------------------------------------------------------------------------------------|
| Reads      | `Column`: the attribute at the end of a `Path`, or an output by name when it has no path.                           |
| Constants  | `Literal` (`None` is NULL), `IntervalExpression`.                                                                   |
| Operators  | `UnaryExpression`, `BinaryExpression`, `ParenExpression`.                                                           |
| Tests      | `BetweenExpression`, `InExpression`, `LikeExpression`, `IsNullExpression`, `IsBooleanExpression`.                   |
| Functions  | `CaseWhenExpression`, `SubstringExpression`, `ExtractExpression`, `CastExpression`, `AggregateExpression`.          |
| Subqueries | `ExistsExpression`, `InSubqueryExpression`, `SubqueryExpression`: each holds a `Query`.                             |
| References | `TupleIdentityExpression`: two reads lead to one tuple. `ReferencedTupleExpression`: the tuple a written key names. |

A foreign key is a key value in the IR: `resolve_column` gives a `Column` with a `key_attribute`, which reads the
key of the tuple under the reference's `ref_key` (`movie_id` → `movie_id.id`).
Four uses take the reference itself (`Column.as_reference`, a `Column` with `is_reference_column`):
two foreign keys into one table compare by the tuple they lead to (`is`, not `==`), also in an IN list;
a foreign key compared with the key of its target table, for example in a correlated subquery,
becomes a `TupleIdentityExpression` with the tuple of that key; `IS NULL` tests the reference; `COUNT(fk)` counts it.
A group holds the key values of its group keys, but neither references nor the grouped tuples. So the first three
uses keep the key value where a group is read: in HAVING and in ORDER BY of a grouped query
(`ParseState.post_group`), and in a subquery that reads a group key of its enclosing query. A computed group key
that HAVING or ORDER BY repeats is read as GROUP BY read it, so that the renderer finds it again.

Names, such as output names, INSERT columns and LIKE patterns, reach the IR as written.
The renderer writes each one with `repr()`, so that no name becomes code.

A correlated column keeps the `Path` of the enclosing query: `Path.depth` tells which query it reads.

### From alias graph to join tree

SQL states a join as equalities between aliases. FDM follows references from a tuple.
So the parser changes the equalities into a tree, with at most one join.

#### Step 1: read the equalities

`split_conditions` sorts each condition of FROM, ON and WHERE:

| Condition                                | Result               | Meaning                                         |
|------------------------------------------|----------------------|-------------------------------------------------|
| A foreign key = the key of its target    | `Edge`               | The reference of `source` leads to `target`.    |
| A foreign key = a foreign key, one table | `ForeignKeyEquality` | The two references lead to one tuple.           |
| Any other condition                      | Stays a condition    | A filter on the query.                          |

`build_join_tree` removes an edge that is stated twice and makes an `AliasGraph`.
`AliasGraph.tree()` then does steps 2 to 6.

#### Step 2: attach the foreign-key equalities

Each `ForeignKeyEquality` becomes edges, so that the later steps read only edges:

- Both references already lead to one alias: nothing to add.
- One reference leads to an alias: the other reference gets an edge into that alias too.
- Neither does: both get an edge into a new provisional alias of the target table, such as `title_0`.

A provisional alias is a Python name: each character that Python does not allow in a name becomes `_`.
So the table `order details` gives `order_details_0`.

#### Step 3: break the cycles

A walk starts at the roots, or at the first alias in declaration order if no roots exist.
Then it starts at each alias that it did not reach. It removes each edge that closes a cycle.
The removed edge becomes an identity: the tuple at its end must be the tuple of the alias it leads back to.

```text
a ── r ──▶ b
▲          │
└─── s ────┘     keeps r, removes s

identity: a.r.s is a
```

This graph has no root, as every alias has an incoming edge.
So the walk starts at the first alias in declaration order, here `a`.
The removed edge was the last incoming edge of `a`, so `a` becomes the root of the tree.

#### Step 4: resolve the hubs

A hub is an alias with more than one incoming edge. In a tree, each alias keeps only one incoming edge per component.
The components are the groups of roots that are already connected.
The reach of a hub is the number of roots with a chain of edges to it. The hub with the largest reach comes first.
If two hubs have the same reach, the hub that comes first in topological order comes first.
Before a hub, its upstream hubs come first, in topological order.
A hub groups its edges by the first root that reaches each source.
So each upstream hub must have joined the other roots of that source before.

This order is a heuristic that aims at fewer join members. It counts roots, not the aliases on the chains to a hub.
So with long chains into the hub of the largest reach, another order can give fewer join members.

**Edges from one component.** The hub keeps the first edge in stated order. Each other edge becomes an identity.

```text
a ── r ──▶ b ── u ──▶ d          a ── r ──▶ b ── u ──▶ d
│                     ▲    ==>   │
└─ s ──▶ c ── v ──────┘          └─ s ──▶ c

identity: a.s.v is a.r.u
```

**Edges from several components.** The hub keeps one edge per component, and it joins the components.
This is the join of the query.

```text
mc ── movie ──▶ t ◀── movie ── mi       roots: mc, mi       join members: mc, mi, t
```

**A hub whose roots another hub joined.** Here `h` has a reach of 3 and `t` a reach of 2.
So `h` comes first and joins `s1`, `s2` and `s3`.
At `t`, the edges come from one component. So `t` keeps its first edge, and the other edge becomes an identity.

```text
s1 ── t_id ──▶ t ◀── t_id (removed) ── s2
│                                      │
│                                      ▼ h_id
└──────────── h_id ──────────────────▶ h ◀── h_id ── s3

join members: s1, s2, s3, h       identity: s2.t_id is s1.t_id
```

A provisional alias that joins nothing is removed. Its first edge gives no identity.
Each other edge becomes an identity with the first edge.
So `a.x = a.y` on one root removes two edges and gives one identity, `a.y is a.x`, without a new alias.
A provisional alias with a larger reach comes before a declared hub.
Then the declared hub can find one component and join nothing.

**Roots that no hub connects.** In `FROM a, b` without an edge, both stay roots and both are join members.
No edge is added, and a condition that reads both stays on the join tuples.

#### Step 5: assign the paths

Each root walks down its edges. Each alias gets one `Path` per root that reaches it,
for example `Path(0, "t", "mc", ("movie",))`.
A column reads along such a path: `t.year` is `mc.movie.year`. `path_of` gives the path from the first root.

#### Step 6: state the identities

Each removed edge gives at most one `TupleIdentityExpression`, in stated order (see step 4 for the exception).
An identity that is trivial or that repeats another is left out.
`parse_query` sets the WHERE conjuncts as `Query.stated_condition`.
`Query.condition` puts the identities in front of them.

#### The result

| `JoinTree` member | Meaning                                                                 |
|-------------------|-------------------------------------------------------------------------|
| `roots`           | The aliases that no edge leads to.                                      |
| `is_joined`       | True with two or more roots.                                            |
| `join_members`    | The roots, the hubs that join them and the aliases between them.        |
| `identities`      | The conditions that the removed edges left.                             |
| `path_of(alias)`  | How to read `alias`; `None` for an alias of another query.              |
| `join(condition)` | A `Join`, which splits `condition` over the roots; `None` for one root. |

`join` pushes each conjunct into a root that reaches all the aliases it reads, and rebases its paths on that root.
A root that answers more conjuncts comes first, then the earlier root.
A conjunct with a subquery stays on the join tuples.

`Join.dropped_edges` names the schema references between members that are no edge of the join,
so that the join does not follow them. It leaves out two kinds of references:
- a self-reference, as FQL never follows one;
- a reference into a root with a pushed conjunct, as the filtered root is a new relation that no reference leads to.

It is empty when a table has several members, as FQL refuses a relation entered under several names.

### Tests

`tests/benchmarks/tools/` has the same layout as this directory, with at most one test file per source file.
Modules of plain dataclasses, such as `ir/join_equalities.py`, have none.
`tests/benchmarks/tools/framework/parsing.py` holds the helpers that parse SQL for a test.
`framework/rendering.py` renders SQL as FQL and runs both on a dataset.
The section `## SQL transpiler` of `SPEC.md` names the tests of each feature.

#### The test catalog

The catalog runs SQL through the pipeline and states how far each statement gets.
Each `Case` (`testcases/case.py`) holds the SQL, the dataset, the last `Stage` it `reaches`,
and the `Limitation` that stops it, if any. A pinned `expected_fql` must match the rendered FQL exactly.

| File                         | Cases                                                                 |
|------------------------------|-----------------------------------------------------------------------|
| `testcases/feature_cases.py` | The cases of each SQL feature, on the small datasets.                 |
| `testcases/job_cases.py`     | The 113 JOB queries on `job_seeds`. Skipped without the JOB data.     |
| `testcases/tpch_cases.py`    | The 22 TPC-H queries.                                                 |

`test_catalog.py` runs every case and writes one report per catalog to `tests/benchmarks/tools/artifacts/`.
It writes a report only after a run of all its cases, so a `-k` run changes no artifact.
The default run leaves out the TPC-H queries that take long (Q2, Q11 and Q22, marked `slow`),
so it writes no TPC-H report. This run executes all 22 queries and writes it (about 3 minutes):

```bash
uv run pytest tests/benchmarks/tools/test_catalog.py -k test_tpch -m "slow or not slow"
```

The reports are not in git: the folder is ignored, because the JOB rows come from locally generated data.
`test_cases.py` checks that each case is consistent: for example, a case has a limitation exactly when it stops early.
Each case with a limitation shows it in the report. The run checks it only where the pipeline raises a limitation;
for a case that fails while its FQL runs or at the row comparison, the report marks it as a diagnosis.
A fast test runs two matching cases in every `Config` style in each run.
The slow test `test_style_combinations_change_only_the_rendering` does this for each matching case:

```bash
uv run pytest tests/benchmarks/tools/test_catalog.py -m slow
```

After an intended change of the rendered FQL, run the catalog, then update the pins from the new report:

```bash
uv run python -m tests.benchmarks.tools.update_expected_fql
```

### Limitations

SQL that the transpiler cannot translate raises `UnsupportedSql` with one `Limitation`.
[`Limitations.md`](Limitations.md) lists each limitation and why it exists.
The limitations are categorized as:
- `rejected`: SQL that is specifically rejected by the transpiler and is not intended to be transpiled.
- `limitation (transpiler)`: SQL that the transpiler cannot translate
  due to limitations in its implementation or design.
- `limitation (fql)`: SQL that FQL cannot express, or cannot run in acceptable time,
  due to limitations in FQL or the functional data model itself.

The parser assumes SQL that a database accepts; it does not look for every invalid statement.
Invalid SQL that it meets is catalogued, or raises `ValueError` or, for a name that does not resolve,
sqlglot's `OptimizeError`.
