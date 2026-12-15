# Transpiler limitations

Index of every known limitation of the SQL → FQL transpiler. The source of truth is
`Limitation` in [`limitations.py`](limitations.py): the transpiler
raises it as `UnsupportedSql` (message `[<category>] <NAME>: …`).
`tests/benchmarks/tools/test_limitations.py` fails when this file and the enum
disagree, so **update both together**.

The limitations are grouped by the change that would lift them, so one group is one
piece of work:

- **rejected**: SQL FQL deliberately does not follow. Not open work. Invalid SQL is
  catalogued, or raises `ValueError` or, for a name that does not resolve, sqlglot's
  `OptimizeError`.
- **limitation (transpiler)**: open work in `parse/` and `render/` only. FQL/FDM stay
  unchanged. Each entry has a note on how to implement it.
- **limitation (fql)**: needs a change or a decision in FDM / FQL first. Only then can
  the transpiler follow.

## rejected

### R1 FDM holds references and keeps them intact

| Limitation                     | Why                                                                     |
|--------------------------------|-------------------------------------------------------------------------|
| `REFERENCE_NOT_ROW_COMPARABLE` | A result attribute holding a reference is not comparable with SQL's id. |
| `REFERENTIAL_INTEGRITY`        | FDM refuses to delete a referenced tuple or to refer to a missing one.  |

### R2 No arbitrary rows: FQL relations are unordered, and cardinality is not assumed

| Limitation                | Why                                                                          |
|---------------------------|------------------------------------------------------------------------------|
| `LIMIT_WITHOUT_ORDER`     | Picks arbitrary rows.                                                        |
| `OFFSET_WITHOUT_LIMIT`    | A subset keeps a counted number of ranked tuples.                            |
| `LIMIT_ZERO`              | Reads only the column names of a result; a relation without tuples has none. |
| `SCALAR_SUBQUERY_ROWS`    | Relies on the data holding at most one row.                                  |
| `EXISTS_OVER_AGGREGATE`   | Always true.                                                                 |
| `HAVING_WITHOUT_GROUP_BY` | FQL's ungrouped aggregate is one value, not a relation to filter.            |

### R3 Relations are keyed mappings

| Limitation                      | Why                                                                                                                                                   |
|---------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------|
| `DUPLICATE_OUTPUT_NAME`         | A tuple holds one value per name.                                                                                                                     |
| `INSERT_WITHOUT_COLUMNS`        | A tuple is a mapping, not a position list.                                                                                                            |
| `TABLE_WITHOUT_PRIMARY_KEY`     | A relation stores its tuples under a key.                                                                                                             |
| `UPDATE_PRIMARY_KEY`            | The key names the tuple; changing it is no update.                                                                                                    |
| `COMPUTED_ALIAS_SHADOWS_COLUMN` | A computed key may not shadow a stored one, and one that names an unmapped column lands in the stored tuples; renaming around it would bloat the FQL. |
| `OPERATOR_PARAMETER_NAME`       | An aggregate is a keyword argument of its operator, so it cannot be named like the operator's parameter (`self`, `input_function`).                   |

### R4 No FDM counterpart

| Limitation                  | Why                                                                                                                                      |
|-----------------------------|------------------------------------------------------------------------------------------------------------------------------------------|
| `WILDCARD_WITH_EXPRESSIONS` | Without a schema the star is not expanded, so it cannot be combined with other outputs or with DISTINCT, and a star reads one root only. |
| `UNSUPPORTED_STATEMENT`     | ALTER (FDM has no schema to alter), GRANT, REVOKE, COMMIT, ROLLBACK.                                                                     |
| `SCHEMA_QUALIFIED_TABLE`    | A dataset is one namespace of relations; it has no schemas.                                                                              |
| `EXTRACT_TIMEZONE`          | FDM dates carry no timezone.                                                                                                             |

### R5 Dialect-specific or invalid SQL, and SQL that Python reads otherwise (`parse/type_checks.py`)

| Limitation              | Why                                                                                                                                                                                                                    |
|-------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `DIALECT_SPECIFIC`      | Outside the baseline: ISO SQL-92, plus WITH and LIMIT (JOB, TPC-H), plus OFFSET and BOOLEAN by decision. So also a SELECT without FROM. A literal count of LIMIT and OFFSET is a non-negative whole number (SQL:2008). |
| `INVALID_AGGREGATE_USE` | An aggregate in a value of one row (`WHERE COUNT(*) > 1`), or beside a column that is no group key; SQL refuses both.                                                                                                  |
| `DATE_VS_TIMESTAMP`     | DuckDB widens DATE + INTERVAL to a TIMESTAMP; ISO SQL and FQL keep a DATE.                                                                                                                                             |
| `LITERAL_TYPE_COERCION` | Python would compare exact values where ISO SQL either rounds or truncates.                                                                                                                                            |
| `INEXACT_INTERVAL`      | Python drops an interval's fraction and a date's sub-day shift without an error.                                                                                                                                       |

## limitation (transpiler)

### T1 Scalar expressions: `parse/expression_parser.py` + `render/`

| Limitation               | SQL                                                                                                                               | How to implement                                                                            |
|--------------------------|-----------------------------------------------------------------------------------------------------------------------------------|---------------------------------------------------------------------------------------------|
| `SUBSTRING_BOUNDS`       | bounds that are no integer literals                                                                                               | Render SQL-92's positions as a slice expression, e.g. `s[max(a - 1, 0):max(a - 1 + n, 0)]`. |
| `EXPRESSION_TOO_DEEP`    | about 400 chained `+` or 600 chained `OR`                                                                                         | Read a chain of one operator iteratively, as sqlglot does.                                  |
| `UNSUPPORTED_EXPRESSION` | SQL-92 kinds (COALESCE, UPPER, TRIM, BIT_LENGTH, ANY / ALL / SOME, …), `DEFAULT` in SET, a fractional INTERVAL, VALUES as a query | Add one IR node + render per function or quantifier. Bind each new name in `FQL_RUNTIME`.   |

### T2 Type conversions: helpers in `fql_runtime.py`, each bound in `FQL_RUNTIME`

| Limitation         | SQL                                           | How to implement                                                                                                                |
|--------------------|-----------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------|
| `INEXACT_CAST`     | CAST to INT / DECIMAL / FLOAT / …             | Helpers with SQL semantics: round-half-away-from-zero for INT, `Decimal.quantize` for DECIMAL(p,s), float32 rounding for FLOAT. |
| `TEMPORAL_CAST`    | CAST of a non-temporal / other temporal value | Render `datetime.combine(d, time())` (DATE → TIMESTAMP), `ts.date()`, and `date.fromisoformat(text)` (text → DATE).             |
| `TEMPORAL_LITERAL` | SQL-92 literal Python misreads                | Unpadded fields (`'1995-3-1'`): parse the parts at transpile time and emit the ISO literal. TIME / time zone: no FDM type yet.  |

### T3 Outputs: `parse/query_parser.py` + `render/query_renderer.py`

| Limitation                      | SQL                                                                                | How to implement                                                                                                                                                                                                                                             |
|---------------------------------|------------------------------------------------------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `PROJECT_DROPS_COMPUTED_SOURCE` | a computed output whose source is not selected (TPC-H Q8), or whose source name holds another output (`mc.movie_id AS id, mc.id * 2 AS n`) | Render the computed outputs as one `transform_items` in place of `add_computed` + `project()`.                                                                                                                                                               |
| `JOIN_ROWS_READ_ONLY`           | a computed group key or aggregate argument over a join (TPC-H Q9)                  | Compute it with `transform_items` too: copy the row, add the value, freeze the copy.                                                                                                                                                                         |
| `AGGREGATE_MIXED_WITH_COLUMN`   | a group key beside an aggregate in one expression (`t.production_year + COUNT(*)`) | Read the group key as a value of the grouped relation: after `key_to_value`, each group tuple holds it (`tf.production_year + tf._aggregate_0`). Projecting the result needs `transform_items`.                                                              |
| `ATTRIBUTE_NAME_COLLISION`      | an aggregate named like the attribute of a group key (`t.production_year AS c, COUNT(*) AS production_year`), two group keys with one path (`GROUP BY mc.movie_id, t.id` over their join) | Give the colliding attribute a generated name, then name the output with a `project()` keyword (`project(…, c='production_year', production_year='_aggregate_0')`). |
| `NON_LITERAL_LIMIT`             | `LIMIT (SELECT …)`                                                                 | The optimizer already folds constant expressions. Render the scalar subquery as `k`.                                                                                                                                                                         |

### T4 Subqueries and derived relations: bind a relation once (`_cte0 = <fql>`), reference it by name

| Limitation                  | SQL                                               | How to implement                                                                                                                                                                            |
|-----------------------------|---------------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `ALIAS_COLUMN_LIST`         | `AS a(x, y)` on a table, derived table or CTE     | Before the optimizer, rewrite the list into aliases of the derived table's or CTE's select items, in order; for a table, take the column order from the dataset's SQL schema.               |
| `CTE_NOT_INLINABLE`         | grouping / aggregating / renaming CTE (TPC-H Q15) | Bind the CTE's FQL once and treat the name as a relation with the CTE's outputs as attributes.                                                                                              |
| `DERIVED_TABLE_IN_WRITE`    | `FROM (SELECT …) AS d` in a write's subquery      | Run sqlglot's `eliminate_subqueries` on a write too, so that the derived table becomes a CTE as in a query.                                                                                 |
| `SET_OPERATION`             | UNION / INTERSECT / EXCEPT [ALL], CORRESPONDING   | Bind both sides, re-key each by its projected values (FQL's `union` / `intersect` / `minus` are key-based), then apply the operator. UNION ALL keeps duplicates, so it needs distinct keys. |
| `SELECT_SUBQUERY_RECURSION` | scalar subquery in the SELECT list                | Evaluate a subquery that is not correlated once (bind it), and render a correlated one with `add_computed_per_value` per tuple instead of `add_computed` on the relation.                   |

### T5 Joins: `parse/join_tree_parser.py` + `ir/join_tree.py` + `render/query_renderer.py`

| Limitation             | SQL                                                                                                                                                                 | How to implement                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `OUTER_JOIN`           | LEFT/RIGHT/FULL; NATURAL, no known shared column                                                                                                                    | Render `cogroup` with `grouping_keys` over the two sides (a reference as its target's key path, e.g. `o_custkey__c_custkey`). LEFT keeps the groups that hold the preserved side, RIGHT the other side, FULL every group. The optional side stays absent in a group without a match (F1), so an aggregate over it counts 0. Bind `cogroup` in `FQL_RUNTIME`. Open: `cogroup` raises on an unmapped grouping attribute, so a preserved tuple with a NULL key needs its own route. NATURAL: the optimizer expands it to the equalities of the shared columns; without known shared columns, it stays a cross product. |
| `ALIASED_RELATION`     | one table under several aliases, with a reference into it                                                                                                           | Enter each alias as its own copy (`dbf.title.where(lambda i: True)`), and bind each edge of the join tree with `add_reference(source=…, ref_key=…, target=<alias>)`. FDM decision 014 (`origin/feat/aliases-as-relations`, not merged) removes the copies; `add_reference` stays.                                                                                                                                                                                                                                                                                                                                   |
| `FOREIGN_KEY_AS_VALUE` | a foreign key equated with a plain column that is not its target's key (`mc.movie_id = mc.id`); `SET movie_id = id + 1`; any use of a foreign key into a table whose key is not one plain column, also `COUNT(fk)` and `fk IS NULL` | Every other use already reads the key attribute of the referenced tuple (`movie_id` → `movie_id.id`, `resolve_column` in `parse/expression_parser.py`; for the assumption see [datasets](../datasets/README.md)). Join: keep the equality as a filter over the two values in place of an edge. Write: look the tuple up per row (`dbf.<target>[<value>]`). Key: read one key attribute per column of a composite key, and follow the reference again where the key is a foreign key itself; resolve the key attribute only where the value is read, so that `COUNT(fk)` and `fk IS NULL` need none.                                                                                                                           |

### T6 Writes: `parse/statement_parser.py` + `render/statement_renderer.py`

| Limitation              | SQL                                                | How to implement                                                                                                                                                            |
|-------------------------|----------------------------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `INSERT_FROM_SELECT`    | `INSERT … SELECT`                                  | Render the query, loop over its tuples, and assign a `TF` under each row's key.                                                                                             |
| `DML_MODIFIER`          | DROP … CASCADE / RESTRICT, CREATE GLOBAL TEMPORARY | CASCADE: walk the schema's references; RESTRICT: refuse when referenced. GLOBAL TEMPORARY has no FDM notion (candidate for rejected).                                       |
| `UNENFORCED_CONSTRAINT` | CHECK, NOT NULL, UNIQUE, FOREIGN KEY, DEFAULT      | Render constraints on the new RF: `ForeignValueConstraint` for foreign keys, and a values constraint for CHECK / NOT NULL. DEFAULT is filled in when an INSERT is rendered. |

## limitation (fql)

### F1 NULL semantics: a NULL is an unmapped attribute, logic is two-valued ([004](../../docs/changes/004-undefined-attribute-semantics/DECISION.md))

| Limitation                | Why                                                                                                                                                                                                                                                                                                                                               |
|---------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `NULL_IN_PREDICATE`       | SQL drops a row whose predicate is unknown; FQL is two-valued: a comparison over an unmapped attribute is false and its negation true; a value read unguarded (an IN subquery's selected value, an IN list's column option, a reference) drops the row, or raises in an OPERATOR-style filter; `IS NULL` over a computed value is not translated. |
| `NULL_IN_AGGREGATE`       | Over no rows SQL counts no distinct values as 0 and computes a value from aggregates as NULL; FQL leaves a distinct count unmapped and raises on reading a missing aggregate.                                                                                                                                                                     |
| `NULL_IN_VALUE`           | SQL reads a value over NULL as NULL; FQL raises on reading an unmapped attribute in a computed value or an `UPDATE`, and stores `None` for a `CASE` without `ELSE`.                                                                                                                                                                               |
| `NULL_IN_GROUPING`        | SQL groups NULLs into one group; FQL's `partition` raises on an unmapped grouping key, and a filter lambda around it drops the row. A key read along an unmapped reference, as a NULL foreign key is, drops the row without an error.                                                                                                                                                                                                               |
| `NULL_ORDERING`           | The reference SQL sorts NULL as the lowest value (first for an ascending key); `rank_by` raises on an unmapped ordering key.                                                                                                                                                                                                                      |
| `NULL_LITERAL_COMPARISON` | `= NULL` is never true in SQL; Python compares with `None`.                                                                                                                                                                                                                                                                                       |
| `NULL_FOREIGN_KEY_INSERT` | SQL inserts a row whose foreign key is NULL; FDM's `ForeignValueConstraint` raises on a tuple without the reference.                                                                                                                                                                                                                              |

### F2 `project()`

| Limitation                            | Why                                                                       |
|---------------------------------------|---------------------------------------------------------------------------|
| `UNGROUPED_AGGREGATE_NOT_PROJECTABLE` | An ungrouped aggregate is a TF of scalars, which `project()` cannot take. |

### F3 The `join` operator

| Limitation          | Why                                                                                                    |
|---------------------|--------------------------------------------------------------------------------------------------------|
| `CARTESIAN_PRODUCT` | Relations connected by no reference: a product, plain-value equalities only, or theta conditions only. |

### F4 Data model

| Limitation            | Why                                                                              |
|-----------------------|----------------------------------------------------------------------------------|
| `PATH_SEPARATOR_NAME` | `__` or `.` inside a name is read as a path separator (`a__b`, `AS "a.b"`).        |
| `NON_TABLE_OBJECT`    | No FDM counterpart for views or schemas.                                         |

### F5 Evaluation

| Limitation         | Why                                                                                                                                                                                                                                                                                                                                                                                                                  |
|--------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `SUBQUERY_PER_ROW` | The FQL evaluates a subquery once per row of the enclosing predicate (TPC-H Q4, Q17, Q18, Q20, Q21): funqDB has no decorrelation. These queries do not finish within 5 minutes, so they are rendered only, never run or compared. TPC-H Q2 (213 s) and Q22 (35 s) have the same nesting, run and reach Result Comparison, as do the `movies` cases `where.scalar_subquery_correlated` and `where.exists_correlated`. |
