## To Do List

## High prio:

- [ ] we need set operators where we can define the identity of items to be used for the set operation; this
  is also broken in relational algebra and SQL, let's fix that, could in theory be different projection functions for
  different input AFs? Or would that be a separate rename step?
- [ ] window functions, partition by (technically only syntactic sugar anyway)

## Medium prio:

- [ ] report page (`benchmarks/tools/report/report.html`): add a browser test (Playwright or jsdom)
  that loads a report with a case that contains markup and asserts that the page shows it as text.
  The page already has `data-testid` attributes for this test.
- [ ] app page (`benchmarks/tools/app/index.html`): add a browser test (Playwright or jsdom)
  that loads the page and asserts that each style selector starts on its `Config` default,
  that a result that contains markup shows as text, and that edits during a running request
  lead to one further request, for the latest input.
  The page already has `data-testid` attributes for this test.
- [ ] app server (`benchmarks/tools/app/server.py`): a script has no run-time limit. Runs are serialized, so one
  script that runs for minutes blocks every later request. The request body is capped (`MAX_BODY_BYTES`), the
  run time is not.
- [ ] transpiler, rendering: a float literal too large for a double renders as a bare name. `SELECT t.title FROM
  title t WHERE t.production_year = 1e999` (movies) renders `Eq('production_year', inf)`, and the FQL fails with
  `NameError: name 'inf' is not defined`. Reject the literal, or render it as `float('inf')`.
- [ ] transpiler, pipeline: a script without a statement (only `;` or only a comment) has SQL Parsing passed and
  no other stage measured, so the app page shows "pipeline passed" for it although nothing ran.
- [ ] transpiler, writes: `_reject_converted_value` (`benchmarks/tools/parse/statement_parser.py`) checks only the
  overall type of a written CASE. `UPDATE title SET price = year` is rejected (`LITERAL_TYPE_COERCION`), but
  `UPDATE title SET price = CASE WHEN ok THEN year ELSE price END` passes, as sqlglot widens the CASE to DOUBLE, and
  FQL then stores an int for the rows with `ok`. Check each THEN/ELSE value against the column instead.
- [ ] transpiler, type checks: a CASE with a DECIMAL and a DOUBLE result passes (`type_checks._reject_mixed_results`
  sees one numeric family), e.g. `CASE WHEN t.ok THEN t.price ELSE t.ratio END > 0.1`. Python then holds a Decimal
  on some rows and a float on others: a comparison with a float literal is exact for the Decimal rows (as for the
  kept `t.price > t.ratio`), and `SUM` over it raises `TypeError`. Decide whether to reject it.
- [ ] transpiler, type checks: a set operation under ANY / ALL / SOME or IN is not type-checked
  (`type_checks._compared_operand` reads the column of a plain SELECT only).
  `t.title = ANY (SELECT a.production_year FROM aka_title AS a UNION SELECT b.id FROM title AS b)` on `movies` stops
  as `UNSUPPORTED_EXPRESSION`, and the same with IN is not rejected either, although DuckDB refuses both with a type
  error. Check the column of each operand of the set operation. Found in the review of MR !127.
  The baseline counts the columns of the first operand only, so `= ANY (SELECT a.x FROM a UNION SELECT b.x, b.y
  FROM b)` counts as open work although DuckDB refuses it.
- [ ] transpiler, baseline: `x = ANY (SELECT * FROM t)` stops as `UNSUPPORTED_EXPRESSION` although DuckDB refuses it
  when `t` has several columns. `sql_baseline._is_baseline_quantifier` counts the selected items before the
  optimizer expands `*`, so it cannot count the columns of a star. Found in the review of MR !127.
- [ ] transpiler, ordering: `NULL_ORDERING` is documented but never raised. `SELECT t.id FROM title AS t ORDER BY
  t.season_nr` on `movies` fails at execution (`FQLExecutionFailed: AttributeError`) without a limitation, as some
  rows have no `season_nr`. Raise `NULL_ORDERING` for an ordering key that may be unmapped, or guard the key. Found
  in the review of MR !127.
- [ ] transpiler, pipeline: `_STAGE_FAILURES` (`benchmarks/tools/pipeline/run.py`) catches every `ValueError` as an
  expected stage failure, because the parser and the renderer refuse invalid SQL with a plain `ValueError`. So a
  programming error in either that raises a `ValueError` is recorded like refused SQL instead of reaching the
  caller. Let the parser (`benchmarks/tools/parse/`) and the renderer (`benchmarks/tools/render/`) raise their own
  exception type for refused SQL, and catch only that.
- [ ] transpiler, NULL guards: `_operand_columns` (`benchmarks/tools/ir/expressions.py`) steps through OR/AND into
  bare boolean columns, so `WHERE (t.a OR t.b) IS TRUE` renders `('a' in tf) and ('b' in tf) and ...`. For
  `a = TRUE`, `b = NULL` SQL keeps the row and FQL drops it. Stop at OR/AND as at a nested comparison, and check
  that the reference tests of `Query._needed_reference_tests` (which rely on these guards) stay sound.
- [ ] transpiler, foreign keys: `resolve_column` (`benchmarks/tools/parse/expression_parser.py`) resolves the key
  attribute of the target on every read, so a foreign key into a table whose key is not one plain column is refused
  (`FOREIGN_KEY_AS_VALUE`) also where only the reference is needed: `COUNT(fk)`, `fk IS NULL`, a correlated
  `fk = key`. Resolve the key attribute only where the value is read. Found in the review of MR !126.
- [ ] transpiler, grouping: `GROUP BY mc.movie_id, t.id` over the join `mc.movie_id = t.id` reads both keys as
  `movie_id__id`, so `key_to_value` raises `duplicate name 'movie_id_id'` at execution, without a limitation.
- [ ] transpiler, joins: a join over values only (`mc.movie_id = t.kind_id`, two foreign keys into different tables,
  or two plain columns) fails at execution with `NotImplementedError` and no limitation; raise
  `CARTESIAN_PRODUCT` for it when parsing.
- [ ] transpiler, grouping: ORDER BY does not recognise a computed group key that compares two columns
  (`GROUP BY CASE WHEN m.y = m.id THEN 0 ELSE 1 END ORDER BY CASE WHEN m.y = m.id THEN 0 ELSE 1 END`): the optimizer
  swaps the operands in ORDER BY only, so the order key reads `id` and `y` off the group, which holds neither, and
  the rows come in another order without an error. Compare the two expressions up to the operand order.
- [ ] FDM/FQL, paths: a path through a property gives an empty result without an error.
  `group_by_aggregate(rel, 'movie_id__uuid', c=Count())` on `movies` returns 0 groups, because `uuid` is a property,
  not an attribute. Raise for a path segment that does not resolve, or resolve a property too.
- [ ] FQL, grouping: a TF cannot be a grouping key. `group_by_aggregate(rel, 'movie_id', c=Count())` raises
  `TypeError: unhashable type: 'TF'`. Decide whether a reference groups by the identity of its tuple.
- [ ] FDM/FQL, keys: there is no way to read the RF key of a referenced tuple. The transpiler reads the key attribute
  instead (`movie_id__id`, see `Limitation.FOREIGN_KEY_AS_VALUE`), which relies on `build_dbf` storing the key as an
  attribute too (`benchmarks/datasets/README.md`). `uuid` is no substitute: its counter starts at 0 in each process
  (`fdm/API.py`). Decide whether this is a gap in FDM/FQL; if so, the limitation is an FQL topic again.
- [ ] transpiler, parser: a generated helper name (`_aggregate_N`, `_computed_N`, `_aggregate_computed_N` of
  `GeneratedColumns`, `benchmarks/tools/ir/query.py`) is not checked against the output names of the user.
  `SELECT COUNT(*) + 1 AS c, MAX(t.production_year) AS _aggregate_0 FROM title AS t` holds two aggregates named
  `_aggregate_0`, renders only `_aggregate_0=Count()` and returns the count where SQL returns the maximum. Reject an
  output whose name matches a generated helper name, or generate a name that no output has.
- [ ] subqueries — FQL's functional composition already subsumes SQL subqueries
  (uncorrelated = variable assignment, correlated = lambda closures, scalar =
  transforms). Needs a tutorial page demonstrating each SQL pattern in FQL.
- [ ] double-check observer semantic in the presence ov .where() and .project(). I think observers are removed, but
  should not. Do not simply copy the AF as the id used for the store may then be doubled. The AE needs a copy
  constructor (DONE, but breaks some tests when used in where()).

- [ ] bug: `Tensor` element-wise arithmetic (`+`, `-`, `*`) is broken because `dimensions`
  is stored in the same data dict as tensor entries. `+` silently corrupts the result's
  dimensions via list concatenation; `-` and `*` raise `TypeError`. Fix: store `dimensions`
  outside the data dict, or skip it when iterating keys in arithmetic operators.
- [ ] logical index operator `index_by(rf, key_function)` (paper Sec 2.5):
  create a new RF organized by a different key, sharing the same TF instances.
  Different RFs mapping to the same TFs already work by design, but there is no
  convenience operator to create an "index RF" from an existing one.
- [ ] in-place FQL operators (paper Sec 4.3): INSERT/UPDATE/DELETE as composable
  FQL operators, not just `__setitem__`/`__delitem__`. The paper envisions
  in-place usage across the entire Table 1 landscape, not limited to RF→RF.
- [ ] undefined-attribute handling in `cogroup`: the grouping extraction in
  `set_operations.py` reads `item.value[attribute]` and still raises on a tuple
  that does not map it. `partition` / `group_by` are done (008: the tuple is
  dropped); `cogroup` should follow the same rule. Sibling of feature 004.
- [ ] Python treats `True`, `1` and `1.0` as equal dict keys, so a partition key
  function returning bools for some tuples and numbers for others merges those
  partitions (also with lambdas; noted in 008).
- [ ] `partition`: a partition key value containing `__` (e.g. `"a__b"`) is split
  as a path when written into the result DBF and raises `AttributeError`
  (pre-existing; noted in 008).
- [ ] flattening joins — follow-up MR to lift the remaining NotImplementedError
  paths. The join now handles any connected undirected tree in any edge
  orientation, multi-source included (MR 003; e.g. JOB's `ci→t`, `mc→t`). Still
  out of scope: (a) JoinPredicate pushdown during the join walk, firing
  predicates as soon as all their participating relations are in the
  accumulator; (b) diamonds / non-tree acyclic graphs (→ a later MR); (c)
  disconnected graphs / Cartesian across components, including the trivial
  zero-reference multi-RF DBF, if anyone ever asks for it; (d) cyclic graphs.
- [ ] explicit alias binding — let one RF be entered under several DBF names and bind
  each reference to a specific alias, like SQL's `FROM t AS a JOIN t AS b`. Today
  `JoinGraph.from_dbf` refuses a reference into an aliased RF (MR !71: a pairing by
  DBF order gave wrong answers, e.g. JOB 13a), and the four constraint operators
  refuse a DBF with aliases (their copies rebind every reference to the last alias).
  The working route is one relation per name, `rf.where(lambda i: True)` for every
  name including the first, plus `add_reference`. A binding would be DBF-level (`AliasReference` constraint +
  `add_alias_reference` operator, see
  `docs/changes/013-self-reference-edge-policy/DECISION.md`); it must also let a
  cross-alias self-reference (`t1.episode_of_id → t2`) be requested explicitly.
- [ ] `subdatabase` silently returns an inconsistent reduction on non-tree graphs, e.g.
  a parallel reference (`dept.manager → emp`, `dept.head → emp`): it keeps a `dept`
  tuple but drops its manager. `join` refuses these graphs; `subdatabase` should too.
- [ ] bug: `test_DictionaryAttributeFunction` (`tests/fdm/attribute_functions/test_basic.py`)
  asserts `daf.uuid == 0`, which only holds when the global uuid counter starts at 0.
  Passes in isolation, fails whenever earlier tests have advanced the counter. Fix:
  reset the counter in a fixture, or assert relative uuid behaviour instead of an
  absolute value.
- [ ] foreign object constraints through the store (similar problem as observers)
- [ ] transactions
- [ ] ordering/order by (does not make sense conceptually on a function, but of course we could create a sorted items
  stream of
  the contents of an AF)
- [ ] TPC-H and/or TPC-C queries in FQL; so far one JOB query is written in FQL [here](benchmarks/job/queries/SQL%20vs%20FQL.md)
- [ ] query optimization, in particular Yannakakis-style query processing and optimization
- [x] semijoin/subdatabase: should output RFs carry over constraints (ForeignValueConstraint etc.) from the input?
- [ ] `__setitem__` / `__delitem__` roll back only on `ConstraintViolationError`; a values-constraint that
  raises another exception (e.g. `ForeignValueConstraint` on a value missing the ref key raises `AttributeError`)
  leaves a half-applied write. Pre-existing; newly reachable via unfrozen `where()` results that now carry FKs.
- [ ] semijoin: auto-detect ref_key when there is only one ForeignValueConstraint between the two relations
- [ ] need to wrap access to ItemValues such that when an AF is accessed, it checks if it is loaded, otherwise loads it
  from the store

## Low prio

- [ ] `check_matches` without `ordered` compares each row with every remaining row of the other result, so twice
  the rows take about four times as long: 5000 rows in another order take about 9 s. A lookup table does not
  work directly, as lists and dicts cannot be its keys and floats match with a tolerance
  (`benchmarks/datasets/query_result.py`, `_check_same_multiset`).
- [ ] provide operators working on a DB/store, i.e. by pushing down selections and projections, BSc-Thesis?
- [ ] allow pipelines to switch between in-memory and DB-backed AEs
- [ ] unpickling untrusted data is not secure and may lead to code execution vulnerabilities, so this must be done with
  care, maybe only allow loading from trusted sources
- [ ] https://docs.python.org/3/library/pickle.html#pickling-and-unpickling-normal-class-instances hmac?
- [ ] façades in other languages
- [ ] backends in other languages, e.g. Rust, C++, etc.
- [ ] other non-flat data like tensors
- [ ] continuous domain constraints (paper Sec 2.4): constrain an RF's domain
  to a continuous range like `[7, 12]`, not just discrete sets. Practical use
  depends on computed attribute functions being implemented first.
- [ ] Table 1 coverage gaps: purpose-built operators for DBF→TF (aggregate
  entire database to a tuple), DBF→RF (reduce each relation in a DBF to
  produce one RF), TF→RF (generate relation from specification tuple). The
  generic `transform` can cover these, but dedicated operators would be cleaner.
- [ ] SDBF operators (paper Table 1): the SDBF class exists but no
  SDBF-specific operators. Low priority — the paper itself defers these.
- [ ] relationship predicates (paper Sec 3, Def 4): a relationship function
  with Y_RF == bool, indicating whether a relationship exists. Currently
  expressible via regular predicates/lambdas.
- [ ] active domain: `set_domain()` checks `TypeError` (str guard) before
  `ReadOnlyError` (frozen guard) — opposite order from other mutating methods.
  Defensible (type errors are more fundamental), but inconsistent convention.
- [ ] active domain: `set(domain)` eagerly materializes the iterable, turning
  O(1)-space `range` objects into O(n) sets. Consider keeping `range` as-is
  and only converting general iterables to `set`.
- [ ] persist `computed`, `default`, and `domain` across pickling: currently
  stripped because standard `pickle` cannot serialize lambdas/closures.
  `cloudpickle` or `dill` could handle this, but **deserializing callables
  from untrusted sources is a remote code execution vector** — same concern
  as the existing pickle security TODOs above. Needs a trust/signing model
  before enabling.

# Other thoughts and ideas: prio unclear

- [ ] operator: output a plan:
    - [ ] PR 4: demo backend dispatcher that partitions a plan into a
      backend-executable prefix and a local residual at the first `Opaque`
      boundary.
    - [x] `filter_values` wraps the user predicate in an internal lambda
      (`filters.py:111`), so the extractor sees the wrapper, not the
      original predicate. Stash the original on the instance so PR 2 can
      serialize it. Done: stored as `_user_predicate` and exposed via
      `_plan_params` (also in `filter_keys`, `filter_items_scan_complement`).
    - [ ] `_value_{to,from}_dict` use a bare `"type"` discriminator; a user
      dict param whose keys include `"type"` with value in
      {`"leaf"`,`"node"`,`"opaque"`,`"literal"`,`"predicate"`,`"aggregation"`,
      `"expression"`}
      would be mis-rehydrated. Namespace to e.g. `"__funqdb_type__"`.
    - [ ] `Predicate.from_dict` raises `KeyError`/`TypeError` on malformed
      input instead of `ValueError`; validate like `AggregationFunction.from_dict`.
    - [ ] structured alternatives for the remaining genuine lambdas, so plans
      become SQL-translatable: case distinctions (`CASE WHEN`), string
      functions / concatenation, constant and nested `Record` fields, unary
      minus, join predicates (`add_join_predicate`). Ranking keys (007),
      partition keys (008), `transform_items` with `Record` + arithmetic (009)
      and `partition_by_aggregate` with keyword aggregates (010) are done;
      each new consumer of an expression must define its rule for
      `UNDEFINED`. Whole-AF `transform` stays opaque by design (general escape
      hatch; `aggregate` / `project` / `transform_items` are its structured
      alternatives).
    - [ ] ranking by several keys with a direction per key
      (`ORDER BY a, b DESC`), on top of `fql.expressions`.
- [ ] reject ambiguous attribute paths with a run of three or more underscores
  (`"a___b"` is read as `a` -> `_b` today) in `_split_attr_path` and `.where()`
  path splitting alike; affects predicates, aggregates and `Attr` (007).
- [ ] path separators differ: `project` reads only `.` as a path, `[]` (`DictionaryAttributeFunction.__getitem__`)
  and the keywords of `where` only `__`, predicates (`Eq`, ...) and expressions (`Attr`) both. So `project("a__b")`
  reads only a key named `a__b` and silently skips the path `a` -> `b`. Decide one rule: `project` also reads `__`
  (via `_split_attr_path`; then `"a.id"` and `"a__id"` must count as one source in the name-collision check), or
  `[]` stops reading `__` as a path (see the TODO in the docstring of `DictionaryAttributeFunction.__getitem__`;
  this also breaks `where(department__name=...)`). Related: the `partition` entry on a key value `"a__b"`, and the
  `___` entry above. Found in the review of MR !123.
- [ ] `project`'s path walk checks a segment with `in` (no split) but reads it with `[]` (splits at `__`). If `x`
  holds a flat key `b__c`, `project("x.b__c")` does not return its value, unlike `project("b__c")` when `b__c` is a
  top-level key: it raises an error (e.g. `AttributeError` when `x` has no key `b`), or returns `x.b.c` if that
  exists (pre-existing; found in the review of MR !123).
- [ ] `project` / `rename`: a computed attribute keeps its lambda, which reads other attributes by name. With
  `salary` computed as `tf["age"] * 1000`, a keyword, a path's last segment or a rename that stores another
  attribute under a name the lambda reads changes its value silently: `project(rf, "salary", age="yob")` computes
  `salary` from `yob`, and `project(rf, "salary", "boss.age")` from the boss's age. If a keyword or a rename stores
  the computed attribute itself under a name its lambda reads, reading it recurses without end: reading `age` on
  `project(rf, age="salary").result` or on `rf.rename(age="years", salary="age")` raises `RecursionError`.
  Related: `PROJECT_DROPS_COMPUTED_SOURCE` (a dropped source attribute). Found in the review of MR !123.
- [ ] `rename` loses a value silently on a name clash: on a tuple that holds `age` and `yob`, `rename(yob="age")`
  stores `yob`'s value under `age` and drops the old `age`. `project` raises on the same kind of clash; let
  `rename` raise too (pre-existing; found in the review of MR !123).
- [ ] `aggregate`, `group_by_aggregate`, `partition_by_aggregate`: reject non-aggregation
  values given as keyword aggregates (e.g. `big=Gt("salary", 75)` or `Attr(...)`):
  a predicate is evaluated on the partition RF and silently yields `False`, yet the
  plan shows it as structured (found in the 010 review; same gap in all three).
- [ ] `group_by` / `partition` over tuple-valued keys (a reference such as `"customer"`, or a
  joined relation such as `"O"`): raises `TypeError: unhashable type: 'TF'` because TFs define
  `__eq__` but no `__hash__`. Reproduction:
  `c = TF({"n": 1}); group_by(RF({1: TF({"customer": c}), 2: TF({"customer": c})}), "customer").result`.
  Decide identity vs. content grouping there; content grouping would make `View` edges
  unsound. Blocks executing every `View` that groups by tuples (011).
- [ ] `View` follow-ups (011 and 015, see their DECISION.md): derive views, node filters and join
  predicates from FQL pipelines or the transpiler IR (`benchmarks/tools/ir/query.py`:
  `stated_condition`, `having_condition`, `outputs`; `LogicalPlan` -> `JoinGraph` likely needs a
  node kind pointing at a plan subtree instead of a live RF); derive view edges automatically from
  reference-valued grouping keys; execute a view (`group_by_aggregate(join(...))`, with grouping
  keys carried as result attributes and `join` accepting a `JoinGraph` / edge list instead of a
  DBF; node filters, join predicates and projections included); aggregation without fan-out over
  the flattened join; render nested views and filters (ASCII / `funqdb-viz`); serialize the graph;
  subqueries / correlated edges across view boundaries; edges through a grouping key of an inner
  view; edges from a pass-through view; attribute checks for filters on base relations (needs a
  schema); split a top-level `And` of single-relation parts into node filters.
- [ ] `JoinGraph.from_dbf` ignores a DBF's `JoinPredicate`s (from `add_join_predicate`). Wrapping
  them into a `View` (015) needs care: a view's join predicates must declare at least two relations
  and a built-in structured one must read exactly what it declares, while `add_join_predicate` allows one
  relation and `JoinPredicate.evaluate` lets a predicate read more or less than it declares.
- [ ] `repr()` of an `RF` raises `TypeError: __repr__ returned non-string (type ABCMeta)`, so
  any `JoinGraph` / `View` repr fails too (unreadable pytest failure output).
- [x] `fql/plan/join_graph.py` lacks a module docstring (added in 015).
- [ ] promote the definedness check onto the FDM type (`tf.defined(path)` /
  `tf.get(path, default)`), deferred in 004 until a third consumer appears;
  with `Attr` (007) there are three (predicates, aggregates, expressions).
  Should also make "is the key present?" and "read the key" agree: today an AF
  with a default value function but no declared domain returns a value for
  `af[key]` while `key in af` is `False`, so predicates and `Attr` treat it as
  absent although a lambda reads the default.
- [ ] observer semantics for AFs not in the store, maybe queue or load, when queuing it may break semantics, e.g. for
  other AFs in main memory that should be informed but are not as part of the observer chain is not in main memory


- [ ] maybe:
    1. the first get() to an item in the AE triggers the actual computation
    2. get the lineage(aka the logical plan of the AE)
    3. ...
    4. that determines at the same time the root of the computation

---

### DONE
- [x] multi-source flattening join (MR 003 of the join-rework): the `join`
  operator now walks the reduced reference graph **bidirectionally** (forward
  via the inline pointer, backward from a referenced hub tuple to its sources),
  so any connected undirected tree in any edge orientation joins — including
  multi-source trees with several pure sources (e.g. JOB's `ci→t`, `mc→t`).
  Diamonds / non-tree acyclic graphs remain deferred (a later MR).
- [x] self-references are no automatic join edges (feature 013, MR !71); a reference
  into an RF entered under several DBF names is refused instead of guessed.
- [x] SQL-style flat join results (`flatten` operator, MR 3 of the join-rework):
  standalone `flatten` class in `fql/operators/flatten.py`. Accepts any RF
  whose row values are nested TFs (typically the output of `join`) and emits
  a new RF of flat TFs with dot-separated `"relation.attribute"` keys.
  Recursively expands AF-valued attributes to arbitrary depth; computed
  attributes are materialised at flatten time; reference cycles raise
  `ValueError` via a visited-set guard. Key-collision behaviour (last write
  wins) is documented. The FDM-native nested shape from `join` is unchanged
  and remains the default.
- [x] flattening `join` operator (MR 2 of the join-rework): minimal POC
  in `fql/operators/joins.py`. Consumes a constraint-decorated DBF,
  runs `subdatabase` for Yannakakis reduction, walks outgoing
  `ForeignValueConstraint` edges from the unique pure-source relation,
  and emits an RF of **nested** per-row TFs of the form
  `TF({relation_name: relation_tf, …})` — no value denormalization;
  relation TFs are shared across rows by object identity. Explicit
  scope limits (JoinPredicate pushdown, multi-source / non-tree
  graphs, Cartesian over edgeless multi-RF DBFs) raise
  `NotImplementedError` and are tracked as a follow-up above.
- [x] dead `from docutils.nodes import target` import at
  `fql/plan/join_graph.py:6` — removed alongside MR 2.
- [x] constraint operators (MR 1 of the join rework): four specialized
  operators in `fql/operators/constraints.py` — `add_reference` /
  `drop_reference` for `ForeignValueConstraint`s and `add_join_predicate` /
  `drop_join_predicate` for the new `JoinPredicate` (`fdm/schema.py`).
  Users assemble a DBF whose constraints fully describe a join — references
  and arbitrary cross-RF predicates alike. Join predicates accept both
  lambdas and structured predicates from `fql.predicates.predicates` (e.g.
  `Gt("a.x", Ref("b.y"))`); the constraint wraps its tuples dict in a TF at
  evaluate time so `getattr`-path predicates just work. The forthcoming
  `join` operator (MR 2) will consume that DBF and flatten it.
- [x] computed attribute functions (paper Sec 2.6): any AF can generate values
  on the fly for unstored keys via the `default=` fallback function on
  `DictionaryAttributeFunction`. Covers potentially infinite domains.
- [x] computed attribute values (paper Sec 2.3): any AF can return computed values
  (e.g. `salary = 1000 * t1('age')`), indistinguishable from stored attributes.
  Implemented via `computed=` constructor parameter and `add_computed()` method
  on `DictionaryAttributeFunction`.
- [x] schema definitions for larger examples
- [x] looking up relationship functions, e.g. set of related items for a given item, e.g. all items that are related to
  item X through relationship function Y
- [x] bug: semijoin's `_find_ref_direction` matched constraints by ref_key only and silently
  picked the first hit, so two relations carrying the same ref_key (e.g. `"next"` on every hop
  of a chain) were reduced in the wrong direction — fixed: `SemijoinStep` carries the edge's
  source, `subdatabase` passes `source=`, and the auto-detection raises when it is ambiguous.
- [x] bug: `filter_items_scan_complement` (`filters.py`) had `lambda x: not filter_predicate`
  instead of `lambda x: not filter_predicate(x)` — fixed, test now covers actual filtering.
- [x] bug: `RSF.related_values(subkey_index, subkey)` filters and returns at the **same**
  index — it returns the matched AF back, not the related AF at another position. The
  docstring example (`returns all customers that have a meeting with user1`) is misleading.
  Fixed: method now accepts separate `match_index` and `return_index` parameters.
- [x] tighten `Operator` input typing: the `input_function: INPUT_AttributeFunction`
  parameter in the operator subclasses (`filter_items`, `filter_values`, …)
  silently accepts another `Operator` at runtime (via `_resolve_input`), but
  the static type annotation does not reflect that. Fixed: introduced
  `OperatorInput[T] = T | Operator[Any, T]` type alias in `APIs.py` and
  propagated to all operator subclasses.
- [x] operator: output a plan — PR 1 landed: `fql/plan/` + `Operator.to_plan()`
  walks the un-executed operator tree into a serializable `LogicalPlan`
  (LeafRef/PlanNode/Opaque) without triggering `_compute`. JSON roundtrip
  works; lambdas become `Opaque` markers.
    - [x] PR 2: structured predicates (Eq/Gt/Like/In/And/Or/Not) so that
      filter/join predicates are no longer forced to be opaque lambdas;
      needed for any real backend dispatcher.
    - [x] 006: no accidental `Opaque` — factories omitted from plans,
      `project`/`group_by` expose their attributes, built-in aggregation
      functions serialize (`IR_VERSION` 2).
- [x] sync docu and tutorial for new operators
- [x] PR 3: consolidate existing per-operator `explain()` strings to be
      derived from `to_plan()` so there is a single source of truth.
- [x] pipelining
- [x] some schema/constraint visualization, i.e. through .references(), graphviz, vue.js?
- [x] top-k/limit queries, in a single operator! parameters are k and the ranking attribute(s); this is a variant of a
  transform operator, i.e. the input RF is mapped to a new RF containing only the top-k elements
- [x] rename: rename keys of an AF, e.g. rename the key "name" to "first_name", etc.; really required? could als be a
  method of AFs
- [x] sync docu and tutorial for `where()` and `project()`
- [x] allow all FQL operators to be called via the constructor directly or via the additional __call__: in general both
  syntaxes should be possible
- [x] other "__"-syntax for filters, e.g. in-equality, <, <=, etc. where() maybe better in a filter operator being
  called from where()
- [x] union
- [x] intersect
- [x] minus/difference/except on AF's keys ("except" not possible due to name clash with reserved Python keyword)
- [x] minus/difference/except on AF's values to simulate RA/SQL
- [x] co-group operator
- [x] maybe a projection operator for AFs that allows to specify the output schema, e.g. by renaming attributes, or even
  computing new attributes based on the existing ones, e.g. by applying a function to them
- [x] maybe a special projection method for AFs: project() and 𝜋()
- [x] n:m relationships
- [x] add support for composite primary keys, low prio
- [x] relationship functions
- [x] unit test for group_by_aggregate, clean-up and unify tests for grouping and aggregation
- [x] restructure group-by, partitioning, and aggregation operators
- [x] FIX: filter values vs filter items vs filter keys
- [x] fix reverse fks
- [x] simpler additional filter syntax on attribute functions where()
- [x] basic "__"-syntax for filters, e.g. equality
- [x] directly specify query graph

---

### Discarded

- [ ] view()-method for afs, handy for all kinds of nesting? NOT required in FDM
- [ ] ~~get rid of `__call__` in operators and integrate into `__init__`~~
  No, actually good to keep it apart. Other option: make these classes functions instead of classes. Everything in one
  call.


### Github

- [x] mirroring from gitlab
- [x] license: AGPL
- [x] add license header to every file
- [x] write decent README.md, see template in the wiki

### POC

- [x] provide an AF backed by a DB/store, SqliteDict looks like a good start, see `test_sqlitedict`
  yet as it is used as a key/blob-store, we then cannot push down query processing.

some thoughts on this:

- [x] each af should have a globally unique identifier (uuid or simpler, must only be unique within the instance)?
- [x] we need an object store that can organize mappings from that id to the pickled object/blob where all
  references to other AF were swizzled to their unique id
- [x] user should not see this stuff, this is internal
- user creates AFS: TF: RF: DBF, whatever, puts them together in operators, builds pipelines, etc.
- [x] the store saves that to disk/db
- [x] when loading back, the store reconstructs the AFs from the blobs, re-linking the references, however link
  traversal
  should be done on demand, i.e. once an AF is needed from an Item, only then it is unpickled and its references are
  re-linked
- [x] it requires to swizzle/un-swizzle references to other AFs when pickling/unpickling

- maybe start with a POC using ~~SqliteDict~~ as the backing store that maps from uuid to pickled blob
- start even simpler:

1. [x] use a dict as the backing store, i.e. in-memory object store
2. [x] implement serialization/pickling of AFs with swizzling/un-swizzling of references to other AFs
3. [x] connect SqliteDict as the backing store
