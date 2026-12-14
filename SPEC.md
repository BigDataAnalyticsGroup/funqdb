# funqDB — Feature Specification

Living document. The gold standard for `[✅]` is a passing test.
Update this file whenever a feature is started, completed, broken, or gains/loses test coverage.

| Status | Meaning |
|--------|---------|
| `[✅]` | Implemented and covered by a passing test |
| `[🔄]` | Currently in development (ONGOING) |
| `[❌]` | Should work but is broken |
| `[⚠️]` | Exists in code but has no confirming test |

Inheritance note: capabilities listed under `DictionaryAttributeFunction` apply to all
its subtypes unless a subtype entry explicitly says otherwise.

---

## Functional Data Model (FDM)

### AttributeFunction / DictionaryAttributeFunction

- `[✅]` *Create from a dictionary of key→value pairs*  
  Initialize an AF by passing a dictionary to the constructor (`data=`). The resulting AF stores all key-value pairs and makes them accessible through indexing, attribute, and call-style syntax. The constructor also accepts parameters for optional features like schema, computed attributes, defaults, and domains.

- `[✅]` *Read, write, and delete values by key (dict-style, attribute-style, and call-style)*  
  Access values using bracket notation (`af[key]`), dot notation (`af.key`), or call syntax (`af(key)`). Assign values with `af[key] = value` or `af.key = value`. Delete entries with `del af[key]` or `del af.key`. All three syntaxes are identical access patterns delegating to the same underlying implementation.

- `[✅]` *Membership test, iteration over keys and values, length*  
  Test membership with `key in af`, which returns True if the key exists in stored data, computed attributes, or the active domain. Iterate over all items with `for item in af:`, yielding Item objects. Get the total count via `len(af)`. Enumerate keys with `af.keys()` and values with `af.values()`, both reflecting the complete union of stored, computed, and domain-backed sources.

- `[✅]` *Equality comparison between two AFs*  
  Two AFs are equal if they contain the same set of items (key-value pairs), checked by materializing all items from both AFs and comparing the sets. The comparison includes stored, computed, and domain-backed items, making two AFs equal regardless of how their values are sourced internally.

- `[✅]` *Deep copy with new UUID (`af.copy()`)*  
  Creates a new AF with identical data but a fresh UUID. Implemented as a shallow copy of the object followed by UUID reassignment — preserves stored data, computed attributes, defaults, and domains.

- `[⚠️]` *Shallow copy preserving ephemeral state (`copy.copy(af)`)*  
  `copy.copy(af)` is implemented via `__copy__` and returns a shallow copy that reuses the same UUID. No dedicated test exists for this behaviour; only the deep-copy path (`af.copy()`) is explicitly tested.

- `[✅]` *Filter items by predicate (`where()` / `𝛔`) — accepts callables and Predicate objects*  
  Call `af.where(predicate)` or `af.𝛔(predicate)` to filter items by a condition. Plain callables receive an Item object and return True/False. Structured Predicate objects are applied to item values. Also accepts Django ORM-style kwargs (e.g., `salary__gte=50000`) as conjunctive filters. Returns a new AF of the same type containing only matching items. The result keeps the input's outgoing `ForeignValueConstraint`s (foreign keys) so a filtered relation stays joinable; the reverse-side `ReverseForeignObjectConstraint` is not carried onto the filtered subset. A predicate that reads an attribute a tuple does not map does not select that tuple — absence is not a NULL value and never raises (a lambda's `AttributeError` on a missing attribute is caught and treated as no match; see *Undefined attributes* below).

- `[✅]` *Project to a subset of keys (`project()` / `π`) — flat and path-based keys*  
  Call `af.project(*keys)` or `af.π(*keys)` to retain only specified attributes in each value. Keys can be flat (e.g., `"name"`) or dot-separated paths (e.g., `"department.name"`). Path keys traverse intermediate segments and store the final value under the last segment name. Missing paths are silently skipped. Returns a new AF of the same type with projected values.

- `[✅]` *Name projected keys (`project(dept="department.name")`); a name collision raises*  
  A keyword names the attribute a key or path is stored under. Two different keys that would be stored under one name
  (`"a.id"` and `"b.id"`, or `"name"` and `"department.name"`) raise `ValueError` instead of silently losing a value;
  so does a keyword name with `.` or `__`. The operator `project` checks this when it is built, as the rule needs no
  data (`projection_sources`). Its plan lists the keywords as `[name, key]` pairs, only when there are any.
  Tests: `tests/fql/operators/test_projections.py`, `tests/fql/plan/test_extract.py`.

- `[✅]` *Rename keys (`rename()` / `ρ`) — rejects path-based keys*  
  Call `af.rename(**kwargs)` or `af.ρ(**kwargs)` with `old_key=new_key` pairs to rename attributes inside each value. For example, `rf.rename(name="first_name")` renames the `"name"` key to `"first_name"` in each TF. Path-based keys are explicitly rejected with `ValueError`. Returns a new AF of the same type with renamed keys in values.

- `[✅]` *Freeze and unfreeze (makes AF read-only)*  
  Call `af.freeze()` to make the AF read-only, blocking all write operations. Call `af.unfreeze()` to restore writability. Check read-only status with `af.frozen()`. Frozen AFs reject write operations with a `ReadOnlyError`. Freezing is used internally by partition operators to mark output partitions as immutable.

- `[✅]` *Computed attributes (derived values with declared dependencies)*  
  Define derived attributes by passing a dict of callable factories at construction (`computed=`) or by calling `af.add_computed(key, func)`. The callable receives the AF itself as an argument and is re-evaluated on every access, reflecting the current state of stored attributes. Computed attributes are read-only, ephemeral (stripped on pickling), and cannot coexist with a stored key of the same name.

- `[✅]` *Add a computed attribute to every value of an AF (`add_computed_per_value()`)*  
  Call `af.add_computed_per_value(key, func)` to add the same computed attribute to every value of the AF — e.g. a per-tuple derived attribute across all tuples of a relation. The operation is atomic: a validation pass first checks that every value is a `DictionaryAttributeFunction` (else `TypeError`), that none already stores `key` (else `ValueError`), and that no value is frozen (else `ReadOnlyError`); only then are the values mutated, so a failure on any value leaves all values unchanged. Returns `self` to allow chaining.

- `[✅]` *Default fallback function for missing keys*  
  Define a default function via the constructor (`default=`) or by calling `af.add_default(func)`. The callable receives the requested key and returns a value. For keys not found in stored data or computed attributes, the default generates values on the fly, enabling AFs with potentially infinite key domains. The default is ephemeral (stripped on pickling) and scoped by the active domain if one is set.

- `[✅]` *Active domain declaration for default-key iteration*  
  Define a finite set of keys via the constructor (`domain=`) or by calling `af.set_domain(iterable)`. The domain does not restrict stored or computed keys — it only declares the scope of the default function. When both `default` and `domain` are set, iteration, length, and key enumeration include domain keys that are absent from stored data and computed attributes.

- `[✅]` *Schema constraints (type checking per key)*  
  Pass a schema dict at construction (`schema=`) mapping attribute names to their expected Python types. The schema becomes a `Schema` constraint object that type-checks every write, rejecting values that do not match their declared type with a `ConstraintViolationError`. Schema AFs used as reference targets automatically establish bidirectional `ForeignValueConstraint` / `ReverseForeignObjectConstraint` pairs.

- `[✅]` *Values constraints (per-key value whitelist/validator)*  
  Add arbitrary per-value validation rules via `af.add_values_constraint(constraint)`, where the constraint is a callable that receives a value and a `ChangeEvent` and returns True if the value is valid. Multiple constraints are checked in sequence on every write. If a constraint fails, the write is rolled back and a `ConstraintViolationError` is raised.

- `[✅]` *Observer pattern — register, notify, and remove observers*  
  Register an observer with `af.add_observer(observer)` to be notified of all changes (add, update, delete). Remove with `af.remove_observer(observer)`. Observers implement `receive_notification(af, item, event)` where event is a `ChangeEvent`. When a nested AF value changes and is itself Observable, the parent AF's constraints are re-triggered, enabling cascade consistency checks.

- `[✅]` *Lazy loading of values from the Store by UUID reference*  
  When an AF is initialized with a `store=` parameter, values that are `AttributeFunctionSentinel` instances (UUID placeholders) are lazily loaded from the store on first access. The sentinel is replaced with the actual AF instance and cached for future accesses. This enables efficient large datasets where only accessed AFs are loaded into memory.

- `[✅]` *Lineage tracking (`get_lineage()`, `add_lineage()`)*  
  Each AF maintains a lineage list recording its derivation history. Call `af.get_lineage()` to retrieve the list as a string array. Call `af.add_lineage(entry)` to append a provenance entry describing how the AF was derived (e.g., from an operator result). Lineage is preserved on copy but stripped during pickling.

- `[✅]` *Top-k / bottom-k / random item retrieval*  
  Call `af.top(k, key=func)` to get a new AF containing the k items with the smallest key values according to a ranking function. Call `af.bottom(k, key=func)` for the k items with the largest values. `key` may also be a structured key (`Attr` / `Key`); items without the attribute are then dropped, so fewer than k items may be returned. Call `af.random_item()` to retrieve one item uniformly at random. All three return new AFs or individual items without modifying the original.

- `[✅]` *Human-readable string representation and HTML printing*  
  Call `str(af)` to get a human-readable string showing all key-value pairs in a nested tree format. Call `af.print(flat=False)` to print to stdout with optional indentation. HTML rendering for Jupyter notebooks is supported via the `.my_str()` method, enabling formatted display in notebook environments.

- `[✅]` *Pickle serialization (`__getstate__` / `__setstate__`)*  
  AFs can be pickled for storage and transmission. `__getstate__()` converts the AF to a picklable form by replacing AF-valued entries with UUID sentinels and stripping ephemeral state (computed, default, domain, observers, store reference). `__setstate__()` restores the pickled state. Callers must re-attach ephemeral features and re-register observers after deserialization.

### Subtypes

- `[✅]` ***TF** (Tuple Function) — represents a single row; attribute name → scalar*  
  TF is an AF subtype that maps attribute names (strings) to scalar values or nested AFs. It represents a single tuple or row and is the innermost value type in a relation hierarchy. TFs support all standard AF operations and can be nested as values in RFs.

- `[✅]` ***RF** (Relation Function) — represents a relation; key → TF*  
  RF is an AF subtype that maps keys (typically surrogate IDs like integers) to TF instances, representing a table or relation. Each value is a TF representing one row. RFs support all standard AF operations and can be nested as values in DBFs.

- `[✅]` ***DBF** (Database Function) — represents a database; relation name → RF*  
  DBF is an AF subtype that maps relation names (strings) to RF instances, representing a full database or schema. Each value is an RF representing one table. DBFs support all standard AF operations and serve as the primary input type for join-related operators.

- `[✅]` ***SDBF** (Set-of-Databases Function) — database name → DBF*  
  SDBF is an AF subtype that maps database names (strings) to DBF instances, enabling queries over multiple independent databases as first-class values. Unlike relational databases which restrict queries to a single schema, SDBFs allow simultaneous access to multiple DBFs in a single pipeline.

- `[✅]` ***RSF** (Relationship Function) — N:M relationships via CompositeForeignObject keys; `related_values()` traversal*  
  RSF is an AF subtype that uses `CompositeForeignObject` instances as keys, modeling N:M relationships between multiple AFs. Call `rsf.related_values(match_index, subkey, return_index)` to find all AFs at one position in the composite key that are paired with a specific AF at another position. For example, a meetings RSF keyed on `(user, customer)` allows retrieving all customers that a specific user has met.

- `[✅]` ***Schema** — type-map AF that validates key→type conformance; usable as constraint*  
  Schema is a special AF subtype that maps attribute names to their expected Python types. It doubles as an `AttributeFunctionConstraint`: when used as a schema parameter at AF construction, it type-checks every write and, if any schema values are AF instances (references), automatically establishes bidirectional `ForeignValueConstraint` / `ReverseForeignObjectConstraint` pairs for referential integrity.

- `[⚠️]` ***Tensor** — n-dimensional tensor with `rank()`; element-wise add tested, subtract/multiply/matmul untested*  
  Tensor is an AF subtype for n-dimensional arrays with composite keys representing coordinates. Call `tensor.rank()` to get the number of dimensions. Element-wise addition via `t1 + t2` is tested and working. Subtraction, multiplication, and matrix multiplication are implemented but not reliably tested, as the `"dimensions"` metadata key stored alongside data creates collisions in arithmetic operations.

### CompositeForeignObject

- `[✅]` *Composite key from multiple AFs (`subkey(index)`, `__contains__`, `__len__`, `__hash__`, `__eq__`)*  
  `CompositeForeignObject` wraps a tuple of AF references, serving as a composite key for RSFs and Tensors. Access individual subkeys with `cfo.subkey(index)`. Test membership with `af in cfo` to check if an AF is part of the composite. Hash and equality are based on AF UUIDs, making CFO instances usable as dictionary keys. Two CFOs are equal if they reference the same AFs (by identity/UUID) in the same order.

### Constraints

- `[✅]` ***ForeignValueConstraint** — validates that a referenced value exists in a target AF*  
  This constraint checks that a specific key's value in an AF exists as an item in a target AF. Established automatically by `af.references(key, target_af)`, it is triggered on every write to the referencing AF and raises `ConstraintViolationError` if the referenced value is not found in the target.

- `[✅]` ***ReverseForeignObjectConstraint** — blocks deletion when referencing AFs still hold references*  
  The converse of `ForeignValueConstraint`, added to the target AF by `references()`. It prevents deletion of a target AF's item if other AFs still reference it, raising `ConstraintViolationError` on DELETE events. Together with FVC, it establishes bidirectional referential integrity without schema-level declarations.

- `[✅]` ***JoinPredicate** — cross-relation predicate; evaluated lazily by the join operator*  
  `JoinPredicate` encodes an arbitrary callable spanning two or more named relations in a DBF, capturing classical SQL-style join conditions that cannot be expressed as object-identity references (e.g., `a.salary < b.budget`). It is never evaluated at DBF mutation time; the join operator evaluates it via `evaluate(tuples)` when assembling candidate tuple combinations, receiving a TF keyed by relation name.

- `[✅]` ***attribute_name_equivalence** — checks that AF keys match a given set*  
  This constraint validates that the AF contains exactly the keys in a specified set, no more and no fewer. It materializes all keys (stored, computed, and domain-backed) and compares the result to the expected set. Useful for enforcing strict schema conformance where additional attributes are not permitted.

- `[✅]` ***max_count** — checks that AF item count stays below a maximum*  
  This constraint validates that `len(af)` does not exceed a specified limit. Returns True if the total item count (stored, computed, and domain-backed) is at or below the maximum. Useful for enforcing cardinality bounds on relations (e.g., a user cannot have more than 10 addresses).

- `[✅]` ***in_subset** — checks that a value belongs to a whitelist*  
  This constraint validates that a value exists within a predefined whitelist set via membership testing. Useful for enforcing enumerations (e.g., `status` must be one of `{'active', 'inactive', 'pending'}`) on individual attribute values.

---

## FQL Operators

### Filter

- `[✅]` ***filter_values** — keep items whose value satisfies a predicate (callable or Predicate)*  
  Returns a new AF containing only items whose values pass a given predicate. The predicate receives the value directly (not the full item) and may be any callable or a structured `Predicate` object. The output AF is of the same type as the input. A predicate that reads an attribute the value does not map drops that value and never raises, as `filter_items` does (see there).

- `[✅]` ***filter_keys** — keep items whose key satisfies a predicate*  
  Returns a new AF containing only items whose keys pass a given predicate. The predicate receives the key directly and may be any callable or a structured `Predicate` object. The output AF is of the same type as the input. A plain callable that raises `AttributeError` on a key (e.g. `k.subkey(0).name == "Alice")` on a composite key, which has no name) drops that item instead of raising.

- `[✅]` ***filter_items** — keep items where the full (key, value) pair satisfies a predicate*  
  Returns a new AF containing only items where the full (key, value) pair passes a predicate. The predicate receives an `Item` object containing both `key` and `value` fields. Items are materialized before filtering to avoid iterator mutation. The output AF is of the same type as the input. Outgoing `ForeignValueConstraint`s (foreign keys) are copied onto the output so a filtered relation stays joinable; the reverse-side `ReverseForeignObjectConstraint` is not. The `filter_values` / `filter_keys` / `filter_items_scan_complement` subclasses inherit this via `_compute`. A plain callable that reads an attribute the item does not map does not select the item and never raises, as a `where()` lambda: both use `satisfies`, which treats a plain callable's `AttributeError` as no match. (A structured `Predicate` is applied to the `Item` here, but to `item.value` in `where()`; use `filter_values` for that.) This also masks a misspelled attribute as no match (see *Undefined attributes* below and `docs/changes/004-undefined-attribute-semantics/DECISION.md`).

- `[✅]` ***filter_items_scan_complement** — inverse of filter_items (complement set)*  
  Returns a new AF containing all items that would be excluded by `filter_items` — that is, all items for which the predicate returns false. This is the set complement: if `filter_items(af, p)` keeps items where `p(item)` is true, then `filter_items_scan_complement(af, p)` keeps items where `p(item)` is false. An item whose lambda raises `AttributeError` (an unmapped attribute) is not selected by `filter_items`, so the complement keeps it. A misspelled attribute therefore makes the complement return the whole input.

### Undefined attributes (missing key/value mappings)

- `[✅]` *Absence of a mapping is not a NULL value*  
  Across FQL, an attribute a tuple does not map is *undefined* — there is no (key, value) pair — rather than present with a NULL value. FDM has no NULL and no three-valued logic. An operator that reads an undefined attribute treats the tuple uniformly: it contributes nothing / is not selected, instead of raising. A stored `None` is a real value and participates like any other. See `docs/changes/004-undefined-attribute-semantics/DECISION.md`.

- `[✅]` ***Exists** / **Missing** — predicates testing whether an attribute is mapped*  
  `Exists("path")` is true iff the tuple maps the (possibly nested) path; `Missing("path")` is its complement. Because absence is structural, these make definedness directly queryable and recover what SQL needs three-valued logic for — e.g. `And(Exists("name"), Not(Eq("name", "Hugo")))` selects tuples whose name is present and not "Hugo", excluding name-less tuples. Both serialize to the plan IR. A stored `None` counts as present.

- `[✅]` *Two-valued predicate semantics over undefined attributes*  
  Comparison / `Like` / `In` predicates return False on an undefined attribute; `And` / `Or` / `Not` stay ordinary boolean, so `Not(<undefined>)` is True (the deliberate divergence from SQL). Resolution of the attribute path is exception-free (a per-segment `key in af` membership test). See `test_predicate_on_missing_attribute_is_not_satisfied` and `test_negated_predicate_on_missing_attribute_is_satisfied`.

### Projection & Transformation

- `[✅]` ***project** — select named attributes; supports flat and path-based (dot-notation) keys*  
  Returns a new AF containing only the specified attributes. Supports flat keys (e.g., `"name"`) and dot-separated nested paths (e.g., `"department.name"`). For path keys, intermediate AF-valued attributes are traversed and the scalar value stored under the final segment. Missing keys are silently skipped.

- `[✅]` ***transform** — apply an arbitrary function to the whole AF*  
  Returns the result of applying a transformation function to the entire input AF. The function receives the AF as its sole argument and may return any type. No assumptions are made about the output structure, allowing arbitrary transformations including type changes. As the general escape hatch it stays opaque in plans by design; `aggregate`, `project` and `transform_items` with `Record` are the structured alternatives.

- `[✅]` ***transform_items** — map a function over each (key, value) item*  
  Returns a new AF whose items are the results of mapping a function over each `Item` in the input. The mapping function receives an `Item` and returns a transformed `Item`; returning `None` drops the item. Items are materialized before mapping to avoid modification during iteration.

- `[✅]` *Structured per-item mapping: `Record` and arithmetic expressions in `transform_items`*  
  `transform_items(rf, transformation_function=Record(name=Attr("name"), score=Attr("score") * 2))` builds a new tuple per item with exactly the given fields (like SQL `SELECT`), keeping keys; without `output_factory` the result is a new RF. Fields are `Attr`, `Key`, arithmetic (`Add`/`Sub`/`Mul`/`Div`/`Mod`, also `+ - * / %`) or predicates; a field whose value is undefined (missing attribute, division by zero) is absent. Arithmetic follows Python semantics, takes only `int`/`float` literals and also works as ranking / partition key. Plans stay free of `Opaque`. Decision: `docs/changes/009-structured-transform-expressions/`.

- `[✅]` ***key_to_value** — lift each item's key into its value under a named attribute* (feature 001)  
  Returns a new AF with the same keys and concrete type, where every value gains an attribute holding that item's key. Intended before an operator that replaces the key domain (e.g. `rank_by`, which re-keys to ℕ): the key would otherwise be discarded, so copying it into the value first lets the identity survive the re-keying. The input AF is not mutated; each output value keeps the frozen state of the input value it was copied from, while the output AF itself is always frozen. Refuses to shadow an existing (stored, computed, or domain-backed) attribute (`ValueError`); a non-`DictionaryAttributeFunction` value raises `TypeError`. The `attribute` argument is either a single name (`str`), storing the whole key verbatim — a composite tuple key lands unchanged — or a **tuple of names**, spreading a composite tuple key component-wise (name `i` receives key component `i`; requires an equal-length tuple key). Spread names must be non-empty, unique, and non-shadowing; an empty name is rejected on both paths.

### Join

- `[✅]` ***join** — materialise a reference-based join over an undirected-tree RF graph into nested TF rows*  
  Accepts a DBF decorated with `ForeignValueConstraint` metadata and materializes all surviving tuple combinations as an RF of nested rows. Each row is a TF mapping relation names to their tuple values. Referenced tuples are shared by object identity across rows — two rows whose reference chain leads to the same target TF share the exact same instance, preserving zero-redundancy. The join internally runs Yannakakis reduction to ensure only tuples participating in the full join are included. A source tuple whose reference (foreign key) is undefined has no edge and is dropped by that reduction, so it joins nothing (inner-join semantics; no SQL NULL / outer join). See `test_join_drops_source_tuples_missing_the_reference`.

- `[✅]` *Supports trivial (single relation), linear chain, and star schema topologies*  
  The join operator correctly handles three reference graph shapes: a single isolated relation (trivial, no references), a linear chain where each relation references exactly one other, and a star schema where one central relation is referenced by multiple leaf relations. All three preserve the zero-redundancy contract through shared TF object identity.

- `[✅]` *Shares target TF objects by identity across rows*  
  When multiple rows reference the same target tuple through a `ForeignValueConstraint`, all those rows receive the same TF instance (verifiable with Python's `is` operator). This eliminates redundant copying and ensures that modifications to the shared instance propagate to all referencing rows.

- `[✅]` *Validates graph topology; rejects non-tree, disconnected, and isolated-relation graphs*  
  The join operator inspects the reference graph extracted from `ForeignValueConstraint` metadata and raises
  `NotImplementedError` with an explicit hint, in order, if the graph has isolated relations with no references, more
  than one connected component, or is not an undirected tree (a diamond / non-tree acyclic graph, a cycle, or a
  parallel reference). A self-reference is no edge (feature 013), so it never forms a rejected self-edge. Multiple
  pure-source relations are **no longer** rejected — see the multi-source entry below.

- `[✅]` ***multi-source** flattening join over any undirected-tree orientation* (feature 003)  
  Lifts the "exactly one pure source" restriction: the join now walks the reference tree bidirectionally (forward via the inline FK pointer, backward from a hub tuple to its referencing source tuples via an object-identity scan of the reduced source), so a graph with several relations referencing a shared hub (e.g. JOB's `ci→t, mc→t`) flattens to the fan-in cross product. In scope: any connected graph that is an undirected tree in any edge orientation. Diamonds / non-tree, disconnected, and cyclic graphs still raise `NotImplementedError` (diamonds deferred to a follow-up MR). See `test_join_multi_source_fan_in_cross_product` and `test_join_flattens_all_edge_orientations`.

- `[✅]` *Backlinks are reconstructed **after** Yannakakis reduction, never stored* (feature 003)  
  The bidirectional walk needs, for every hub tuple, the source tuples that reference it — the "backward"
  direction. These backlinks are not materialised anywhere; they are recomputed at walk time in two
  clearly separated phases. **Phase 1 — reduction:** `join` runs `subdatabase` (Yannakakis semijoin
  cascade) first, yielding a reduced DBF in which every surviving tuple provably extends to a full-join
  row. **Phase 2 — backlink resolution:** the walk then scans the *reduced* source relation and matches by
  **object identity** — a source tuple `s` references hub tuple `h` iff `s[ref_key] is h` (the `is`
  operator, not `==`). Only the edge *structure* (which relation references which, via which `ref_key`)
  is taken from the `JoinGraph`, and that graph is extracted from the **original** DBF, because
  `subdatabase`/`semijoin` clone RFs with fresh UUIDs and a graph rebuilt from the reduced DBF would drop
  edges. The identity test is sound because `semijoin` preserves each contained TF by object identity
  (shallow-copies the data dict), so `s[ref_key]` on a reduced tuple is the same instance it was before
  reduction. This is a **load-bearing invariant**: if `semijoin` ever deep-copies contained TFs, the
  backlink scan silently finds nothing and the join breaks — see the invariant note in `join._compute`
  (`fql/operators/joins.py`). Forward edges need no scan: they are followed directly through the inline FK
  pointer `tf[ref_key]`.

- `[⚠️]` *JoinPredicate pushdown during join (deferred)*  
  If the input DBF carries any `JoinPredicate` constraints, the join operator raises `NotImplementedError` rather than silently ignoring them. Predicate pushdown — applying user-supplied join conditions during the tuple combination phase — is deferred to a follow-up implementation.

- `[⚠️]` *Non-tree acyclic graphs / diamond references (deferred)*  
  The join operator assumes the reference graph forms an undirected tree. If a relation is reachable via two or more distinct paths (a diamond pattern or non-tree acyclic graph), the operator raises `NotImplementedError`. Handling such graphs would require enumerating over a spanning tree plus a residual-edge consistency check and is deferred to a follow-up implementation.

- `[✅]` *Edge direction independent: every orientation of a tree reference graph is joinable*  
  Because the walk is bidirectional (feature 003), edge direction no longer decides joinability — it only decides which relation is embedded where. For the tree A-C, B-C, C-D all 2³ = 8 orientations flatten, each to the same full join (with one tuple per relation, a single row nesting all four). Multi-source orientations (two or more pure sources) are handled by entering the shared hub's other edges backward. See `test_join_flattens_all_edge_orientations`. This matches `subdatabase`, which is likewise direction-independent.

### Semijoin & Subdatabase

- `[✅]` ***semijoin** — reduce one RF to tuples that participate in a join; reference direction given or detected*  
  Filters one relation in a DBF to keep only tuples that participate in a join with another relation, based on FDM references installed via `add_reference`. The reference direction (which relation holds the reference) is given by `source=`; if omitted, it is determined by inspecting `ForeignValueConstraint` metadata, and `ValueError` is raised if both relations carry a reference with that attribute name (ambiguous) or neither does. `subdatabase` always passes `source`. See `test_semijoin_without_source_raises_when_both_relations_carry_ref_key` and `test_subdatabase_chain_with_same_ref_key_on_every_hop`. Returns a new DBF with the reduced relation swapped in; constraints are copied to enable chaining.

- `[✅]` ***subdatabase** — compute minimal subdatabase via Yannakakis semi-join reduction; extracts join graph from ForeignValueConstraints*  
  Accepts a DBF and returns a new DBF containing only tuples that participate in the full join across all relations, computed via the Yannakakis semi-join reduction algorithm. The join graph is extracted automatically from `ForeignValueConstraint` metadata. The reduction is expressed as a cascade of `semijoin` operators, making the computation inspectable via the plan IR. Only acyclic graphs are supported; input constraints are preserved in the output.

- `[✅]` *Direction-independent: every orientation of an acyclic reference graph reduces identically*  
  Unlike the flattening `join`, subdatabase does not care about edge direction. The join graph is traversed as undirected (Yannakakis's spanning-tree BFS needs both directions), so any orientation of an acyclic reference graph reduces to the same result. For the tree A-C, B-C, C-D all 2³ = 8 orientations are supported. See `test_subdatabase_works_for_all_edge_orientations`.

### Flatten

- `[✅]` ***flatten** — convert nested join output to flat SQL-style rows with dot-separated keys*  
  Transforms a nested RF (typically from `join` output) into flat SQL-style rows by recursively collecting all scalar leaves and assigning them dot-separated path keys. For example, a nested row `{users: TF({name: "Alice", dept: TF({name: "Dev"})})}` becomes `{users.name: "Alice", users.dept.name: "Dev"}`. Output rows use sequential integer keys starting at 0.

- `[✅]` *Supports arbitrary nesting depth and star schemas*  
  The flatten operator recursively walks arbitrarily deep nesting of AF-valued attributes, producing dot-separated keys of any length. It correctly handles star schemas where multiple relations reference the same leaf relation, creating multiple paths to the same leaf in the flattened output.

- `[✅]` *Materialises computed and domain-backed attributes as static values*  
  During flattening, computed attributes are evaluated and frozen as plain Python values in the output; domain-backed default attributes are included when the source TF carries a finite domain. No callables or lazy-evaluation wrappers are carried forward into the flattened rows.

- `[✅]` *Cycle detection raises `ValueError`*  
  The flatten operator tracks visited AF identities (by UUID) along each root-to-leaf path and raises `ValueError` if a reference cycle is detected. Only acyclic reference graphs are supported.

- `[⚠️]` *Attributes containing dots in their name cause key collisions (known limitation)*  
  If an attribute name itself contains a dot (e.g., `"user.name"` as a single key), the flattened output may produce key collisions with recursively built paths from other nested attributes. This is a known limitation of the dot-notation scheme.

### Aggregation

- `[✅]` ***aggregate** — apply named aggregation functions to an RF, returning a TF*  
  Accepts an RF and one or more named aggregation functions, applies each to the RF, and returns an unfrozen TF with keys matching the aggregation names and values being the scalar results. For example, `aggregate(users, count=Count("id"), avg_age=Avg("age"))` returns a TF with two entries.

- `[✅]` *Built-in aggregators: **Max**, **Min**, **Count**, **Sum**, **Avg/Mean**, **Median***  
  Each aggregator is a callable class constructed with a single attribute name. When applied to an RF, it extracts that attribute from every item and computes the corresponding aggregate (maximum, minimum, count, sum, arithmetic mean, or median). Median performs a stable sort and handles both odd and even-sized inputs correctly. Aggregation folds only over tuples that map the attribute; an undefined attribute contributes no value (a stored `None` is a real value and does participate). Over an empty bag of values the aggregate is undefined and its key is omitted from the output TF (including `Sum` — absent, not `0`). `Count` is the exception: `Count("attr")` counts mapped values (like SQL `COUNT(col)`) and `Count()` counts tuples (`COUNT(*)`); zero is a valid count.

### Partition & Grouping

- `[✅]` ***partition** — split RF into DBF by a custom partitioning function; partitions are frozen*  
  Takes an RF and a user-supplied function that maps each `Item` to a partition key. Returns a DBF where each key is a distinct partition key and each value is a frozen RF containing all items that produced that key. The original RF is unmodified; each partition is frozen to prevent mutation after assignment.

- `[✅]` ***group_by** — partition RF by equality of one or more attributes*  
  Partitions an RF using one or more attribute names as grouping keys, automatically deriving a partitioning function that extracts those attributes from each item's value. When multiple attributes are provided, the partition key is a tuple of their values; for a single attribute, it is the value directly. Returns a frozen DBF with one frozen RF per distinct group.

- `[✅]` ***group_by_aggregate** — group_by followed by aggregate per group*  
  Combines grouping and aggregation: partitions an RF by one or more attributes using `group_by`, then applies aggregation functions to each resulting partition independently. Returns an RF with one TF per group, where each TF contains the group's aggregated results.

- `[✅]` ***partition_by_aggregate** — custom partition followed by aggregate per partition*  
  Partitions an RF using a custom partitioning function, then aggregates each partition. Returns an RF where keys are partition keys and values are the aggregated results. More general than `group_by_aggregate` — allows arbitrary partitioning logic.

- `[✅]` *`partition_by_aggregate` with keyword aggregates (structured plan)*  
  The partitioning key may be a lambda or structured (`Attr` / `Composite` / arithmetic / `Predicate`). Exactly one of `aggregation_function=<callable on the partition Item>` (opaque) or aggregates as keywords, e.g. `partition_by_aggregate(rf, partitioning_function=Lt("yob", 1980), count=Count(), oldest=Min("yob"))`; neither or both raise `ValueError`, a structured object (`Count()`, `Record`, predicate) as `aggregation_function` raises `TypeError`. With a structured key and built-in aggregates the plan is free of `Opaque`. Decision: `docs/changes/010-structured-partition-aggregates/`.

### Ranking & Ordering

- `[✅]` ***rank_by** — rank items by a key function; output uses sequential integer keys (ℕ)*  
  Produces a new AF with consecutive integer keys 0, 1, 2, … encoding rank position, and values being the input AF's values sorted by a user-supplied key function. Original keys are replaced by natural-number indices. Ties are broken stably by input order, matching Python's `sorted()` semantics. Composable with `filter_keys` to produce top-k or paginated results.

- `[✅]` ***items_sorted_by** — yield items as a sorted Python iterator (presentation, not algebraic)*  
  Returns a plain Python iterator (not an AF) over the input's items sorted by a key function. Unlike `rank_by`, this is intentionally a terminal operator signaling "leaving the FQL algebra for presentation" (printing, CSV export, pagination). The iterator is backed by an eagerly materialized sorted list.

- `[✅]` ***subset** — top-k by ranking key or arbitrary predicate-based subset*  
  Extracts a global subset of an AF in two modes: declarative top-k (via `ranking_key` and `k`) keeps the k items (after an optional offset) with the smallest ranking-key values (or largest if `reverse=True`); generic mode (via `subset_predicate`) accepts a function that receives the entire AF and returns an arbitrary subset. The two modes are mutually exclusive.

- `[✅]` *Structured ranking keys `Attr` / `Key` (serializable, plan without `Opaque`)*  
  `Attr("yob")` (attribute path of the item's value, dot or dunder form) and `Key()` (the item's key) from `fql.expressions` are drop-in replacements for ranking-key lambdas in `rank_by`, `subset` (top-k, also `top`/`bottom`) and `items_sorted_by`. They serialize to the plan IR as `{"type": "expression", ...}`. Items whose ranking attribute is not mapped are dropped instead of being sorted first/last (no NULL semantics); lambda keys keep their behaviour. Decision: `docs/changes/007-structured-ranking-keys/`.

- `[✅]` *Structured partition keys: `Attr`, `Composite`, `Predicate` in `partition`; `group_by` drops tuples without the grouping attribute*  
  `partition` accepts `Attr`, `Key`, `Composite` (from `fql.expressions`) or a `Predicate` as partitioning function; a `Predicate` is evaluated on the value and yields a bool (a comparison over a missing attribute gives `False`, `Missing(...)` gives `True`; `partition(P)` equals `{True: filter_values(P), False: filter_values(Not(P))}`), an expression key of `UNDEFINED` drops the tuple. `group_by` / `group_by_aggregate` build their key from `Attr` / `Composite` and drop tuples without a grouping attribute instead of raising. `Composite` and a bare `Predicate` also work as ranking keys. Plans stay free of `Opaque`; IR version 4. Decision: `docs/changes/008-structured-partition-keys/`.

### Set Operations

- `[✅]` ***union** / **V** — combine ≥2 AFs by keys; warns on duplicate key overwrite*  
  Merges ≥2 AFs (held in an input DBF) by combining all key-value pairs. If a key appears in multiple input AFs, the value from the last occurrence is retained and a warning is emitted. Returns a new AF with all keys from all inputs (latest-wins on duplicates).

- `[✅]` ***intersect** / **Ʌ** — keep keys present in all ≥2 AFs*  
  Returns a new AF containing only keys that appear in every input AF (held in an input DBF). Values are taken from the first input AF for each surviving key. Non-matching keys are silently discarded.

- `[✅]` ***minus** / **difference** — remove keys found in subsequent AFs*  
  Starts with the first input AF and removes any keys that appear in the second and subsequent AFs (held in an input DBF). Returns a new AF containing only keys from the first AF that are absent from all later AFs, preserving the first AF's values for surviving keys.

- `[✅]` ***cogroup** — group ≥2 AFs by shared key into a nested AF per key*  
  Takes ≥2 AFs (in an input DBF) and groups them by key. The output AF maps each distinct key to a nested AF whose keys are the input AF UUIDs and whose values are the originals from each input AF at that key. For each key, the nested AF shows which input AFs contained that key and their respective values.

- `[✅]` ***cogroup** with per-relation grouping attributes — equi-join over chosen attributes* (feature 001)  
  Optional `grouping_keys` mapping (a plain `dict` or an FDM AF) from input-relation name to the grouping attribute(s) — a single attribute name or a composite `tuple` — for that relation. When given, cogroup groups by the chosen attribute values instead of the item key, turning it into a classical equi-join (group keys from differently-named attributes co-group when their values are equal). Each leaf becomes a *set* of matching items keyed by their original item key, so duplicate matches within one relation are preserved (as in `group_by`). Missing attribute or missing relation entry fails fast (no SQL-NULL semantics). Default (`grouping_keys=None`) behaviour is unchanged.

### Reference Management

- `[✅]` ***add_reference** — add a foreign-key reference between two RFs in a DBF (installs FVC + RFOC)*  
  Adds a foreign-key relationship within a DBF by installing a `ForeignValueConstraint` on a source RF (keyed by a reference attribute) pointing to a target RF, and a symmetric `ReverseForeignObjectConstraint` on the target. The input DBF is cloned with fresh RFs so the original remains unchanged; the returned DBF is self-consistent with rebound intra-DBF references.

- `[✅]` ***drop_reference** — remove a foreign-key reference from a DBF*  
  Removes a foreign-key reference from a DBF by dropping the `ForeignValueConstraint` on the source RF and the matching `ReverseForeignObjectConstraint` on the target RF. The input DBF is cloned before modification. Raises `ValueError` if the source relation, target relation, or the reference itself does not exist. This also serves as the **blacklist for parallel references**: `join` turns every schema reference (except a self-reference, feature 013) into a mandatory edge, so a relation carrying two references to the *same* target (e.g. `movie_link.movie_id → title` and `movie_link.linked_movie_id → title`) yields a parallel edge and `join` rejects the non-tree graph; a query that joins along only one of them drops the unused edge before `join` to restore a tree — the opt-out dual of SQL naming each join it wants. (End-to-end verification against the join operator is a separate follow-up.)

- `[✅]` ***add_join_predicate** — register a cross-relation predicate on a DBF (evaluated lazily by join)*  
  Registers a `JoinPredicate` constraint on a DBF spanning one or more named relations, accepting either a plain callable (lambda) or a structured predicate (e.g., `Gt("users.age", Ref("departments.min_age"))`). The predicate is never evaluated during DBF mutations; it is held for lazy evaluation by the join operator when assembling tuple combinations.

- `[✅]` ***drop_join_predicate** — remove a join predicate by description, identity, or custom matcher*  
  Removes one or more `JoinPredicate`s from a DBF using one of three mutually exclusive modes: by description string (raises `ValueError` if not found), by predicate object identity (raises `ValueError` if not found), or by a custom callable matcher (silent no-op if no match, enabling idempotent drops). The input DBF is cloned and results frozen before return.

---

## FQL Predicates

### Comparison predicates (Eq, Gt, Lt, Gte, Lte)

- `[✅]` *Structured, serialisable predicates with callable interface (drop-in for lambdas)*  
  These five predicate classes implement the `Predicate` interface: they are callable (receiving an object and returning a boolean) and fully serialisable to a structured dict with `"type": "predicate"`, `"op"`, `"attr"`, and `"value"` fields. This allows filter operators to accept them wherever lambdas would normally go, while still exposing the comparison operation to the plan IR for inspection by downstream backends.

- `[✅]` *Support nested attribute paths (dot or dunder notation)*  
  The attribute path normalizes both dot notation (e.g., `"department.name"`) and double-underscore notation (e.g., `"department__name"`) to a common dot form, then traverses the attribute chain segment-by-segment, supporting arbitrary nesting depth on `DictionaryAttributeFunction` values.

- `[✅]` *Support attribute-to-attribute comparison via `Ref`*  
  If the `value` parameter is a `Ref` instance, the predicate resolves it against the same object as the left-hand side at evaluation time rather than using it as a literal. This enables comparisons like `Gt("end_year", Ref("start_year"))` that compare two attributes of the same object dynamically.

- `[✅]` *Serialise to plan IR dict; JSON round-trip*  
  Comparison predicates implement `to_dict()` returning a plain dict, and `Predicate.from_dict()` dispatches to the correct subclass for reconstruction. `Ref` instances are preserved through serialization. The plan IR handles JSON serialization and deserialization, supporting full round-trips through `json.dumps` / `json.loads`.

### Like

- `[✅]` *SQL-style `LIKE` with `%` wildcards (prefix, suffix, contains, exact)*  
  The `Like` predicate matches a string attribute value against a pattern supporting four forms: `"prefix%"` (startswith), `"%suffix"` (endswith), `"%contains%"` (substring), `"exact"` (no wildcards), and `"%"` (match everything). The attribute is resolved via the standard path mechanism and coerced to a string before matching.

- `[⚠️]` *Internal `%` patterns (e.g. `"H%st"`) not supported*  
  The pattern matching only recognizes `%` at the start and/or end of a pattern. Patterns with internal wildcards like `"H%st"` are treated as exact literal matches and will not behave as expected. This is a documented limitation.

### In

- `[✅]` *Membership test against a list, tuple, or set; JSON-compatible serialisation*  
  The `In` predicate resolves an attribute path and tests whether the resulting value is a member of a collection (list, tuple, or set). The `to_dict()` method coerces `values` to a list for JSON compatibility; a JSON round-trip always produces a list regardless of the original container type.

### Boolean combinators (And, Or, Not)

- `[✅]` *Compose predicates with logical conjunction, disjunction, and negation*  
  `And` takes ≥2 predicates and returns true only if all are satisfied; `Or` returns true if at least one is satisfied; `Not` negates a single predicate. Each is callable and composes arbitrary `Predicate` instances including other combinators.

- `[✅]` *Arbitrary nesting; serialisable and JSON round-trip*  
  Combinators recursively serialize their child predicates (e.g., `"and": [p1.to_dict(), p2.to_dict()]`) and deserialize by calling `Predicate.from_dict()` on each child. Deeply nested structures like `And(Or(Eq(...), Like(...)), Not(In(...)))` survive a full JSON round-trip.

### Ref

- `[✅]` *Sentinel for attribute-to-attribute comparisons; supports nested paths*  
  `Ref` wraps a dot- or dunder-separated attribute path and exposes a `resolve(obj)` method that extracts the attribute value from an object using the same path traversal logic as comparison predicates. It serializes to `{"type": "ref", "attr": ...}` and is reconstructed by `from_dict()`, enabling attribute-to-attribute comparisons to survive plan IR serialization.

---

## Plan / IR

### LogicalPlan & IR nodes

- `[✅]` *Extract an un-executed FQL operator pipeline to a `LogicalPlan` without running it*  
  The `extract(node)` function walks an `Operator` tree by reading the `input_function` attribute directly — never executing operators or triggering `.result` — and returns a `PlanChild` (`PlanNode` or `LeafRef`). The `extract_plan()` wrapper returns a `LogicalPlan` suitable for serialization and inspection.

- `[✅]` *Represent each operator as a `PlanNode` (operator name + parameters + input subplan)*  
  Each `PlanNode` stores the operator's class name as a string (e.g., `"filter_values"`), a tuple of serialized input subplans, and a mapping of keyword parameters passed to the operator. The operator name is decoupled from the Python class so the IR does not require the classes to be importable on the consuming side.

- `[✅]` *Represent AF leaves as `LeafRef` (UUID + class name + optional schema name)*  
  `LeafRef` is an immutable dataclass with the AF's integer UUID, unqualified class name (e.g., `"TF"`), and an optional `schema_name` for human readability (typically the key under which the AF appears in an enclosing DBF). The UUID is the canonical identifier; the other fields are informational.

- `[✅]` *Serialize non-serialisable values (lambdas, callables) as `Opaque` nodes with `repr` and `py_id`*  
  The parameter serializer detects callables (lambdas, functions, classes with `__call__`) and unknown types, wrapping them in `Opaque(reason="lambda"|"callable"|"unknown", repr=repr(value), py_id=id(value))`. This allows plan extraction to succeed even when the operator tree contains unserializable values, while marking them so a local executor can look up the original object by identity.

- `[✅]` *Structured predicates serialise inline; lambdas become Opaque*  
  Structured `Predicate` instances are detected during serialization and included as-is via their `to_dict()` method (appearing as `{"type": "predicate", "op": ...}` in the IR). Unstructured callables become `Opaque` markers. A plan can contain a mix of both.

- `[✅]` *No accidental `Opaque`: factories omitted, `project`/`group_by` attributes and built-in aggregations structured*  
  Factory parameters (`output_factory`, `output_factory_nested`, `output_factory_leaf`) are left out of the plan because they only choose the result AF class. `project` exposes `attributes` and `group_by` exposes `aggregate_keys` instead of internal lambdas. Built-in aggregation functions (`Count`, `Sum`, `Min`, `Max`, `Avg`/`Mean`, `Median`) serialize as `{"type": "aggregation", "op": ..., "attr": ...}` and roundtrip through JSON; `Mean` restores as `Avg`; user-built aggregations stay `Opaque`. Decision: `docs/changes/006-structured-plan-params/`.

- `[✅]` *Serialise to JSON string and deserialise back (`from_json` / `from_dict`)*  
  `LogicalPlan.to_json()` calls `to_dict()` then `json.dumps()` with optional indentation. `LogicalPlan.from_json(s)` calls `json.loads(s)` then `from_dict()`. Deserialization reconstructs `Opaque`, `Predicate`, built-in aggregation function (`Count`, `Sum`, ...), `PlanNode`, and `LeafRef` instances from their dict representations, preserving the full tree structure.

- `[✅]` *Validate IR version on deserialisation*  
  An `IR_VERSION` constant is stamped into every serialized plan. On deserialization, `from_dict()` reads `"ir_version"` and raises `ValueError` if it does not match the expected version, preventing silent misinterpretation of future format changes.

- `[✅]` *Human-readable `explain()` output with indented operator tree*  
  `LogicalPlan.explain()` recursively walks the plan tree and emits indented lines for each node: `LeafRef` nodes appear as `"leaf <af_class> <schema_name or uuid>"` and `PlanNode` nodes as `"<op>(<param=value, ...>)"`. Parameters are abbreviated for single-line readability (e.g., `Opaque` becomes `"<opaque lambda>"`).

### JoinGraph

- `[✅]` *Build join graph from DBF via `ForeignValueConstraint` inspection*  
  `JoinGraph.from_dbf(dbf)` iterates the DBF's named RFs and scans each RF's constraints for `ForeignValueConstraint`
  instances. For each constraint whose target AF is also a named relation in the DBF, an edge is added recording the
  source RF, target RF, and the reference attribute name (`ref_key`). Two exceptions follow below: a relation's
  self-reference, and a reference into an RF entered under several names.

- `[✅]` *Self-reference is not an automatic join edge (feature 013)*  
  A `ForeignValueConstraint` from a relation to **itself** (e.g. JOB's `title.episode_of_id → title`) is an
  object-identity pointer, not a join request, so `from_dbf` does not turn it into an edge. A self-referencing hub
  such as an unfiltered `title` now joins (previously the self-loop forced a cycle that `is_tree` /
  `check_acyclicity` rejected); a relation whose only reference is to itself is a plain one-relation DBF. Only the
  exact RF counts as "itself": a filtered copy (`title.where(...)`) still references the original `title`, which
  MR !79 resolves. See `test_join_self_reference_sharing_its_name_with_an_incoming_reference`,
  `test_join_accepts_self_referencing_pure_source`, `test_join_passes_a_sole_self_referencing_relation_through`, and
  `test_subdatabase_keeps_sole_self_referencing_relation_unchanged`.

- `[✅]` *Refuses references into an RF entered under several DBF names (aliases)*  
  If one RF is entered under several names (as in SQL's `FROM t AS a, t AS b`) and another relation references it,
  nothing tells which alias the reference means, so `from_dbf` raises `NotImplementedError` instead of guessing (a
  pairing by DBF order gave wrong answers, e.g. JOB 13a). Enter every name as its own relation, e.g.
  `info_type.where(lambda i: True)` for each (including the first, so the original RF is not in the DBF), and bind
  each reference with `add_reference`. `from_dbf` does not refuse aliases linked only by their own self-references,
  nor an aliased RF that only references others. The four constraint operators (`add_reference`, `drop_reference`,
  `add_join_predicate`, `drop_join_predicate`) refuse a DBF with aliases, because their copies would not keep the
  aliases the same relation. An explicit alias binding is a follow-up (TODO.md). See
  `test_from_dbf_refuses_a_referenced_relation_under_several_names`,
  `test_aliases_as_own_relations_join_in_any_dbf_order`, `test_from_dbf_allows_aliases_linked_only_by_self_references`,
  `test_from_dbf_aliased_source_with_outgoing_reference_edges_per_alias`, and
  `test_constraint_operators_refuse_aliases`.

- `[✅]` *Detect acyclicity (Kahn's topological sort)*  
  `check_acyclicity()` computes in-degree for all edge-participating nodes, seeds a queue with zero-in-degree nodes, and repeatedly dequeues nodes while decrementing target in-degrees. If fewer nodes are visited than participate in edges, a cycle exists and `ValueError` is raised.

- `[✅]` *Identify source nodes, isolated nodes, trivial graphs*  
  `pure_sources()` returns nodes with at least one outgoing edge and no incoming edges; `isolated_nodes()` returns nodes with neither; `is_trivial()` returns true iff the graph has no edges. These methods support operator policy decisions such as choosing error messages or branching on topology.

- `[✅]` *Auto-select or accept explicit root for join tree*  
  `select_root(root)` accepts a user-provided root name (asserting it exists in the graph) or auto-selects by finding a node with no incoming references. If no such node exists, the first node in insertion order is chosen as a fallback. The root is the starting point for join-tree construction.

- `[✅]` *Build Yannakakis semijoin cascade (bottom-up + top-down passes)*  
  `build_semijoin_cascade(root)` performs a BFS from the root to construct a rooted spanning tree, then generates two passes: a bottom-up post-order traversal (reducing each tree parent by its child) followed by a top-down pre-order traversal (reducing each child by its parent). Each step is a `SemijoinStep(reduce, by, ref_key, source)` consumed by the `semijoin` operator to progressively filter the DBF. `source` is the edge's referencing relation, so the direction is never guessed.

- `[✅]` *Grouping views: aggregates and DISTINCT (011; `AggregateBox` until 015)*  
  `View` is a node that holds a nested `JoinGraph` (its subgraph), named grouping keys (paths such as
  `"O.customer"`) and named aggregates (`Sum("L.price")`); grouping keys without aggregates are a
  DISTINCT projection (`is_distinct()`). `add_view` adds it to an enclosing graph, `add_edge` connects it to a base
  relation through a grouping key that is a reference (`X` or `X.attr`, relations compared by `uuid`). Views nest: a
  subgraph may contain views, and a path into an inner view is checked against its output names; `add_view` rejects a
  view that would contain its own graph, directly or through nested views. Logical representation only; not
  executable yet.

- `[✅]` *Filters, projections and views (015)*  
  `JoinGraph.add_filter(name, predicate)` attaches a filter to one node (WHERE; HAVING on a view node, where a
  built-in structured predicate may only read the view's outputs). A `View` may also carry
  `join_predicates` (`JoinPredicate`s declaring at least two relations of its subgraph; a built-in structured one must
  read exactly those) and a `projection` (named output paths, no DISTINCT); projection and grouping exclude each other,
  a view without both passes the joined rows on (`passes_rows_on()`). `add_edge` also accepts projection names.
  Logical representation only. See `docs/changes/015-join-graph-views/DECISION.md`,
  `test_structured_filter_on_base_relation_is_stored_under_its_name`,
  `test_filter_inside_view_is_stored_in_the_view_subgraph`, `test_filter_on_view_node_is_having_in_outer_graph`,
  `test_having_rejects_path_that_names_no_output_of_the_view`,
  `test_view_around_whole_graph_with_join_predicate_projection_and_having`,
  `test_view_construction_rejects_invalid_join_predicate`, `test_view_construction_rejects_invalid_projection`,
  `test_pass_through_view_outputs_its_relation_names`, `test_passes_rows_on_only_without_grouping_and_projection`
  and `test_view_joins_outer_graph_through_projection_name`.

- `[⚠️]` *Views: documented checking gaps (015)*  
  Accepted on purpose, each pinned by a test: `And` of single-relation parts as a join predicate; a filter on a view
  that passes rows on may read one or several of its relations (a second place for WHERE / join predicates);
  projection paths into base relations are not checked (no schema); a `JoinPredicate` nested inside `And` / `Or` /
  `Not` is not refused by `add_filter`; no path reaches a relation whose name contains `__` or `.`. See the notes in
  `docs/changes/015-join-graph-views/DECISION.md`.

- `[⚠️]` *View edges: fresh `uuid`s and composite keys are not recognised*  
  RFs of a filtered or cloned DBF have fresh `uuid`s, so a semantically correct edge is rejected (the same cause
  as the lost edges into a filtered relation, see the join-graph tutorial).
  A reference held inside a composite key (RSF) never becomes an edge (no `ForeignValueConstraint`).

- `[⚠️]` *Individual graph query methods tested only via integration, not in isolation*  
  Methods such as `pure_sources()`, `isolated_nodes()`, `is_trivial()`, `sole_relation_name()`, `outgoing_adjacency()`, and `connected_components()` are exercised through integration tests of operators that depend on them (e.g., `subdatabase`, `join`), but do not have dedicated unit tests that exercise each method independently.

---

## Store

- `[✅]` *Persist AFs to SQLite (key/blob store via SqliteDict)*  
  The `Store` class wraps a `SqliteDict` instance using the AF's integer UUID as the key. AF instances are pickled and stored as blobs, allowing them to be persisted and reloaded across process boundaries. An `atexit` handler ensures the store is closed cleanly when the process exits.

- `[✅]` *Register AF for persistence; load AF by UUID*  
  `register(af)` stores the AF under its UUID in the SQLite dict and caches it in an in-memory buffer. `load(afid)` retrieves from the persistent store, injects a reference to the store into the AF's `__dict__`, and caches it. `get(afid)` returns a cached copy if available, otherwise calls `load()`.

- `[✅]` *Lazy loading — AF values are fetched from the store on first access*  
  `get()` checks an in-memory buffer first and only fetches from disk if the AF is not cached. This allows large datasets to be referenced without loading all AFs into memory upfront — only AFs that are actually accessed are fetched from the SQLite store.

- `[✅]` *Pickle serialisation for stored blobs*  
  `SqliteDict` transparently handles pickle serialization and deserialization of stored blobs. The `Store` does not call pickle directly; all serialization is delegated to `SqliteDict`. The `__getstate__` / `__setstate__` protocol on AFs (see FDM section) controls what is included in the pickled representation.

---

## Benchmark datasets

- `[✅]` *Open a registered dataset as an FDM database and a DuckDB reference*
  `DATASETS[name].open()` returns a `LoadedDataset` when the dataset `has_data`, else a `Dataset` with keys and references only (e.g. `job`, the schema-only full dump). Its FDM rows are read out of the DuckDB connection, keyed by the declared primary keys, with each declared foreign key swizzled into a `Reference` to the target tuple. A `DECIMAL` stays a `Decimal` on both sides. A table or column name with `"` reaches SQL as one name, so no SQL in a name runs (`test_LoadedDataset_schema_runs_no_SQL_from_a_table_name`). After `open()`, the DuckDB connection reaches no file or URL, so SQL that names a file as a table fails (`test_LoadedDataset_execute_sql_reads_no_file`), SQL cannot switch file access on again (`test_LoadedDataset_execute_sql_cannot_enable_file_access`), and DuckDB's temp folder is out of reach too (`test_LoadedDataset_execute_sql_reads_no_file_in_the_temp_folder`), nor can SQL set one again (`test_LoadedDataset_execute_sql_cannot_bring_the_temp_folder_back`). Tests: `tests/benchmarks/datasets/test_dataset.py`, `tests/benchmarks/datasets/movies/test_movies_dataset.py`, `tests/benchmarks/datasets/tpch/test_tpch_dataset.py`, `tests/benchmarks/datasets/job/test_job_dataset.py`.

- `[✅]` *Reject a foreign key without a target row*
  `open()` raises `ValueError` naming table, column and count, and closes its connection. A reference from or to a table without a primary key raises `ValueError` naming that table; a reference on a column its table does not have raises `ValueError` naming table and column. For `tpch`, `open()` raises `duckdb.IOException` when DuckDB's `tpch` extension is not installed and cannot be downloaded.

- `[✅]` *Read the 113 JOB queries*  
  `benchmarks.job.job_query_files()` returns the query files of `benchmarks/job/queries/`, copied unchanged from `viktorleis/job`, sorted by file name (`10a.sql` before `1a.sql`). Hidden files and anything that is not a file, such as a folder or a broken link, are left out; a folder without a query file raises `FileNotFoundError`. Test: `tests/benchmarks/job/test_job_queries.py`.

- `[✅]` *Compare SQL and FQL results*
  `QueryResult.check_matches` compares rows as a multiset, or in order, by value and type, also inside a tuple, list or dict and in dict keys and set items: `1`, `1.0` and `True` do not match, nor do `Decimal("0.1")` and the float `0.1`; an `int` and a `Decimal` match by value. Where the SQL result holds a float, an `int` or finite `Decimal` of the FQL result is read as a float. Floats match up to a relative 1e-9 or an absolute 1e-12, and NaN matches NaN; dict keys and set items match only as Python compares them (the same object, or `==`), without float tolerance. Columns align by name; a single column aligns by position only with the unnamed column of an FQL scalar. The empty result of a statement without rows (`from_statement`) matches nothing. Tests: `tests/benchmarks/datasets/test_query_result.py`.

- `[✅]` *Downscale the JOB dump to its seeds, with guarantees*
  `downscale_job_data` writes `job/.data_seeds`: up to 3 rows of the join of every JOB query plus every row they reference. It writes into `.data_seeds.part` and replaces `.data_seeds` with that folder only after the checks; it stops with `GuaranteeViolated` when a query whose join finds rows on the full dump finds none on the seeds, or when a foreign key is dangling. Every JOB query's seed query parses and runs on the committed schema. Tests: `tests/benchmarks/datasets/job/setup/test_downscale_job_data.py`.

- `[✅]` *Verify the JOB download*
  `download_job_data` fetches over HTTPS with a timeout, stops when the server sends more or fewer bytes than the archive's size, checks the SHA-256 of the archive and never extracts the archive's `schematext.sql`: every JOB load runs the committed `job/schematext.sql`. Tests: `tests/benchmarks/datasets/job/setup/test_download_job_data.py`.

- `[✅]` *Share open datasets between callers*
  `LiveDatasets(DATASETS).get(name)` opens a dataset on first use and returns the same dataset until `discard(name)` or `close()`; a dataset that a caller closed stays closed for every caller until `discard`. `discard` returns `False` when the name holds no dataset (never fetched with `get`, or discarded), and `True` also for a dataset that a caller closed; `get` raises `KeyError` for an unregistered name. `close` closes every dataset, also after a failed close, then raises the first error. Tests: `tests/benchmarks/datasets/test_registry.py`.

- `[✅]` *Show FQL rows in the column order of SQL rows*
  `QueryResult.in_column_order_of(other)` returns the rows in the column order of `other`, with a column they lack as `None`; an unnamed scalar column aligns by position. Rows that do not align (a column `other` lacks, a duplicate name, or a result `from_statement`) come back unchanged. Tests: `tests/benchmarks/datasets/test_query_result.py`.

- `[✅]` *Run FQL with the runtime of the transpiler, under a checked database name*
  `FQL_RUNTIME` binds the operators the transpiler renders (`aggregate`, `Γ`, `group_by_aggregate`, `key_to_value`, `filter_values`, `join`, `drop_reference`, `project`, `rank_by`, `subset`), the predicates and aggregates, the FDM types `DBF`, `RF` and `TF`, the base class `AggregationFunction` of the aggregates, the date and number types (`date`, `datetime`, `timedelta`, `relativedelta`, `Decimal`), `re.fullmatch`, `fmean` and a few builtins (`len`, `set`, `list`, `float`, `sum`, `min`, `max`), each under a plain, non-dunder name. `check_database_name` rejects a `dbf_name` that is no Python name (also one that NFKC changes, such as `ｄａｔｅ`), a dunder name, or a name the runtime binds; `execute_fql` raises its `ValueError` before it runs the FQL. Tests: `tests/benchmarks/datasets/test_fql_runtime.py`, `tests/benchmarks/datasets/test_dataset.py`.

- `[✅]` *Datasets for the transpiler: `special_names`, `no_tables`, `join_graph`*
  `special_names` holds one table `order details` whose names need quotes in SQL (`first name`) or are Python keywords (`class`), a column that shadows the FDM method `project`, a column `it's` with a quote in its name, a column `"quoted"` with double quotes in its name, and values that need escaping; SQL and FQL read the same rows. `no_tables` declares nothing. `join_graph` declares the tables `a` to `d` without data, with self-references, the cycle `a` <-> `b`, the diamond `a` -> `b` -> `d` / `a` -> `c` -> `d`, parallel edges and a renamed reference. Tests: `tests/benchmarks/datasets/special_names/test_special_names_dataset.py`, `tests/benchmarks/datasets/no_tables/test_no_tables_dataset.py`, `tests/benchmarks/datasets/join_graph/test_join_graph_dataset.py`.

- `[✅]` *Dataset for the transpiler: `events`*
  `events` holds one table `events(id, label, ts TIMESTAMP)` with 6 rows and no NULL, so that a case that reads a time of day can execute and match. SQL and FQL read the same `datetime` values, with the fraction of a second. Tests: `tests/benchmarks/datasets/events/test_events_dataset.py`.

---

## SQL transpiler

- `[✅]` *Hold a statement as IR*
  `Statement` and its subtypes hold one SQL statement in terms of FDM, without sqlglot nodes. `AliasGraph.tree()` turns the equalities between aliases into a `JoinTree` with at most one join, and `JoinTree.join` splits a condition over its roots. `Query` derives its condition (the tree's identities first), its join, its copied outputs and whether it is inlinable from its current clauses. Tests: `tests/benchmarks/tools/ir/`, `tests/benchmarks/datasets/test_schema.py`.

- `[✅]` *Admit only baseline SQL*
  `reject_non_baseline_sql` admits ISO SQL-92, what the JOB and TPC-H queries add, and the extensions accepted by decision: OFFSET and BOOLEAN. All other SQL raises `UnsupportedSql` with a `Limitation`: `DIALECT_SPECIFIC` for SQL outside the baseline, `UNSUPPORTED_STATEMENT` for SQL-92 without an FDM counterpart, `SCHEMA_QUALIFIED_TABLE` for a name with a schema, and `ALIAS_COLUMN_LIST` for an alias with a column list. All JOB queries and all TPC-H queries but Q13 pass. Test: `tests/benchmarks/tools/parse/test_sql_baseline.py`.

- `[✅]` *Catalog every limitation of the transpiler*
  `UnsupportedSql` carries one `Limitation` and its category. `benchmarks/tools/Limitations.md` lists every `Limitation` under its category, and a test fails when the names or categories disagree. Test: `tests/benchmarks/tools/test_limitations.py`.

- `[✅]` *Prepare SQL for the parser*
  `ill_typed_sql_rule` runs the type checks on the statement as written, right after `qualify` and before a later rule coerces its values. Then `factor_common_conjuncts` moves the conjuncts common to all branches of an OR out of the OR. Conjuncts match by their qualified SQL text after sqlglot's `simplify`, so `b = a` matches `a = b`. Test: `tests/benchmarks/tools/sql/test_optimization.py`.

- `[✅]` *Reject what SQL's types make FQL read otherwise*
  `reject_ill_typed_sql` rejects what would silently give another result than SQL: a comparison across type families, a CASE whose results span type families, a decimal literal against a float column or the reverse, a sub-day interval that does not directly shift a datetime, an interval divided or scaled by a value that is no whole number, and a cast to a date or datetime of a value that is neither a text literal nor of that type. Other ill-typed SQL is not looked for. A value of unknown type is trusted. Test: `tests/benchmarks/tools/parse/test_type_checks.py`.

- `[✅]` *Parse a query into its IR*
  `parse_query` reads the WITH, FROM, ON and WHERE clauses into a `Query` with a join tree, then SELECT, GROUP BY, HAVING, DISTINCT, ORDER BY, LIMIT and OFFSET. Foreign keys become reference reads under `Reference.ref_key`; a foreign key that SQL reads as a value becomes the key attribute of the referenced tuple. Tests: `tests/benchmarks/tools/parse/test_query_parser.py`, `tests/benchmarks/tools/parse/test_join_tree_parser.py`, `tests/benchmarks/tools/parse/test_expression_parser.py`, `tests/benchmarks/tools/parse/test_cte.py`.

- `[✅]` *Parse a write or DDL statement into its IR*
  `parse_statement` makes an `Insert`, `Update`, `Delete`, `CreateTable` or `DropTable`. Test: `tests/benchmarks/tools/parse/test_statement_parser.py`.

- `[✅]` *Read keys and references from the schema*
  `Schema.reference_of` gives the reference of one foreign-key column, and `PrimaryKey.missing_from` the key columns that a column list does not name. Test: `tests/benchmarks/datasets/test_schema.py`.

- `[✅]` *Render a statement as FQL*
  `StatementRenderer.render_statement` renders a `Query` as one FQL expression, and a write or DDL statement as Python statements that change the database. Each tested query reads the same rows in FQL as in DuckDB under four `Config` styles. A literal foreign key is written under its `Reference.ref_key`. Tests: `tests/benchmarks/tools/render/test_query_renderer.py`, `tests/benchmarks/tools/render/test_statement_renderer.py`, `tests/benchmarks/tools/render/test_config.py`.

- `[✅]` *Render filters as structured predicates*
  With `PredicateForm.STRUCTURED`, each conjunct of a filter becomes `fql.predicates` objects where one fits, and a lambda where not, for example a LIKE with `_` or an IN with a column. Test: `tests/benchmarks/tools/render/test_structured_predicates.py`.

- `[✅]` *Render LIKE as SQL matches it*
  A LIKE that needs a regular expression renders as `re.fullmatch` with `(?s)`: the pattern matches the whole value, and `%` and `_` also match a line break. Tests: `tests/benchmarks/tools/render/test_like.py`, `tests/benchmarks/tools/render/test_query_renderer.py`.

- `[✅]` *Run a SQL script through the transpiler and compare it with DuckDB*
  `run_script` runs each statement through every stage and records the status of each `Stage`; it stops at the first failing statement. On a dataset with data, it executes the FQL and the input SQL, names DuckDB's columns by position as the outputs of the IR, and compares the rows of a query as a multiset; under ORDER BY each side must also be sorted by the keys that are output columns. Under LIMIT, a mismatch leaves MATCH `None` only when DuckDB's rows without LIMIT and OFFSET tie at the cut on the selected ORDER BY keys, the keys of both sides match in order, and each FQL row matches its own row among them. A write gives no rows, so its MATCH stays `None`. A failure that is a `Limitation` is named in the result; an exception that no stage expects propagates. DDL changes the keys only for the later statements of the same script. `run_live_script` discards a dataset that a write or a computed attribute changed, or whose run raised. Tests: `tests/benchmarks/tools/pipeline/`.

- `[✅]` *Catalog how far each SQL feature and benchmark query gets*
  Each catalog case states the last `Stage` its SQL reaches and the `Limitation` that stops it. The catalog holds the cases of each SQL feature, the 113 JOB queries and the 22 TPC-H queries, and writes one report per catalog. A case that reaches `Stage.MATCH` reads the same rows in FQL as in DuckDB. Tests: `tests/benchmarks/tools/test_catalog.py`, `tests/benchmarks/tools/test_cases.py`.

- `[✅]` *Transpile SQL interactively in a local web app*
  `TranspilerServer` serves a page on `127.0.0.1`. `POST /api/transpile` runs a script with `run_live_script` on the selected dataset and `Config` styles, and returns the result as JSON: the status of each stage, the optimized SQL, the FQL (also pretty-printed), both results and the error. A request without SQL, with an unknown dataset or with an unknown style gets status 400. A request that does not come from the server's own page gets status 403: a `Host` other than `127.0.0.1:<port>` or `localhost:<port>`, an `Origin` other than that of the page, or a POST whose `Content-Type` is not `application/json`. A body over `MAX_BODY_BYTES` (1 MiB) gets status 413 and is not read. An exception out of the pipeline gets status 500. Runs are serialized, because a dataset is not thread-safe. Test: `tests/benchmarks/tools/app/test_server.py`.
