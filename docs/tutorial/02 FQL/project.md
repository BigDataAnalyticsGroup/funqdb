## Project

### Generic Form: AF → AF

```output: AF = project(input: AF, *attributes, **aliases)```

Projects the values contained in the ```input``` AF to the specified ```attributes``` and returns a new ```output```
AF. Each value in the output contains only the keys listed in ```attributes``` and, under each keyword of
```aliases```, the value found at its attribute or path (see [Paths and names](#paths-and-names)). Attributes not
present in a value are simply omitted rather than raising an error — in FDM and FQL, missing attributes are not
present rather than being present with a null value.

In contrast to [filter](filter.md), which selects **items** (rows) based on a predicate, project selects
**attributes** (columns) by name.

### Parameters

#### attributes

One or more attribute names to retain in each value:

```python
# as an operator:
from fql.operators.projections import project
result: RF = project(users, "name", "department").result

# as a convenience method:
result: RF = users.project("name", "department")

# relational algebra alias:
result: RF = users.π("name", "department")
```

At least one attribute or keyword must be provided.

#### Paths and names

A path such as ```"department.name"``` reads a nested value. ```project``` stores it under the path's last segment,
here ```name```. A keyword chooses the name instead:

```python
result: RF = users.project("name", dept="department.name")
# each TF holds the user's name under "name" and the department's name under "dept"
```

Two different attributes cannot be stored under the same name: ```project(users, "name", "department.name")``` raises
```ValueError```, as both would be stored as ```name```. Name one of them, or both, with a keyword. A keyword name
must contain neither ```.``` nor ```__```, as ```project``` and other parts of FDM and FQL read them as a path and
would not find the value under its name:

- ```project``` reads ```.``` as a path, but not ```__```;
- square brackets (```tf["department__name"]```) and the keywords of ```where``` (```where(department__name="Dev")```)
  read ```__``` as a path;
- predicates such as ```Eq``` and expressions such as ```Attr``` read both.

As ```project``` does not read ```__```, ```project(users, "department__name")``` looks up a single key named
```department__name```; a value without that key keeps no attribute for it.

### Special cases

#### TF → TF

> Select specific attributes from each value of a tuple whose values are AFs.

```output: TF = project(input: TF, *attributes, **aliases)```

```project``` keeps the given keys in each *value* of its input, so on a TF each value must itself be an AF:

```python
people: TF = TF({"alice": TF({"name": "Alice", "yob": 1990}), "bob": TF({"name": "Bob", "yob": 1985})})
result: TF = people.project("name", born="yob")
# result["alice"] holds name "Alice" and born 1990, result["bob"] holds name "Bob" and born 1985
```

A TF whose values are scalars raises ```TypeError```: ```TF({"name": "Alice", "yob": 1990}).project("name")```
fails, as ```"Alice"``` is no AF. To keep some attributes of a single tuple, use ```filter_keys```:
```filter_keys(tf, lambda key: key in {"name"}).result```.

#### RF → RF

> Select specific attributes from each tuple in a relation.

```output: RF = project(input: RF, *attributes, **aliases)```

*For instance*, this is semantically equivalent to the SELECT-clause in SQL or 𝛑 (projection) in relational
algebra — selecting which columns to return. Note that unlike SQL, duplicate elimination cannot occur because
each item retains its unique key.

#### DBF → DBF

> Select specific tuples, by key, from each relation in a database.

```output: DBF = project(input: DBF, *attributes, **aliases)```

The values of a DBF are relations, so ```project``` keeps the tuples under the given keys: ```db.project(1)```
keeps only the tuple under key ```1``` in each relation (a relation without one is left empty),
```db.project(first=1)``` stores that tuple under the key ```first```, and ```db.project("name")``` leaves every
relation empty unless it stores a tuple under the key ```"name"```. To project the attributes of each tuple, project
each relation (```db.users.project("name")```).
