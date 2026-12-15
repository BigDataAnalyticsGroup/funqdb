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

"""How the renderer turns subqueries and expressions into FQL."""

from collections.abc import Iterator
from datetime import date, datetime
from decimal import Decimal

import duckdb
import pytest

from benchmarks.datasets.dataset import DatasetDefinition, LoadedDataset
from benchmarks.datasets.dataset_types import Reference
from benchmarks.datasets.fql_runtime import FQL_RUNTIME
from benchmarks.datasets.movies.movies_dataset import MOVIES
from benchmarks.datasets.schema import PrimaryKey, Schema
from benchmarks.datasets.special_names.special_names_dataset import SPECIAL_NAMES
from benchmarks.tools.ir.expressions import (
    TIME_OF_DAY_PARTS,
    BinaryExpression,
    Expression,
    ExtractExpression,
    ExtractPart,
    IntervalExpression,
    IntervalUnit,
    Literal,
)
from benchmarks.tools.ir.query import Query
from benchmarks.tools.limitations import Limitation, UnsupportedSql
from benchmarks.tools.render.config import Config, OperatorResult
from benchmarks.tools.render.fragments import group_aware_segments
from benchmarks.tools.render.query_renderer import QueryRenderer, ValueBase
from tests.benchmarks.tools.framework.parsing import query_from_sql
from tests.benchmarks.tools.framework.rendering import check_fql_reads_as_sql, fql_of

# The tables of the test schema below. A star marks a key column; the other
# columns are not declared.
#
#   movie_companies           title
#   +--------------+          +--------+
#   |  movie_id ---+--------->| *id    |
#   +--------------+          +--------+
#
#   movie_id is swizzled into the reference `movie`, not into `movie_id`
SCHEMA = Schema(
    references={"movie_companies": {"movie_id": Reference("movie", "title")}},
    primary_keys={"title": PrimaryKey(("id",))},
    columns={},
)
CORRELATED_EXISTS = (
    "SELECT t.title FROM title AS t WHERE EXISTS (SELECT * FROM aka_title AS at "
    "WHERE at.title = t.title)"
)
CORRELATED_EXISTS_IN_AGGREGATE = (
    "SELECT SUM(CASE WHEN EXISTS (SELECT * FROM aka_title AS at "
    "WHERE at.production_year = t.production_year) THEN 1 ELSE 0 END) AS s "
    "FROM title AS t"
)
SAMPLE_DATES = [
    date(2000, 12, 31),
    date(2001, 1, 1),
    date(1999, 1, 3),
    date(1, 1, 1),
    date(1996, 2, 29),
]  # year ends, the first date, a leap day
SAMPLE_TIMESTAMPS = [
    datetime(1999, 1, 3, 10, 20, 30, 500000),
    datetime(1969, 12, 31, 23, 59, 59, 999999),
]  # a fraction of a second, a moment before the epoch
# the parser rejects the time-of-day parts for a date
DATE_EXTRACTS = [
    pytest.param(part, value, id=f"{part.name}-{value}")
    for part in ExtractPart
    if part not in TIME_OF_DAY_PARTS
    for value in SAMPLE_DATES
]
TIMESTAMP_EXTRACTS = [
    pytest.param(part, value, id=f"{part.name}-{value}")
    for part in ExtractPart
    for value in SAMPLE_TIMESTAMPS
]

CONFIGS = [
    pytest.param(Config(), id="default"),  # structured predicates, operator calls
    pytest.param(
        Config.from_settings({"call_chaining": "METHOD", "predicate_form": "LAMBDA"}),
        id="method",
    ),  # lambdas and method calls
    pytest.param(
        Config.from_settings(
            {
                "attribute_access": "SUBSCRIPT",
                "operator_naming": "SYMBOLS",
                "operator_result": "CALL",
                "call_chaining": "OPERATOR",
                "predicate_form": "LAMBDA",
            }
        ),
        id="operators",
    ),  # every other style of the other options, with lambdas
    pytest.param(
        Config.from_settings(
            {
                "attribute_access": "PATH",
                "predicate_form": "STRUCTURED",
                "call_chaining": "METHOD",
            }
        ),
        id="paths",
    ),  # path access, structured predicates under method calls
]
# Queries on `movies` whose result is the same under SQL and FQL. A computed column
# keeps its source column: dropping it is a limitation the transpiler catalogs.
MOVIES_QUERIES = [
    pytest.param(
        "SELECT t.title FROM title AS t WHERE t.production_year > 2000", id="filter"
    ),  # one comparison
    pytest.param(
        "SELECT t.title FROM title AS t "
        "WHERE t.production_year > 2000 OR t.title = 'The Matrix'",
        id="or",
    ),  # a disjunction
    pytest.param(
        "SELECT t.title FROM title AS t WHERE NOT (t.production_year > 2000)",
        id="not",
    ),  # a negation
    pytest.param(
        "SELECT t.title FROM title AS t WHERE t.title IN ('The Matrix', 'Heat') "
        "AND t.production_year NOT BETWEEN 2001 AND 2002",
        id="in-list-and-not-between",
    ),  # a list membership and a negated range
    pytest.param(
        "SELECT t.title FROM title AS t WHERE t.production_year NOT IN (1999, 2003)",
        id="not-in-list",
    ),  # a negated list membership
    pytest.param(
        "SELECT t.title FROM title AS t WHERE t.imdb_index IS NULL", id="is-null"
    ),  # an unmapped attribute
    pytest.param(
        "SELECT t.title FROM title AS t WHERE t.imdb_index IS NOT NULL",
        id="is-not-null",
    ),  # a mapped attribute
    pytest.param(
        "SELECT t.title FROM title AS t WHERE t.title LIKE 'The%'", id="like-prefix"
    ),  # startswith
    pytest.param(
        "SELECT t.title FROM title AS t WHERE t.title LIKE '%ed'", id="like-suffix"
    ),  # endswith
    pytest.param(
        "SELECT t.title FROM title AS t WHERE t.title NOT LIKE '%Matrix%'",
        id="not-like-contains",
    ),  # a negated substring test
    pytest.param(
        "SELECT t.title FROM title AS t WHERE t.title LIKE 'The M_trix%'",
        id="like-regex",
    ),  # `_` needs a regular expression
    pytest.param(
        "SELECT t.title FROM title AS t WHERE t.title LIKE '%M_trix'",
        id="like-regex-whole-value",
    ),  # "The Matrix" matches; "The Matrix Reloaded" only begins with a match
    pytest.param(
        "SELECT t.title, t.production_year FROM title AS t "
        "ORDER BY t.production_year DESC, t.title LIMIT 3",
        id="order-limit",
    ),  # two order keys and a top 3
    pytest.param(
        "SELECT t.title, t.production_year, t.id FROM title AS t "
        "ORDER BY t.production_year DESC, t.title, t.id DESC LIMIT 4",
        id="order-three-directions",
    ),  # three sort runs: the innermost sorts by the last key
    pytest.param(
        "SELECT t.title FROM title AS t ORDER BY t.title LIMIT 2 OFFSET 1",
        id="offset",
    ),  # skips the first row
    pytest.param("SELECT COUNT(*) AS c FROM title AS t", id="count"),  # one scalar
    pytest.param(
        "SELECT MIN(t.production_year) AS lo, MAX(t.production_year) AS hi "
        "FROM title AS t",
        id="two-aggregates",
    ),  # two scalars of one aggregation
    pytest.param(
        "SELECT COUNT(*) + 1 AS c FROM title AS t", id="computed-aggregate"
    ),  # a value over an aggregate
    pytest.param(
        "SELECT COUNT(DISTINCT t.production_year) AS c FROM title AS t",
        id="count-distinct",
    ),  # counts each year once
    pytest.param(
        "SELECT t.production_year, AVG(t.id) AS a, MIN(t.title) AS m "
        "FROM title AS t GROUP BY t.production_year",
        id="group-by",
    ),  # aggregates per group
    pytest.param(
        "SELECT t.production_year, COUNT(*) AS c FROM title AS t "
        "GROUP BY t.production_year HAVING COUNT(*) > 1",
        id="having",
    ),  # a filter on the groups
    pytest.param(
        'SELECT t.production_year, COUNT(*) AS "title count" FROM title AS t '
        "GROUP BY t.production_year",
        id="aggregate-name-with-a-space",
    ),  # no keyword argument can carry the name
    pytest.param(
        "SELECT t.title, MAX(t.production_year) AS m FROM title AS t "
        "GROUP BY t.title ORDER BY m DESC, t.title",
        id="order-by-aggregate",
    ),  # orders the groups by an aggregate
    pytest.param(
        "SELECT DISTINCT t.production_year FROM title AS t", id="distinct"
    ),  # each year once
    pytest.param(
        "SELECT DISTINCT COUNT(*) AS c FROM title AS t GROUP BY t.production_year",
        id="distinct-groups",
    ),  # the groups grouped once more
    pytest.param(
        "SELECT t.production_year, t.production_year + 1 AS y FROM title AS t",
        id="computed",
    ),  # a value per tuple
    pytest.param(
        "SELECT t.production_year, CASE WHEN t.production_year > 2000 "
        "THEN 'new' ELSE 'old' END AS age FROM title AS t",
        id="case",
    ),  # a conditional value
    pytest.param(
        "SELECT t.production_year, CASE WHEN t.production_year > 2000 "
        "THEN 'new' END AS age FROM title AS t",
        id="case-without-else",
    ),  # None where no branch holds, as SQL's NULL
    pytest.param(
        "SELECT t.title, SUBSTRING(t.title, 1, 3) AS s FROM title AS t",
        id="substring",
    ),  # a slice of a string
    pytest.param(
        "SELECT t.title, SUBSTRING(t.title, 0, 3) AS s FROM title AS t",
        id="substring-from-zero",
    ),  # start 0 is before the first character: two characters, not three
    pytest.param(
        "SELECT EXTRACT(YEAR FROM DATE '2001-02-03') AS y FROM title AS t",
        id="extract",
    ),  # a constant value per tuple
    pytest.param(
        "SELECT t.title, t.title AS again FROM title AS t", id="copy"
    ),  # one column selected twice
    pytest.param("SELECT t.title AS name FROM title AS t", id="named"),  # an alias
    pytest.param(
        "SELECT akt.title AS a, t.title AS b FROM aka_title AS akt, title AS t "
        "WHERE akt.movie_id = t.id",
        id="two-paths-with-one-last-segment",
    ),  # both paths end in `title`, each is stored under its output name
    pytest.param(
        "SELECT akt.title, t.title AS b FROM aka_title AS akt, title AS t "
        "WHERE akt.movie_id = t.id",
        id="one-of-two-equal-last-segments-named",
    ),  # only `t.title` needs a name
    pytest.param(
        "SELECT mc.movie_id, mc.company_id FROM movie_companies AS mc",
        id="two-foreign-keys-projected",
    ),  # both key values are read as `...id`, each stored under its column name
    pytest.param(
        "SELECT t.title AS self, t.id AS input_function FROM title AS t",
        id="named-as-a-parameter-of-project",
    ),  # `project` takes its own parameters by position only
    pytest.param(
        'SELECT t.title AS "movie title" FROM title AS t', id="named-with-a-space"
    ),  # no Python keyword, so the name is passed in a mapping
    pytest.param(
        "SELECT mc.note, cn.name FROM movie_companies AS mc, company_name AS cn "
        "WHERE mc.company_id = cn.id",
        id="reference",
    ),  # reads along one reference
    pytest.param(
        "SELECT t.title, cn.name FROM title AS t, movie_companies AS mc, "
        "company_name AS cn WHERE mc.movie_id = t.id AND mc.company_id = cn.id "
        "AND cn.country_code = '[us]'",
        id="reference-chain",
    ),  # two references, filtered at the end
    pytest.param(
        "SELECT MIN(t.title) AS m FROM title AS t, movie_keyword AS mk, "
        "keyword AS k, movie_companies AS mc WHERE mk.movie_id = t.id "
        "AND mk.keyword_id = k.id AND mc.movie_id = t.id",
        id="join",
    ),  # two roots join at the hub `t`
    pytest.param(
        "SELECT akt.title, t.production_year FROM aka_title AS akt, title AS t "
        "WHERE akt.movie_id = t.id AND akt.production_year = t.production_year",
        id="reference-and-filter",
    ),  # a filter that compares both ends of a reference
    pytest.param(
        "SELECT a.title FROM title AS a, title AS z WHERE a.episode_of_id = z.id "
        "AND (a.production_year > 1900 OR z.production_year > 2000)",
        id="reference-read-in-one-branch-of-an-or",
    ),  # the first branch holds without reading the reference, which must exist
    pytest.param(
        "SELECT a.title FROM title AS a, title AS z WHERE a.episode_of_id = z.id "
        "AND (a.production_year > 1900 OR z.production_year > 2000) IS TRUE",
        id="reference-read-in-an-or-under-is-true",
    ),  # IS TRUE compares, yet its OR holds without z, which must still exist
    pytest.param(
        "SELECT a.title FROM title AS a, title AS z WHERE a.episode_of_id = z.id "
        "AND CASE WHEN a.production_year > 1900 THEN 1 ELSE z.production_year END = 1",
        id="reference-read-in-a-case-branch",
    ),  # the THEN branch holds without reading z, which must still exist
    pytest.param(
        "SELECT a.title FROM title AS a, title AS z "
        "WHERE a.episode_of_id = z.id AND z.imdb_index IS NULL",
        id="null-test-through-a-reference",
    ),  # true for a title without an episode_of_id, which the join drops
    pytest.param(
        "SELECT mc.note FROM title AS t, movie_companies AS mc, movie_info AS mi, "
        "title AS z WHERE mc.movie_id = t.id AND mi.movie_id = t.id "
        "AND t.episode_of_id = z.id AND (mc.note IS NULL OR z.title LIKE 'A%')",
        id="reference-off-the-join-read-in-one-branch-of-an-or",
    ),  # t.episode_of_id leads out of the join of mc and mi
    pytest.param(
        "SELECT akt.title, mk.id FROM title AS t, aka_title AS akt, "
        "movie_keyword AS mk WHERE akt.episode_of_id = t.id AND mk.movie_id = t.id",
        id="join-drops-a-reference",
    ),  # akt.movie_id also leads to title, so the join drops it to stay a tree
    pytest.param(
        "SELECT t.production_year + 1 AS y FROM title AS t "
        "GROUP BY t.production_year + 1 HAVING t.production_year + 1 > 2000",
        id="computed-group-key-after-grouping",
    ),  # HAVING reads the computed key as the group holds it
    pytest.param(
        "SELECT t.title FROM title AS t, movie_keyword AS mk, keyword AS k "
        "WHERE mk.movie_id = t.id AND mk.keyword_id = k.id AND k.keyword = 'dream'",
        id="filter-on-a-join-root",
    ),  # the filter on k is pushed into the root mk
    pytest.param(
        "SELECT t.title FROM title AS t, movie_link AS ml "
        "WHERE ml.movie_id = t.id AND ml.linked_movie_id = t.id",
        id="tuple-identity",
    ),  # both references of ml lead to the same title
    pytest.param(
        "SELECT t.title FROM title AS t WHERE t.production_year > 1999.5",
        id="decimal-literal",
    ),  # an exact literal with a fraction
    pytest.param(
        "SELECT t.title FROM title AS t WHERE EXISTS "
        "(SELECT * FROM aka_title AS akt WHERE akt.title = t.title)",
        id="exists",
    ),  # a correlated EXISTS
    pytest.param(
        "SELECT t.title FROM title AS t WHERE NOT EXISTS "
        "(SELECT * FROM aka_title AS akt WHERE akt.title = t.title)",
        id="not-exists",
    ),  # a negated correlated EXISTS
    pytest.param(
        "SELECT t.title FROM title AS t WHERE t.production_year IN "
        "(SELECT akt.production_year FROM aka_title AS akt)",
        id="in-subquery",
    ),  # a membership in a subquery's column
    pytest.param(
        "SELECT t.title FROM title AS t WHERE t.production_year IN "
        "(SELECT akt.production_year FROM aka_title AS akt WHERE akt.title IN "
        "(SELECT t2.title FROM title AS t2 WHERE t2.production_year = t.production_year))",
        id="nested-in-subquery",
    ),  # an IN subquery in an IN subquery, correlated two levels out
    pytest.param(
        "SELECT t.title FROM title AS t WHERE t.production_year = "
        "(SELECT MAX(t2.production_year) FROM title AS t2)",
        id="scalar-subquery",
    ),  # an uncorrelated scalar
    pytest.param(
        "SELECT t.title FROM title AS t WHERE t.production_year > "
        "(SELECT MIN(akt.production_year) FROM aka_title AS akt "
        "WHERE akt.title = t.title)",
        id="correlated-scalar-subquery",
    ),  # a scalar per outer tuple
    pytest.param(
        "SELECT t.production_year, COUNT(*) AS c FROM movie_keyword AS mk, title AS t "
        "WHERE mk.movie_id = t.id GROUP BY t.production_year "
        "HAVING COUNT(*) > (SELECT COUNT(*) FROM title AS t2 "
        "WHERE t2.production_year = t.production_year)",
        id="correlated-subquery-reads-a-group-key",
    ),  # the group key, read along a reference, as the group holds it
    pytest.param(
        "SELECT t.production_year, COUNT(*) AS c FROM movie_keyword AS mk, title AS t "
        "WHERE mk.movie_id = t.id GROUP BY t.production_year "
        "HAVING EXISTS (SELECT * FROM aka_title AS akt "
        "WHERE akt.production_year = t.production_year)",
        id="correlated-exists-reads-a-group-key",
    ),  # the same read inside EXISTS
    pytest.param(
        "WITH recent AS (SELECT * FROM title AS t WHERE t.production_year > 2000) "
        "SELECT r.title FROM recent AS r",
        id="cte",
    ),  # an inlined CTE
    pytest.param(
        "SELECT mc.note FROM movie_companies AS mc "
        "WHERE mc.movie_id = 4 OR mc.company_id BETWEEN 2 AND 3",
        id="foreign-key-against-scalars",
    ),  # the key value in an equality and in a range
    pytest.param(
        "SELECT mc.id FROM movie_companies AS mc "
        "WHERE mc.movie_id IN (1, 4) AND mc.movie_id + 1 > 2",
        id="foreign-key-in-a-list-and-computed-with",
    ),  # the key value in a list and in arithmetic
    pytest.param(
        "SELECT ml.id FROM movie_link AS ml WHERE ml.movie_id < ml.linked_movie_id",
        id="foreign-keys-into-one-table-ordered",
    ),  # an order needs the key values of both references
    pytest.param(
        "SELECT mc.id FROM movie_companies AS mc WHERE mc.movie_id = mc.company_id",
        id="foreign-keys-into-different-tables",
    ),  # other tuples, yet equal key values in 2 of 13 rows
    pytest.param(
        "SELECT mc.note, mc.movie_id AS m FROM movie_companies AS mc "
        "ORDER BY mc.movie_id DESC, mc.id",
        id="foreign-key-selected-and-ordered-by",
    ),  # the key value as an output and as the order key
    pytest.param(
        "SELECT mc.movie_id, COUNT(*) AS c, SUM(mc.company_id) AS s "
        "FROM movie_companies AS mc GROUP BY mc.movie_id "
        "HAVING MAX(mc.company_id) > 1",
        id="foreign-key-grouped-and-aggregated",
    ),  # the key value as the group key and as an aggregate argument
    pytest.param(
        "SELECT mc.movie_id, COUNT(*) AS c FROM movie_companies AS mc "
        "GROUP BY mc.movie_id HAVING mc.movie_id IS NOT NULL",
        id="grouped-foreign-key-tested-not-null-in-having",
    ),  # the group holds the key value, not the reference: all 10 groups stay
    pytest.param(
        "SELECT t.kind_id, COUNT(*) AS c FROM title AS t "
        "GROUP BY t.kind_id HAVING t.kind_id IS NULL",
        id="grouped-foreign-key-tested-null-in-having",
    ),  # no title lacks a kind, so no group stays
    pytest.param(
        "SELECT mc.movie_id, COUNT(*) AS c FROM movie_companies AS mc "
        "GROUP BY mc.movie_id HAVING EXISTS "
        "(SELECT * FROM title AS t WHERE t.id = mc.movie_id AND t.production_year > 2000)",
        id="subquery-in-having-reads-a-grouped-foreign-key",
    ),  # the group holds the key value only, which the subquery compares with t.id
    pytest.param(
        "SELECT t.id, COUNT(*) AS c FROM title AS t GROUP BY t.id HAVING EXISTS "
        "(SELECT * FROM movie_companies AS mc WHERE mc.movie_id = t.id)",
        id="subquery-in-having-reads-a-grouped-key",
    ),  # the group is no title tuple, so the foreign key compares with its key value
    pytest.param(
        "SELECT mc.id FROM movie_companies AS mc WHERE EXISTS "
        "(SELECT t.id FROM title AS t GROUP BY t.id HAVING mc.movie_id = t.id)",
        id="having-of-a-subquery-compares-its-grouped-key-with-a-foreign-key",
    ),  # the same comparison, with the group inside the subquery: all 13 rows
    pytest.param(
        "SELECT t.kind_id, COUNT(*) AS c FROM title AS t GROUP BY t.kind_id, "
        "CASE WHEN t.kind_id IS NULL THEN 0 ELSE t.production_year END "
        "HAVING CASE WHEN t.kind_id IS NULL THEN 0 ELSE t.production_year END = 1999",
        id="having-repeats-a-computed-key-over-a-grouped-foreign-key",
    ),  # the computed key as GROUP BY read it, although kind_id is a group key too
    pytest.param(
        "SELECT a.movie_id, COUNT(*) AS c FROM aka_title AS a GROUP BY a.movie_id, "
        "CASE WHEN a.episode_of_id = a.movie_id THEN 1 ELSE 0 END "
        "HAVING CASE WHEN a.episode_of_id = a.movie_id THEN 1 ELSE 0 END = 1",
        id="having-repeats-a-computed-key-comparing-a-grouped-foreign-key",
    ),  # the same for the equality of two foreign keys into one table
    pytest.param(
        "SELECT t.kind_id, SUM(CASE WHEN t.kind_id IS NULL THEN 0 ELSE 1 END) AS s "
        "FROM title AS t GROUP BY t.kind_id "
        "HAVING CASE WHEN t.kind_id IS NULL THEN 0 ELSE 1 END = 1",
        id="having-repeats-a-computed-aggregate-argument",
    ),  # the argument is computed before grouping, yet no group holds it: 4 groups
    pytest.param(
        "SELECT t.kind_id, SUM(CASE WHEN t.kind_id IS NULL THEN 0 ELSE 1 END) AS s "
        "FROM title AS t GROUP BY t.kind_id "
        "ORDER BY CASE WHEN t.kind_id IS NULL THEN 0 ELSE 1 END, t.kind_id",
        id="order-by-repeats-a-computed-aggregate-argument",
    ),  # the same in an order key
    pytest.param(
        "SELECT t.episode_of_id IS NULL AS missing, COUNT(*) AS c FROM title AS t "
        "GROUP BY t.episode_of_id IS NULL HAVING t.episode_of_id IS NULL",
        id="having-repeats-a-null-test-that-is-the-group-key",
    ),  # the group holds the outcome of the test, not episode_of_id: (True, 16)
    pytest.param(
        "SELECT t.kind_id, COUNT(*) AS c FROM title AS t "
        "GROUP BY t.kind_id, t.kind_id IS NOT NULL HAVING t.kind_id IS NOT NULL",
        id="having-repeats-a-null-test-of-a-grouped-foreign-key",
    ),  # the same, with the tested foreign key as a group key too: 4 groups
    pytest.param(
        "SELECT t.production_year + 1 AS y FROM title AS t "
        "GROUP BY t.production_year + 1 "
        "HAVING SUM(CASE WHEN t.episode_of_id = t.id THEN 1 ELSE 0 END) = 0",
        id="having-aggregates-beside-a-computed-group-key",
    ),  # the aggregate's argument is parsed once, as HAVING reads it: all 13 groups
    pytest.param(
        "SELECT t.title FROM title AS t WHERE EXISTS "
        "((SELECT * FROM aka_title AS akt WHERE akt.movie_id = t.id))",
        id="exists-of-a-subquery-in-further-parentheses",
    ),  # the parentheses change nothing
    pytest.param(
        "SELECT DISTINCT mc.movie_id FROM movie_companies AS mc",
        id="foreign-key-distinct",
    ),  # 10 key values in 13 rows
    pytest.param(
        "SELECT COUNT(DISTINCT mc.movie_id) AS d, MIN(mc.company_id) AS low, "
        "COUNT(*) AS n FROM movie_companies AS mc",
        id="foreign-key-in-ungrouped-aggregates",
    ),  # told apart and compared by key value
    pytest.param(
        "SELECT t.title FROM title AS t "
        "WHERE t.id IN (SELECT mc.movie_id FROM movie_companies AS mc)",
        id="key-in-a-subquery-of-foreign-keys",
    ),  # the shape of TPC-H Q18: 10 of 19 titles
    pytest.param(
        "SELECT mc.id FROM movie_companies AS mc "
        "WHERE mc.movie_id NOT IN (SELECT mi.movie_id FROM movie_info AS mi)",
        id="foreign-key-not-in-a-subquery-of-foreign-keys",
    ),  # key values on both sides
    pytest.param(
        "SELECT mc.id FROM movie_companies AS mc, cast_info AS ci "
        "WHERE mc.movie_id = ci.movie_id AND mc.company_id < ci.person_id",
        id="foreign-keys-of-two-roots-compared",
    ),  # the join stays a reference join; the filter reads two key values
]
# Queries on `movies` that the renderer rejects, each with the limitation it raises.
REJECTED_QUERIES = [
    pytest.param(
        "SELECT t.title FROM title AS t WHERE EXISTS "
        "(SELECT MAX(akt.production_year) FROM aka_title AS akt)",
        Limitation.EXISTS_OVER_AGGREGATE,
        id="exists-over-aggregate",
    ),  # one row even over no rows, so always true
    pytest.param(
        "SELECT t.title FROM title AS t WHERE (t.production_year + 1) IS NULL",
        Limitation.NULL_IN_PREDICATE,
        id="is-null-of-a-computed-value",
    ),  # FQL tests only whether an attribute is mapped
    pytest.param(
        "SELECT CASE t.production_year WHEN 1999 THEN 1 ELSE 0 END + COUNT(*) AS x "
        "FROM title AS t GROUP BY CASE t.production_year WHEN 1999 THEN 1 ELSE 0 END",
        Limitation.AGGREGATE_MIXED_WITH_COLUMN,
        id="simple-case-as-a-group-key-beside-an-aggregate",
    ),  # valid SQL: the whole CASE is the group key
    pytest.param(
        "SELECT CASE t.production_year WHEN 2000 THEN COUNT(*) ELSE 0 END AS x "
        "FROM title AS t GROUP BY t.production_year",
        Limitation.AGGREGATE_MIXED_WITH_COLUMN,
        id="simple-case-of-a-group-key-beside-an-aggregate",
    ),  # the base of a simple CASE is a column beside the aggregate too
    pytest.param(
        "WITH gone AS (DELETE FROM movie_link) SELECT t.id FROM title AS t",
        Limitation.DIALECT_SPECIFIC,
        id="cte-that-writes",
    ),  # only a query defines a CTE in ISO SQL
    pytest.param(
        'SELECT t.title AS "a__b" FROM title AS t',
        Limitation.PATH_SEPARATOR_NAME,
        id="output-name-with-a-path-separator",
    ),  # FDM reads `__` as a path
    pytest.param(
        'SELECT t.title AS "a.b" FROM title AS t',
        Limitation.PATH_SEPARATOR_NAME,
        id="output-name-with-a-dot",
    ),  # `project` reads `.` as a path, so it takes no such name
    pytest.param(
        "SELECT COUNT(*) + 1 AS c, COUNT(*) AS a__b FROM title AS t",
        Limitation.PATH_SEPARATOR_NAME,
        id="aggregate-name-with-a-path-separator",
    ),  # c would read the aggregate as tf.a__b, a path
    pytest.param(
        "SELECT COUNT(*) AS input_function FROM title AS t",
        Limitation.OPERATOR_PARAMETER_NAME,
        id="aggregate-named-as-a-parameter",
    ),  # aggregate(input_function=...) would bind the relation twice
    pytest.param(
        "SELECT t.production_year, COUNT(*) AS input_function FROM title AS t "
        "GROUP BY t.production_year",
        Limitation.OPERATOR_PARAMETER_NAME,
        id="grouped-aggregate-named-as-a-parameter",
    ),  # the same for group_by_aggregate
    pytest.param(
        "SELECT t.production_year + 1 AS mk FROM title AS t, movie_keyword AS mk, "
        "movie_companies AS mc WHERE mk.movie_id = t.id AND mc.movie_id = t.id",
        Limitation.COMPUTED_ALIAS_SHADOWS_COLUMN,
        id="computed-output-named-as-a-join-alias",
    ),  # the join tuple stores mk already
    pytest.param(
        "SELECT COUNT(*) AS self FROM title AS t",
        Limitation.OPERATOR_PARAMETER_NAME,
        id="aggregate-named-self",
    ),  # aggregate.__init__ already binds self
    pytest.param(
        "SELECT t.production_year, COUNT(*) AS self FROM title AS t "
        "GROUP BY t.production_year",
        Limitation.OPERATOR_PARAMETER_NAME,
        id="grouped-aggregate-named-self",
    ),  # the same for group_by_aggregate
]
# The tables of the `links` dataset below. A star marks a key column.
#
#   link                       node
#   +--------------+           +--------+
#   | *id          |           | *id    |
#   |  source_id --+---------->|        |
#   |  target_id --+---------->|        |
#   +--------------+           +--------+
#
#   links: 1: 1 -> 1, 2: 1 -> 2, 3: 2 -> 2, 4: 2 -> 1, 5: 2 -> 1
#   so two of the four groups (source_id, target_id) lead to one node twice
LINK_KEYS = {"link": PrimaryKey.of("id"), "node": PrimaryKey.of("id")}  # plain keys
# what every query below selects: the four groups (source_id, target_id) of `link`
LINK_GROUPS = (
    "SELECT l.source_id, l.target_id, COUNT(*) AS c FROM link AS l "
    "GROUP BY l.source_id, l.target_id"
)
# CASE over the two foreign keys of `link`: 0 for a loop
LOOP_CASE = "CASE WHEN l.source_id = l.target_id THEN 0 ELSE 1 END"
# CASE over one foreign key of `link`, as a computed group key: 1 for every link
MAPPED_CASE = "CASE WHEN l.source_id IS NULL THEN 0 ELSE 1 END"
# Queries on `links` that read foreign keys after grouping.
GROUPED_LINK_QUERIES = [
    pytest.param(
        f"{LINK_GROUPS} HAVING l.source_id = l.target_id", id="having-equal"
    ),  # the groups (1, 1) and (2, 2)
    pytest.param(
        f"{LINK_GROUPS} HAVING l.source_id <> l.target_id", id="having-not-equal"
    ),  # the groups (1, 2) and (2, 1)
    pytest.param(
        f"{LINK_GROUPS} HAVING l.source_id IN (l.target_id)", id="having-in-a-list"
    ),  # as the equality
    pytest.param(
        f"{LINK_GROUPS} ORDER BY {LOOP_CASE}, l.source_id, l.target_id",
        id="order-by-case",
    ),  # the two loops first
    pytest.param(
        f"SELECT {MAPPED_CASE} AS k, COUNT(*) AS c FROM link AS l "
        f"GROUP BY {MAPPED_CASE} HAVING {MAPPED_CASE} = 1",
        id="having-repeats-a-computed-key-that-tests-a-foreign-key",
    ),  # the group holds the computed key, not `source_id`: the one group of 5 stays
]
# Queries on `special_names`, whose names need quotes in SQL and care in FQL.
SPECIAL_NAMES_QUERIES = [
    pytest.param(
        'SELECT "first name", "class", "it\'s" FROM "order details" ORDER BY id',
        id="quoted-names",
    ),  # a space, a keyword and a quote in the names
    pytest.param('SELECT * FROM "order details"', id="star"),  # every column
    pytest.param(
        'SELECT o."first name" FROM "order details" AS o '
        'WHERE o."class" > 2 AND o."it\'s" < 30',
        id="quoted-filter",
    ),  # filters on quoted names
    pytest.param(
        "SELECT o.id FROM \"order details\" AS o WHERE o.project LIKE 'back%line'",
        id="like-across-a-line-break",
    ),  # `%` spans the line break of row 3, as in SQL
]


@pytest.fixture(scope="module")
def movies() -> Iterator[LoadedDataset]:
    """The `movies` dataset, shared by the tests below that only read it."""
    dataset = MOVIES.open()  # the same rows on both sides
    yield dataset  # read, never written
    dataset.close()  # releases the DuckDB connection


@pytest.fixture(scope="module")
def special_names() -> Iterator[LoadedDataset]:
    """The `special_names` dataset, shared by the tests below that only read it."""
    dataset = SPECIAL_NAMES.open()  # the same rows on both sides
    yield dataset  # read, never written
    dataset.close()  # releases the DuckDB connection


def build_links_connection() -> duckdb.DuckDBPyConnection:
    """A fresh DuckDB connection with two nodes and the five links drawn above."""
    connection = duckdb.connect()  # in memory, private to one dataset
    connection.execute("CREATE TABLE node (id INTEGER)")  # the target of both keys
    connection.execute(
        "CREATE TABLE link (id INTEGER, source_id INTEGER, target_id INTEGER)"
    )  # two foreign keys into `node`
    connection.execute("INSERT INTO node VALUES (1), (2)")  # the two nodes
    connection.execute(
        "INSERT INTO link VALUES (1, 1, 1), (2, 1, 2), (3, 2, 2), (4, 2, 1), (5, 2, 1)"
    )  # two loops, and three links between different nodes
    return connection  # read by `LINKS.open`


LINKS = DatasetDefinition(
    name="links",
    references={
        "link": {
            "source_id": Reference("source_id", "node"),
            "target_id": Reference("target_id", "node"),
        }
    },
    primary_keys=LINK_KEYS,
    build_connection=build_links_connection,
)


@pytest.fixture(scope="module")
def links() -> Iterator[LoadedDataset]:
    """The `links` dataset, shared by the tests below that only read it."""
    dataset = LINKS.open()  # the same rows on both sides
    yield dataset  # read, never written
    dataset.close()  # releases the DuckDB connection


def test_QueryRenderer_render_expression_rejects_a_correlated_column_outside_its_query():
    """A correlated column reads its enclosing tuple, which only a rendered query binds."""
    query = parse(CORRELATED_EXISTS)  # a correlated EXISTS
    subquery = query.condition.subquery  # the EXISTS subquery
    renderer = QueryRenderer(Config())  # the default style
    base = ValueBase("i1", False)  # the subquery's own binding only

    with pytest.raises(
        ValueError, match="outside the query that encloses it"
    ):  # t.title
        renderer.render_expression(subquery.condition, subquery, base, False)  # unbound


def test_group_aware_segments_rejects_the_reference_of_a_grouped_foreign_key():
    """A group holds the key value of a grouped foreign key, so its reference cannot be read off the group."""
    sql = (
        "SELECT mc.movie_id, COUNT(*) AS c FROM movie_companies AS mc "
        "GROUP BY mc.movie_id"
    )  # grouped by a foreign key
    query = parse(sql)  # over the test schema, whose reference is named `movie`
    (group_key,) = query.group_keys  # the key value `movie.id`
    reference = group_key.as_reference()  # the reference `movie` itself

    with pytest.raises(UnsupportedSql) as rejection:  # nothing to read it from
        group_aware_segments(reference, query, True, False)  # read after grouping

    assert rejection.value.limitation is Limitation.FOREIGN_KEY_AS_VALUE  # as cataloged


@pytest.mark.parametrize(("sql", "limitation"), REJECTED_QUERIES)
def test_QueryRenderer_render_query_rejects_what_FQL_reads_otherwise(
    sql, limitation, movies
):
    """A query whose FQL would read other rows raises the limitation it hits."""
    with pytest.raises(UnsupportedSql) as rejection:  # nothing is rendered
        fql_of(sql, movies.schema())  # parses, then renders

    assert rejection.value.limitation is limitation  # the cataloged reason


@pytest.mark.parametrize("part, value", DATE_EXTRACTS + TIMESTAMP_EXTRACTS)
def test_QueryRenderer_render_expression_EXTRACT_computes_what_duckdb_extracts(
    part, value
):
    """Each rendered part agrees with DuckDB on dates and timestamps."""
    literal = Literal(value)  # the date or timestamp to extract from
    extract = ExtractExpression(part, literal)  # EXTRACT(part FROM value)

    rendered = evaluate_in_sandbox(extract)  # FQL's value
    expected = duckdb_value(f"SELECT EXTRACT({part.name} FROM ?)", value)  # SQL's

    assert rendered == expected  # equal value


@pytest.mark.parametrize("unit", list(IntervalUnit), ids=lambda unit: unit.name)
def test_QueryRenderer_render_expression_INTERVAL_shifts_a_timestamp_as_duckdb_does(
    unit,
):
    """`count` units shift a timestamp to where DuckDB's INTERVAL does."""
    start = datetime(1996, 2, 29, 10, 20, 30, 500000)  # a leap day, mid-second
    interval = IntervalExpression(unit, 2)  # two units
    shift = BinaryExpression("+", Literal(start), interval)  # start + 2 units

    rendered = evaluate_in_sandbox(shift)  # FQL's shifted timestamp
    expected = duckdb_value(f"SELECT ? + INTERVAL 2 {unit.name}", start)  # SQL's

    assert rendered == expected  # the same moment


def test_QueryRenderer_render_expression_INTERVAL_shifts_by_fractional_seconds_as_duckdb_does():
    """A fraction of a second shifts to the microsecond DuckDB shifts to."""
    start = datetime(1996, 2, 29, 23, 59, 59, 750000)  # a quarter second before March
    seconds = IntervalExpression(IntervalUnit.SECOND, Decimal("1.5"))  # 1.5 s
    shift = BinaryExpression("+", Literal(start), seconds)  # start + 1.5 s

    rendered = evaluate_in_sandbox(shift)  # FQL's shifted timestamp
    expected = duckdb_value("SELECT ? + INTERVAL '1.5' SECOND", start)  # SQL's

    assert rendered == expected  # the same moment


def test_QueryRenderer_render_query_forgets_the_enclosing_binding_afterwards():
    """An enclosing binding is forgotten once its subquery is rendered."""
    query = parse(CORRELATED_EXISTS)  # a correlated EXISTS
    subquery = query.condition.subquery  # the EXISTS subquery
    renderer = QueryRenderer(Config())  # one renderer, reused
    base = ValueBase("i1", False)  # the subquery's own binding only
    renderer.render_query(query)  # binds the enclosing tuple while it renders

    with pytest.raises(
        ValueError, match="outside the query that encloses it"
    ):  # a kept binding would let t.title render
        renderer.render_expression(subquery.condition, subquery, base, False)  # t.title


def test_QueryRenderer_render_query_computes_each_literal_of_another_type():
    """Equal literals of other types are separate outputs, not copies of the first."""
    query = parse("SELECT 1 AS one, TRUE AS yes, 1e0 AS x FROM title AS t")  # 1 == True

    fql = QueryRenderer(Config()).render_query(query)  # default style

    assert "lambda tf: True" in fql  # yes computes TRUE
    assert "lambda tf: 1.0" in fql  # x computes the float
    assert "tf.one" not in fql  # neither copies the column `one`


def test_QueryRenderer_render_query_twice_gives_the_same_fql():
    """A reused renderer renders a correlated subquery the same way again."""
    query = parse(CORRELATED_EXISTS_IN_AGGREGATE)  # EXISTS inside SUM(CASE ...)
    renderer = QueryRenderer(Config())  # one renderer, reused

    first = renderer.render_query(query)  # first render
    second = renderer.render_query(query)  # second render, same instance

    assert first == second  # identical output


FILTERED = "SELECT t.title FROM title t WHERE t.production_year > 1990"
GROUPED_RANKED = (
    "SELECT t.production_year, COUNT(t.id) AS c FROM title t WHERE t.id > 1 "
    "GROUP BY t.production_year ORDER BY t.production_year LIMIT 2"
)
MULTI_ROOT_JOIN = (
    "SELECT t.title, at.id FROM title t, aka_title at "
    "WHERE t.production_year = at.production_year AND t.id > 3"
)


@pytest.mark.parametrize(
    ("sql", "config", "expected"),
    [
        pytest.param(
            FILTERED,
            Config(),
            "project(filter_values(dbf.title, Gt('production_year', 1990)),'title').result",
            id="filter-property",
        ),  # the filter is project's input, so only project's result is taken
        pytest.param(
            FILTERED,
            Config(operator_result=OperatorResult.CALL),
            "project(filter_values(dbf.title, Gt('production_year', 1990)),'title')()",
            id="filter-call",
        ),  # the same in the call style
        pytest.param(
            GROUPED_RANKED,
            Config(),
            "project(subset(key_to_value(group_by_aggregate(filter_values(dbf.title, "
            "Gt('id', 1)),'production_year',c=Count('id')),'production_year'), "
            "ranking_key=lambda i: i.value.production_year, k=2),'production_year','c')"
            ".result",
            id="grouped-ranked-property",
        ),  # five nested operators, each a bare input of the next
        pytest.param(
            GROUPED_RANKED,
            Config(operator_result=OperatorResult.CALL),
            "project(subset(key_to_value(group_by_aggregate(filter_values(dbf.title, "
            "Gt('id', 1)),'production_year',c=Count('id')),'production_year'), "
            "ranking_key=lambda i: i.value.production_year, k=2),'production_year','c')"
            "()",
            id="grouped-ranked-call",
        ),  # the same in the call style
        pytest.param(
            MULTI_ROOT_JOIN,
            Config(),
            "project(filter_values(join(DBF({'t': filter_values(dbf.title, Gt('id', 3))"
            ".result,'at': dbf.aka_title})), Eq('at__production_year', "
            "Ref('t__production_year'))),'t.title','at.id').result",
            id="join",
        ),  # join is the filter's input; a DBF entry is no operator input
    ],
)
def test_QueryRenderer_render_query_takes_no_result_of_an_operator_input(
    sql, config, expected, movies
):
    """An operator resolves an operator input itself, so its result is not taken."""
    fql = fql_of(sql, movies.schema(), config)  # the rendered query

    assert fql == expected  # every inner operator stays a bare call


@pytest.mark.parametrize(
    ("sql", "taken"),
    [
        pytest.param(
            "SELECT t.title, t.title AS again FROM title t",
            "project(dbf.title,'title').result.add_computed_per_value(",
            id="method-receiver",
        ),  # an operator has no add_computed_per_value method
        pytest.param(
            "SELECT t.title FROM title t WHERE EXISTS (SELECT * FROM aka_title at "
            "WHERE at.production_year = t.production_year)",
            "tf.production_year))).result)",
            id="exists",
        ),  # an operator is always true, its result is true only when not empty
        pytest.param(
            "SELECT t.title FROM title t WHERE t.production_year IN "
            "(SELECT at.production_year FROM aka_title at WHERE at.id > 3)",
            "for x in filter_values(dbf.aka_title, Gt('id', 3)).result]",
            id="in-subquery",
        ),  # an operator cannot be iterated
        pytest.param(
            "SELECT t.title FROM title t WHERE t.id = (SELECT MIN(t2.id) FROM title t2)",
            "aggregate(dbf.title,_col_0=Min('id')).result._col_0",
            id="scalar-subquery",
        ),  # an operator has no aggregate attribute
        pytest.param(
            MULTI_ROOT_JOIN,
            "'t': filter_values(dbf.title, Gt('id', 3)).result,",
            id="dbf-entry",
        ),  # join reads each DBF entry as a relation, never as an operator
        pytest.param(
            "SELECT t.title FROM title t",
            "project(dbf.title,'title').result",
            id="query-result",
        ),  # the query evaluates to its rows, not to an operator
    ],
)
def test_QueryRenderer_render_query_takes_the_result_where_a_value_is_read(
    sql, taken, movies
):
    """An operator call that is not an operator input has its result taken."""
    fql = fql_of(sql, movies.schema())  # the rendered query, in the default style

    assert taken in fql  # the result call where the value is read


@pytest.mark.parametrize(
    ("sql", "config", "expected"),
    [
        pytest.param(
            "SELECT t.title AS name, t.id FROM title AS t",
            Config(),
            "project(dbf.title,name='title',id='id').result",
            id="named-before-unnamed",
        ),  # one output needs a keyword, so each is one, in SELECT order
        pytest.param(
            "SELECT akt.title AS a, t.title FROM aka_title AS akt, title AS t "
            "WHERE akt.movie_id = t.id",
            Config(),
            "project(filter_values(dbf.aka_title, Exists('movie_id')),"
            "a='title',title='movie_id.title').result",
            id="path",
        ),  # `title` alone would be stored under `title`, as the path already is
        pytest.param(
            'SELECT t.title AS "movie title", t.id AS key FROM title AS t',
            Config(),
            "project(dbf.title,**{'movie title': 'title'},key='id').result",
            id="no-python-name",
        ),  # a name that is no Python name goes into a mapping, at its place
        pytest.param(
            "SELECT t.title AS name FROM title AS t",
            Config.from_settings(
                {"call_chaining": "METHOD", "operator_naming": "SYMBOLS"}
            ),
            "dbf.title.π(name='title')",
            id="method",
        ),  # the method form takes the same keyword, and no rename follows
    ],
)
def test_QueryRenderer_render_query_names_an_output_with_a_keyword_of_project(
    sql, config, expected, movies
):
    """An output whose name is not its path's last segment is a keyword of `project`."""
    fql = fql_of(sql, movies.schema(), config)  # the rendered query

    assert fql == expected  # one projection, no rename


@pytest.mark.parametrize("config", CONFIGS)
@pytest.mark.parametrize("sql", MOVIES_QUERIES)
def test_QueryRenderer_render_query_reads_the_rows_duckdb_reads_on_movies(
    sql, config, movies
):
    """Each query reads the same rows in FQL as in DuckDB, in every style."""
    check_fql_reads_as_sql(sql, movies, config)  # raises on other rows


@pytest.mark.parametrize("config", CONFIGS)
@pytest.mark.parametrize("sql", GROUPED_LINK_QUERIES)
def test_QueryRenderer_render_query_reads_foreign_keys_as_the_groups_hold_them(
    sql, config, links
):
    """After grouping, a grouped foreign key is read by its key value, and a computed key over foreign keys as that key."""
    check_fql_reads_as_sql(sql, links, config)  # raises on other rows or another order


@pytest.mark.parametrize("config", CONFIGS)
@pytest.mark.parametrize("sql", SPECIAL_NAMES_QUERIES)
def test_QueryRenderer_render_query_reads_the_rows_duckdb_reads_on_special_names(
    sql, config, special_names
):
    """Names that need quotes or escapes read the same rows, in every style."""
    check_fql_reads_as_sql(sql, special_names, config)  # raises on other rows


def parse(sql: str) -> Query:
    """`sql` parsed over the test schema."""
    return query_from_sql(sql, SCHEMA)  # the parsed query over the test schema


def evaluate_in_sandbox(expression: Expression) -> object:
    """`expression` rendered, then evaluated with the FQL runtime only."""
    base = ValueBase("", True)  # no tuple to read from
    renderer = QueryRenderer(Config())  # the default style
    rendered = renderer.render_expression(
        expression, None, base, False
    )  # FQL source text
    return eval(
        rendered, {"__builtins__": {}, **FQL_RUNTIME}
    )  # only the runtime names resolve


def duckdb_value(sql: str, value: object) -> object:
    """The value DuckDB computes for `sql` with `value` as its one parameter."""
    with duckdb.connect() as connection:  # a fresh in-memory database, closed after use
        return connection.execute(sql, [value]).fetchone()[
            0
        ]  # the single cell DuckDB computes
