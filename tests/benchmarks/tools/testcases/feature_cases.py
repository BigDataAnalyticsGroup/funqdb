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

"""The SQL feature case catalog: the queries of each SQL feature, grouped by
section. Most cases run on `movies`; `tpch`, `special_names` and `events` cases
have data too, while `no_tables` and `join_graph` cases carry none and are
checked up to rendering only, as is a `render_only` case on a dataset with data.
A comment above a case says why its expectation is as it is, where that
surprises. See `Case` for what `reaches`, `expected_fql` and
`expected_limitation` promise."""

from benchmarks.tools.limitations import Limitation
from benchmarks.tools.pipeline.stages import Stage
from benchmarks.tools.render.config import (
    AttributeAccess,
    CallChaining,
    Config,
    OperatorNaming,
    OperatorResult,
    PredicateForm,
)
from tests.benchmarks.tools.testcases.case import Case

FEATURE_CASES: list[Case] = [
    # ------------------------------------------------------------------ #
    # SELECT
    # ------------------------------------------------------------------ #
    # each foreign key reads as the key `id` of its target, stored under the column's name
    Case(
        "select.star",
        "SELECT * FROM title",
        expected_fql="project(dbf.title, id='id', title='title', imdb_index='imdb_index', kind_id='kind_id.id', production_year='production_year', imdb_id='imdb_id', phonetic_code='phonetic_code', episode_of_id='episode_of_id.id', season_nr='season_nr', episode_nr='episode_nr', series_years='series_years', md5sum='md5sum').result",
    ),
    Case(
        "select.star_qualified",
        "SELECT title.* FROM title",
        expected_fql="project(dbf.title, id='id', title='title', imdb_index='imdb_index', kind_id='kind_id.id', production_year='production_year', imdb_id='imdb_id', phonetic_code='phonetic_code', episode_of_id='episode_of_id.id', season_nr='season_nr', episode_nr='episode_nr', series_years='series_years', md5sum='md5sum').result",
    ),
    Case(
        "select.implicit",
        "FROM title",
        expected_fql="project(dbf.title, id='id', title='title', imdb_index='imdb_index', kind_id='kind_id.id', production_year='production_year', imdb_id='imdb_id', phonetic_code='phonetic_code', episode_of_id='episode_of_id.id', season_nr='season_nr', episode_nr='episode_nr', series_years='series_years', md5sum='md5sum').result",
    ),
    Case(
        "select.star_without_schema",
        "SELECT * FROM orders",
        reaches=Stage.RENDER,
        expected_fql="dbf.orders",  # the star survives as the relation itself
        dataset="no_tables",
    ),
    Case(
        "select.star_with_expression_without_schema",
        "SELECT *, o.id AS again FROM orders AS o",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.WILDCARD_WITH_EXPRESSIONS,
        dataset="no_tables",
    ),
    Case(
        "select.distinct.star_without_schema",
        "SELECT DISTINCT * FROM orders",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.WILDCARD_WITH_EXPRESSIONS,
        dataset="no_tables",
    ),
    Case(
        "select.star_exclude",
        "SELECT * EXCLUDE (phonetic_code) FROM keyword",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "select.star_exclude_without_schema",
        "SELECT * EXCLUDE (id) FROM employees",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
        dataset="no_tables",
    ),
    Case(
        "select.column",
        "SELECT t.title FROM title t",
        expected_fql="project(dbf.title, 'title').result",
    ),
    Case(
        "select.columns",
        "SELECT t.title, t.production_year FROM title t",
        expected_fql="project(dbf.title, 'title', 'production_year').result",
    ),
    Case(
        "select.unqualified_column",
        "SELECT title FROM title",
        expected_fql="project(dbf.title, 'title').result",
    ),
    Case(
        "select.alias",
        "SELECT t.title AS movie FROM title t",
        expected_fql="project(dbf.title, movie='title').result",
    ),
    Case(
        "select.aliases",
        "SELECT t.title AS movie, t.production_year AS yr FROM title t",
        expected_fql="project(dbf.title, movie='title', yr='production_year').result",
    ),
    Case(
        "select.distinct.two_keys_with_one_path",
        "SELECT DISTINCT at.movie_id AS a, t.id AS b FROM aka_title AS at, title AS t "
        "WHERE at.movie_id = t.id",
        reaches=Stage.PARSE_IR,
        expected_limitation=Limitation.ATTRIBUTE_NAME_COLLISION,
    ),
    Case(
        "select.swapped_aliases",
        "SELECT t.id AS title, t.title AS id FROM title AS t",
        expected_fql="project(dbf.title, title='id', id='title').result",
    ),
    Case(
        "select.alias_python_keyword",
        "SELECT t.title AS class FROM title AS t",
        expected_fql="project(dbf.title, **{'class': 'title'}).result",
    ),
    Case(
        "select.two_foreign_keys",
        "SELECT mc.movie_id, mc.company_id FROM movie_companies AS mc",
        expected_fql="project(dbf.movie_companies, movie_id='movie_id.id', company_id='company_id.id').result",
    ),
    Case(
        "select.key_beside_foreign_key",
        "SELECT mc.id, mc.movie_id FROM movie_companies AS mc",
        expected_fql="project(dbf.movie_companies, id='id', movie_id='movie_id.id').result",
    ),
    Case(
        "select.alias_same_as_column",
        "SELECT t.title AS title FROM title t",
        expected_fql="project(dbf.title, 'title').result",
    ),
    Case(
        "select.expr.source_retained",
        "SELECT t.production_year, t.production_year + 1 AS yr FROM title t",
        expected_fql="project(dbf.title.add_computed_per_value('yr', lambda tf: tf.production_year + 1), 'production_year', 'yr').result",
    ),
    Case(
        "select.expr.two_columns",
        "SELECT t.production_year, t.id, t.production_year + t.id AS s FROM title t",
        expected_fql="project(dbf.title.add_computed_per_value('s', lambda tf: tf.production_year + tf.id), 'production_year', 'id', 's').result",
    ),
    Case(
        "select.expr.source_dropped",
        "SELECT t.production_year + 1 AS yr FROM title t",
        reaches=Stage.RENDER,
        expected_fql="project(dbf.title.add_computed_per_value('yr', lambda tf: tf.production_year + 1), 'yr').result",
        expected_limitation=Limitation.PROJECT_DROPS_COMPUTED_SOURCE,
    ),
    # no code raises this limitation: project() stores movie_id under `id`, so `n` is
    # computed from the movie id
    Case(
        "select.expr.source_renamed",
        "SELECT mc.movie_id AS id, mc.id AS mid, mc.id * 2 AS n FROM movie_companies AS mc",
        reaches=Stage.EXECUTE,
        expected_fql="project(dbf.movie_companies.add_computed_per_value('n', lambda tf: tf.id * 2), id='movie_id.id', mid='id', n='n').result",
        expected_limitation=Limitation.PROJECT_DROPS_COMPUTED_SOURCE,
    ),
    Case(
        "select.expr.source_dropped_through_join",
        "SELECT at.title AS a, t.title AS b, t.production_year - at.production_year AS d "
        "FROM aka_title AS at, title AS t WHERE at.movie_id = t.id",
        reaches=Stage.RENDER,
        expected_fql="project(filter_values(dbf.aka_title, Exists('movie_id')).result.add_computed_per_value('d', lambda tf: tf.movie_id.production_year - tf.production_year), a='title', b='movie_id.title', d='d').result",
        expected_limitation=Limitation.PROJECT_DROPS_COMPUTED_SOURCE,
    ),
    Case(
        "select.expr.bare",
        "SELECT t.production_year + 10 FROM title t",
        reaches=Stage.RENDER,
        expected_fql="project(dbf.title.add_computed_per_value('_col_0', lambda tf: tf.production_year + 10), '_col_0').result",
        expected_limitation=Limitation.PROJECT_DROPS_COMPUTED_SOURCE,
    ),
    Case(
        "select.expr.without_sql_schema",
        "SELECT yob + 10, yob / 2 as halved FROM test_table",
        reaches=Stage.RENDER,
        expected_fql="project(dbf.test_table.add_computed_per_value('_col_0', lambda tf: tf.yob + 10).add_computed_per_value('halved', lambda tf: tf.yob / 2), '_col_0', 'halved').result",
        dataset="no_tables",
    ),
    Case(
        "select.expr.alias_of_stored_column",
        "SELECT t.production_year + 1 AS title FROM title AS t",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.COMPUTED_ALIAS_SHADOWS_COLUMN,
    ),
    Case(
        "select.expr.alias_of_a_join_alias",
        "SELECT t.production_year + 1 AS mk FROM title AS t, movie_keyword AS mk, "
        "movie_companies AS mc WHERE mk.movie_id = t.id AND mc.movie_id = t.id",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.COMPUTED_ALIAS_SHADOWS_COLUMN,
    ),
    # the alias 'note' is a column of mc, and join rows are read-only
    Case(
        "select.expr.alias_of_a_column_of_a_join_member",
        "SELECT t.production_year + 1 AS note FROM title AS t, movie_keyword AS mk, "
        "movie_companies AS mc WHERE mk.movie_id = t.id AND mc.movie_id = t.id",
        reaches=Stage.RENDER,
        expected_fql="project(join(DBF({'t': dbf.title, 'mk': dbf.movie_keyword, 'mc': dbf.movie_companies})).result.add_computed_per_value('note', lambda tf: tf.mk.movie_id.production_year + 1), 'note').result",
        expected_limitation=Limitation.JOIN_ROWS_READ_ONLY,
    ),
    Case(
        "select.expr.foreign_key_arithmetic",
        "SELECT mc.company_id + 1 AS c FROM movie_companies AS mc",
        expected_fql="project(dbf.movie_companies.add_computed_per_value('c', lambda tf: tf.company_id.id + 1), 'c').result",
        reaches=Stage.RENDER,
        expected_limitation=Limitation.PROJECT_DROPS_COMPUTED_SOURCE,
    ),
    Case(
        "select.expr.foreign_key_negated",
        "SELECT -mc.company_id AS c FROM movie_companies AS mc",
        expected_fql="project(dbf.movie_companies.add_computed_per_value('c', lambda tf: -tf.company_id.id), 'c').result",
        reaches=Stage.RENDER,
        expected_limitation=Limitation.PROJECT_DROPS_COMPUTED_SOURCE,
    ),
    Case(
        "select.is_null_as_value",
        "SELECT mc.id, mc.note, mc.note IS NULL AS n FROM movie_companies AS mc",
        expected_fql="project(dbf.movie_companies.add_computed_per_value('n', lambda tf: 'note' not in tf), 'id', 'note', 'n').result",
    ),
    Case(
        "select.is_not_null_as_value",
        "SELECT mc.id, mc.note, mc.note IS NOT NULL AS n FROM movie_companies AS mc",
        expected_fql="project(dbf.movie_companies.add_computed_per_value('n', lambda tf: 'note' in tf), 'id', 'note', 'n').result",
    ),
    Case(
        "select.distinct",
        "SELECT DISTINCT t.production_year FROM title t",
        expected_fql="project(key_to_value(group_by_aggregate(dbf.title, 'production_year'), 'production_year'), 'production_year').result",
    ),
    Case(
        "select.distinct.ordered_limited",
        "SELECT DISTINCT t.production_year AS y FROM title t "
        "WHERE t.production_year < 2017 ORDER BY y DESC LIMIT 3",
        expected_fql="project(subset(key_to_value(group_by_aggregate(filter_values(dbf.title, Lt('production_year', 2017)), 'production_year'), 'production_year'), ranking_key=lambda i: i.value.production_year, reverse=True, k=3), y='production_year').result",
    ),
    Case(
        "select.distinct.expression",
        "SELECT DISTINCT t.production_year, t.production_year + 1 AS nxt FROM title t",
        expected_fql="project(key_to_value(group_by_aggregate(dbf.title.add_computed_per_value('nxt', lambda tf: tf.production_year + 1), 'production_year', 'nxt'), ('production_year', 'nxt')), 'production_year', 'nxt').result",
    ),
    Case(
        "select.distinct.joined",
        "SELECT DISTINCT kt.kind FROM title t JOIN kind_type kt ON t.kind_id = kt.id",
        expected_fql="project(key_to_value(group_by_aggregate(filter_values(dbf.title, Exists('kind_id')), 'kind_id__kind'), 'kind_id_kind'), kind='kind_id_kind').result",
    ),
    Case(
        "select.distinct.grouped",
        "SELECT DISTINCT COUNT(*) AS n FROM title t GROUP BY t.production_year",
        expected_fql="project(key_to_value(group_by_aggregate(key_to_value(group_by_aggregate(dbf.title, 'production_year', n=Count()), 'production_year'), 'n'), 'n'), 'n').result",
    ),
    Case(
        "select.distinct.grouped_ordered",
        "SELECT DISTINCT COUNT(*) AS n FROM title t GROUP BY t.production_year "
        "ORDER BY n",
        expected_fql="project(rank_by(key_to_value(group_by_aggregate(key_to_value(group_by_aggregate(dbf.title, 'production_year', n=Count()), 'production_year'), 'n'), 'n'), ranking_key=lambda i: i.value.n), 'n').result",
    ),
    # DISTINCT cannot change the rows: the group key is selected
    Case(
        "select.distinct.grouped_joined_key",
        "SELECT DISTINCT kt.kind AS k, COUNT(*) AS c FROM title t "
        "JOIN kind_type kt ON t.kind_id = kt.id GROUP BY kt.kind",
        expected_fql="project(key_to_value(group_by_aggregate(key_to_value(group_by_aggregate(filter_values(dbf.title, Exists('kind_id')), 'kind_id__kind', c=Count()), 'kind_id_kind'), 'kind_id_kind', 'c'), ('kind_id_kind', 'c')), k='kind_id_kind', c='c').result",
    ),
    # DISTINCT cannot change the rows: an ungrouped aggregate gives one row
    Case(
        "select.distinct.aggregate",
        "SELECT DISTINCT COUNT(*) AS n FROM title t",
        expected_fql="aggregate(dbf.title, n=Count()).result",
    ),
    Case(
        "select.distinct.repeated_column",
        "SELECT DISTINCT t.production_year AS a, t.production_year AS b FROM title t",
        expected_fql="project(key_to_value(group_by_aggregate(dbf.title, 'production_year'), 'production_year'), a='production_year').result.add_computed_per_value('b', lambda tf: tf.a)",
    ),
    Case(
        "select.distinct.grouped_having_ordered_limited",
        "SELECT DISTINCT COUNT(*) AS n FROM title t GROUP BY t.production_year "
        "HAVING COUNT(*) <> 2 ORDER BY n LIMIT 2",
        expected_fql="project(subset(key_to_value(group_by_aggregate(filter_values(key_to_value(group_by_aggregate(dbf.title, 'production_year', n=Count()), 'production_year'), Not(Eq('n', 2))), 'n'), 'n'), ranking_key=lambda i: i.value.n, k=2), 'n').result",
    ),
    # SQL-92 lets a DISTINCT query sort only by its outputs
    Case(
        "select.distinct.ordered_by_unselected",
        "SELECT DISTINCT t.production_year FROM title t ORDER BY t.title",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "select.distinct.cte",
        "WITH y AS (SELECT DISTINCT t.production_year FROM title t) "
        "SELECT y.production_year FROM y",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.CTE_NOT_INLINABLE,
    ),
    # DISTINCT cannot change the rows: IN reads its subquery as a set
    Case(
        "select.distinct.in_subquery",
        "SELECT t.title FROM title t WHERE t.production_year IN "
        "(SELECT DISTINCT t2.production_year FROM title t2 WHERE t2.id > 3)",
        expected_fql="project(filter_values(dbf.title, lambda tf: 'production_year' in tf and tf.production_year in [x.value.production_year for x in key_to_value(group_by_aggregate(filter_values(dbf.title, Gt('id', 3)), 'production_year'), 'production_year').result]), 'title').result",
    ),
    # DISTINCT cannot change the rows: EXISTS reads only if a row exists
    Case(
        "select.distinct.exists_correlated",
        "SELECT t.title FROM title t WHERE EXISTS (SELECT DISTINCT t.title "
        "FROM title t2 WHERE t2.production_year = t.production_year "
        "AND t2.id <> t.id)",
        expected_fql="project(filter_values(dbf.title, lambda tf: filter_values(filter_values(dbf.title, lambda tf1: 'id' not in tf or 'id' not in tf1 or tf.id != tf1.id), lambda tf1: 'production_year' in tf and 'production_year' in tf1 and (tf.production_year == tf1.production_year)).result), 'title').result",
    ),
    Case(
        "select.distinct.foreign_key",
        "SELECT DISTINCT t.kind_id FROM title t",
        expected_fql="project(key_to_value(group_by_aggregate(dbf.title, 'kind_id__id'), 'kind_id_id'), kind_id='kind_id_id').result",
    ),
    Case(
        "select.subquery",
        "SELECT t.title, (SELECT MAX(t2.production_year) FROM title t2) AS m "
        "FROM title t",
        reaches=Stage.RENDER,
        expected_fql="project(dbf.title.add_computed_per_value('m', lambda tf: aggregate(dbf.title, _col_0=Max('production_year')).result._col_0), 'title', 'm').result",
        expected_limitation=Limitation.SELECT_SUBQUERY_RECURSION,
        render_only=True,
    ),
    Case(
        "select.literal_of_each_type",
        "SELECT 2 AS i, 1.5 AS d, 2.5e0 AS f, TRUE AS b FROM title AS t",
        expected_fql="project(dbf.title.add_computed_per_value('i', lambda tf: 2).add_computed_per_value('d', lambda tf: Decimal('1.5')).add_computed_per_value('f', lambda tf: 2.5).add_computed_per_value('b', lambda tf: True), 'i', 'd', 'f', 'b').result",
    ),
    Case(
        "select.equal_literals_of_other_types",
        "SELECT 1 AS one, TRUE AS yes, 1e0 AS x FROM title AS t",
        expected_fql="project(dbf.title.add_computed_per_value('one', lambda tf: 1).add_computed_per_value('yes', lambda tf: True).add_computed_per_value('x', lambda tf: 1.0), 'one', 'yes', 'x').result",
    ),
    Case(
        "select.no_from",
        "SELECT 1 AS one",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
        dataset="no_tables",
    ),
    Case(
        "select.same_output_name_two_paths",
        "SELECT kt.kind, cct.kind FROM title t JOIN kind_type kt ON t.kind_id = kt.id "
        "JOIN complete_cast cc ON cc.movie_id = t.id "
        "JOIN comp_cast_type cct ON cc.subject_id = cct.id",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.DUPLICATE_OUTPUT_NAME,
    ),
    Case(
        "select.duplicate_column",
        "SELECT t.title, t.title FROM title t",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.DUPLICATE_OUTPUT_NAME,
    ),
    Case(
        "select.duplicate_aggregate_alias",
        "SELECT COUNT(*) AS n, MAX(t.id) AS n FROM title t",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.DUPLICATE_OUTPUT_NAME,
    ),
    Case(
        "select.repeated_aggregate",
        "SELECT COUNT(*) AS a, COUNT(*) AS b FROM title t",
        expected_fql="aggregate(dbf.title, a=Count()).result.add_computed('b', lambda tf: tf.a)",
    ),
    Case(
        "select.repeated_column",
        "SELECT t.title AS a, t.title AS b FROM title t",
        expected_fql="project(dbf.title, a='title').result.add_computed_per_value('b', lambda tf: tf.a)",
    ),
    Case(
        "select.repeated_column_ordered",
        "SELECT t.title AS a, t.title AS b FROM title t ORDER BY b",
        expected_fql="project(rank_by(dbf.title, ranking_key=lambda i: i.value.title), a='title').result.add_computed_per_value('b', lambda tf: tf.a)",
    ),
    Case(
        "select.repeated_column_three_times",
        "SELECT t.id AS a, t.id AS b, t.id AS c FROM title t",
        expected_fql="project(dbf.title, a='id').result.add_computed_per_value('b', lambda tf: tf.a).add_computed_per_value('c', lambda tf: tf.a)",
    ),
    Case(
        "select.repeated_expression",
        "SELECT t.id + 1 AS a, t.id + 1 AS b FROM title t",
        reaches=Stage.RENDER,
        expected_fql="project(dbf.title.add_computed_per_value('a', lambda tf: tf.id + 1), 'a').result.add_computed_per_value('b', lambda tf: tf.a)",
        expected_limitation=Limitation.PROJECT_DROPS_COMPUTED_SOURCE,
    ),
    Case(
        "select.repeated_group_key_and_aggregate",
        "SELECT t.production_year AS a, t.production_year AS b, COUNT(*) AS n, "
        "COUNT(*) AS m FROM title t GROUP BY t.production_year",
        expected_fql="project(key_to_value(group_by_aggregate(dbf.title, 'production_year', n=Count()), 'production_year'), a='production_year', n='n').result.add_computed_per_value('b', lambda tf: tf.a).add_computed_per_value('m', lambda tf: tf.n)",
    ),
    Case(
        "select.aggregate_named_before_selected",
        "SELECT COUNT(*) + 1 AS c, COUNT(*) AS n FROM title AS t",
        expected_fql="aggregate(dbf.title, n=Count()).result.add_computed('c', lambda tf: tf.n + 1)",
    ),
    Case(
        "select.group_key_named_before_selected",
        "SELECT MAX(t.production_year + 1) AS m, t.production_year + 1 AS n "
        "FROM title t GROUP BY t.production_year + 1",
        expected_fql="project(key_to_value(group_by_aggregate(dbf.title.add_computed_per_value('_computed_0', lambda tf: tf.production_year + 1), '_computed_0', m=Max('_computed_0')), '_computed_0'), m='m', n='_computed_0').result",
    ),
    Case(
        "select.repeated_column_path_separator_name",
        'SELECT t.title AS a, t.title AS "b__c" FROM title t',
        reaches=Stage.PARSE_IR,
        expected_limitation=Limitation.PATH_SEPARATOR_NAME,
    ),
    Case(
        "select.same_column_name_two_aliases",
        "SELECT t.id AS tid, mii.id AS mid FROM title AS t, movie_info_idx AS mii "
        "WHERE mii.movie_id = t.id",
        expected_fql="project(filter_values(dbf.movie_info_idx, Exists('movie_id')), tid='movie_id.id', mid='id').result",
    ),
    # no code raises this limitation: project() drops the source of the value, so each
    # row reads True
    Case(
        "select.foreign_key_is_null_as_value",
        "SELECT t.id, t.episode_of_id IS NULL AS e FROM title t",
        reaches=Stage.EXECUTE,
        expected_fql="project(dbf.title.add_computed_per_value('e', lambda tf: 'episode_of_id' not in tf), 'id', 'e').result",
        expected_limitation=Limitation.PROJECT_DROPS_COMPUTED_SOURCE,
    ),
    # no code raises this limitation: project() drops the source of the value, so each
    # row reads False
    Case(
        "select.foreign_key_is_not_null_as_value",
        "SELECT t.id, t.episode_of_id IS NOT NULL AS e FROM title t",
        reaches=Stage.EXECUTE,
        expected_fql="project(dbf.title.add_computed_per_value('e', lambda tf: 'episode_of_id' in tf), 'id', 'e').result",
        expected_limitation=Limitation.PROJECT_DROPS_COMPUTED_SOURCE,
    ),
    # no code raises this limitation: project() drops the source of the value, so each
    # row reads True
    Case(
        "select.is_null_as_value_source_dropped",
        "SELECT t.id, t.season_nr IS NULL AS e FROM title t",
        reaches=Stage.EXECUTE,
        expected_fql="project(dbf.title.add_computed_per_value('e', lambda tf: 'season_nr' not in tf), 'id', 'e').result",
        expected_limitation=Limitation.PROJECT_DROPS_COMPUTED_SOURCE,
    ),
    Case(
        "select.subquery_correlated",
        "SELECT t.id, t.production_year, (SELECT COUNT(*) FROM aka_title at "
        "WHERE at.production_year = t.production_year) AS n FROM title t",
        expected_fql="project(dbf.title.add_computed_per_value('n', lambda tf: aggregate(filter_values(dbf.aka_title, lambda tf1: 'production_year' in tf1 and 'production_year' in tf and (tf1.production_year == tf.production_year)), _col_0=Count()).result._col_0), 'id', 'production_year', 'n').result",
    ),
    # no code raises this limitation: project() drops the source of the value, so each
    # count is 0
    Case(
        "select.subquery_correlated_source_dropped",
        "SELECT t.id, (SELECT COUNT(*) FROM aka_title at "
        "WHERE at.production_year = t.production_year) AS n FROM title t",
        reaches=Stage.EXECUTE,
        expected_fql="project(dbf.title.add_computed_per_value('n', lambda tf: aggregate(filter_values(dbf.aka_title, lambda tf1: 'production_year' in tf1 and 'production_year' in tf and (tf1.production_year == tf.production_year)), _col_0=Count()).result._col_0), 'id', 'n').result",
        expected_limitation=Limitation.PROJECT_DROPS_COMPUTED_SOURCE,
    ),
    # no code raises this limitation: project() drops movie_id, which the value reads
    Case(
        "select.expr.through_reference",
        "SELECT mc.id, t.production_year, t.production_year + 1 AS y "
        "FROM movie_companies mc JOIN title t ON mc.movie_id = t.id",
        reaches=Stage.RENDER,
        expected_fql="project(filter_values(dbf.movie_companies, Exists('movie_id')).result.add_computed_per_value('y', lambda tf: tf.movie_id.production_year + 1), 'id', 'movie_id.production_year', 'y').result",
        expected_limitation=Limitation.PROJECT_DROPS_COMPUTED_SOURCE,
    ),
    Case(
        "select.schema_qualified_column",
        "SELECT main.title.id FROM title",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.SCHEMA_QUALIFIED_TABLE,
    ),
    Case(
        "select.octet_length_two_arguments",
        "SELECT OCTET_LENGTH(t.title, t.title) AS n FROM title t",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "select.expr.subtraction",
        "SELECT t.production_year, t.production_year - 2000 AS since FROM title t",
        expected_fql="project(dbf.title.add_computed_per_value('since', lambda tf: tf.production_year - 2000), 'production_year', 'since').result",
    ),
    Case(
        "select.expr.multiplication",
        "SELECT t.id, t.id * 3 AS tripled FROM title t",
        expected_fql="project(dbf.title.add_computed_per_value('tripled', lambda tf: tf.id * 3), 'id', 'tripled').result",
    ),
    Case(
        "select.expr.division_fraction",
        "SELECT t.production_year, t.production_year / 4.0E0 AS quarter FROM title t",
        expected_fql="project(dbf.title.add_computed_per_value('quarter', lambda tf: tf.production_year / 4.0), 'production_year', 'quarter').result",
    ),
    Case(
        "select.expr.unary_minus",
        "SELECT t.production_year, -t.production_year AS negated FROM title t",
        expected_fql="project(dbf.title.add_computed_per_value('negated', lambda tf: -tf.production_year), 'production_year', 'negated').result",
    ),
    Case(
        "select.expr.precedence_and_parentheses",
        "SELECT t.id, (t.id + 1) * 2 AS v FROM title t",
        expected_fql="project(dbf.title.add_computed_per_value('v', lambda tf: (tf.id + 1) * 2), 'id', 'v').result",
    ),
    Case(
        "select.comment_line",
        "SELECT t.title -- the title\nFROM title t -- WHERE t.production_year > 2010\n",
        expected_fql="project(dbf.title, 'title').result",
    ),
    Case(
        "select.comment_block",
        "SELECT /* all titles */ t.title FROM title t /* "
        "WHERE t.production_year > 2010 */",
        expected_fql="project(dbf.title, 'title').result",
    ),
    # the rows cannot show the quotes; the case checks that the SQL parses
    Case(
        "select.quoted_identifier_without_need",
        'SELECT t."title" FROM title t WHERE t."production_year" > 2010',
        expected_fql="project(filter_values(dbf.title, Gt('production_year', 2010)), 'title').result",
    ),
    # the rows cannot show the spelling; the case checks that the SQL parses
    Case(
        "select.mixed_case_keywords",
        "Select t.id, t.title From title t Where t.production_year > 2010 And t.id < "
        "15 Order By t.id",
        expected_fql="project(rank_by(filter_values(dbf.title, And(Lt('id', 15), Gt('production_year', 2010))), ranking_key=lambda i: i.value.id), 'id', 'title').result",
    ),
    # the rows cannot show the spelling; the case checks that the SQL parses
    Case(
        "select.upper_case_unquoted_names",
        "SELECT T.TITLE FROM TITLE T WHERE T.PRODUCTION_YEAR > 2010",
        expected_fql="project(filter_values(dbf.title, Gt('production_year', 2010)), 'title').result",
    ),
    Case(
        "select.bag_duplicates",
        "SELECT t.production_year FROM title t WHERE t.production_year = 2003",
        expected_fql="project(filter_values(dbf.title, Eq('production_year', 2003)), 'production_year').result",
    ),
    Case(
        "select.bag_duplicates_after_join",
        "SELECT kt.kind FROM title t JOIN kind_type kt ON t.kind_id = kt.id "
        "WHERE t.production_year > 2015",
        expected_fql="project(filter_values(dbf.title, And(Exists('kind_id'), Gt('production_year', 2015))), 'kind_id.kind').result",
    ),
    # ------------------------------------------------------------------ #
    # Aggregation
    # ------------------------------------------------------------------ #
    Case(
        "agg.count_star",
        "SELECT COUNT(*) FROM title",
        expected_fql="aggregate(dbf.title, _col_0=Count()).result",
    ),
    Case(
        "agg.count_column",
        "SELECT COUNT(t.season_nr) FROM title t",
        expected_fql="aggregate(dbf.title, _col_0=Count('season_nr')).result",
    ),
    Case(
        "agg.sum",
        "SELECT SUM(t.production_year) FROM title t",
        expected_fql="aggregate(dbf.title, _col_0=Sum('production_year')).result",
    ),
    Case(
        "agg.sum_decimal",
        "SELECT SUM(l.l_quantity) AS q FROM lineitem AS l",
        expected_fql="aggregate(dbf.lineitem, q=Sum('l_quantity')).result",
        dataset="tpch",
    ),
    Case(
        "agg.min_max",
        "SELECT MIN(t.production_year), MAX(t.production_year) FROM title t",
        expected_fql="aggregate(dbf.title, _col_0=Min('production_year'), _col_1=Max('production_year')).result",
    ),
    Case(
        "agg.avg",
        "SELECT AVG(t.production_year) FROM title t",
        expected_fql="aggregate(dbf.title, _col_0=Avg('production_year')).result",
    ),
    Case(
        "agg.named_self",
        "SELECT COUNT(*) AS self FROM title AS t",
        reaches=Stage.PARSE_IR,
        expected_limitation=Limitation.OPERATOR_PARAMETER_NAME,
    ),
    Case(
        "agg.multiple",
        "SELECT COUNT(t.id), MIN(t.production_year), MAX(t.production_year) "
        "FROM title t",
        expected_fql="aggregate(dbf.title, _col_0=Count('id'), _col_1=Min('production_year'), _col_2=Max('production_year')).result",
    ),
    Case(
        "agg.alias",
        "SELECT COUNT(t.id) AS cnt FROM title t",
        expected_fql="aggregate(dbf.title, cnt=Count('id')).result",
    ),
    Case(
        "agg.over_joined",
        "SELECT MAX(kt.kind) FROM title t JOIN kind_type kt ON t.kind_id = kt.id",
        expected_fql="aggregate(filter_values(dbf.title, Exists('kind_id')), _col_0=Max('kind_id__kind')).result",
    ),
    Case(
        "agg.of_expression",
        "SELECT SUM(t.production_year + t.id) AS s FROM title t",
        expected_fql="aggregate(dbf.title.add_computed_per_value('_computed_0', lambda tf: tf.production_year + tf.id), s=Sum('_computed_0')).result",
    ),
    Case(
        "agg.with_filter",
        "SELECT COUNT(ci.id) FROM cast_info ci JOIN title t ON ci.movie_id = t.id "
        "WHERE t.title = 'The Matrix'",
        expected_fql="aggregate(filter_values(dbf.cast_info, Eq('movie_id__title', 'The Matrix')), _col_0=Count('id')).result",
    ),
    Case(
        "agg.expression_of_aggregates",
        "SELECT COUNT(t.id) + MAX(t.production_year) AS x FROM title t",
        expected_fql="aggregate(dbf.title, _aggregate_0=Count('id'), _aggregate_1=Max('production_year')).result.add_computed('x', lambda tf: tf._aggregate_0 + tf._aggregate_1).x",
    ),
    Case(
        "agg.expression_of_aggregates_of_expressions",
        "SELECT SUM(t.id + 1) + MAX(t.production_year) AS x FROM title t",
        expected_fql="aggregate(dbf.title.add_computed_per_value('_computed_0', lambda tf: tf.id + 1), _aggregate_0=Sum('_computed_0'), _aggregate_1=Max('production_year')).result.add_computed('x', lambda tf: tf._aggregate_0 + tf._aggregate_1).x",
    ),
    Case(
        "agg.count_distinct",
        "SELECT COUNT(DISTINCT t.production_year) AS n FROM title t",
        expected_fql="aggregate(dbf.title, n=AggregationFunction(lambda values: len(set(values)), 'production_year')).result",
    ),
    Case(
        "agg.count_distinct_grouped",
        "SELECT n.gender, COUNT(DISTINCT SUBSTRING(n.name, 1, 1)) AS d, COUNT(*) AS c "
        "FROM name n GROUP BY n.gender",
        expected_fql="project(key_to_value(group_by_aggregate(dbf.name.add_computed_per_value('_computed_0', lambda tf: tf.name[0:1]), 'gender', d=AggregationFunction(lambda values: len(set(values)), '_computed_0'), c=Count()), 'gender'), 'gender', 'd', 'c').result",
    ),
    Case(
        "agg.count_and_count_distinct_same_column",
        "SELECT COUNT(DISTINCT t.production_year) AS d, COUNT(t.production_year) AS c "
        "FROM title t",
        expected_fql="aggregate(dbf.title, d=AggregationFunction(lambda values: len(set(values)), 'production_year'), c=Count('production_year')).result",
    ),
    Case(
        "agg.sum_avg_min_max_distinct",
        "SELECT SUM(DISTINCT t.production_year) AS s, AVG(DISTINCT t.production_year) "
        "AS a, MIN(DISTINCT t.production_year) AS mi, MAX(DISTINCT t.production_year) "
        "AS ma FROM title t",
        expected_fql="aggregate(dbf.title, s=AggregationFunction(lambda values: sum(set(values)), 'production_year'), a=AggregationFunction(lambda values: fmean(set(values)), 'production_year'), mi=AggregationFunction(lambda values: min(set(values)), 'production_year'), ma=AggregationFunction(lambda values: max(set(values)), 'production_year')).result",
    ),
    Case(
        "agg.count_distinct_joined",
        "SELECT COUNT(DISTINCT kt.kind) AS n FROM title t "
        "JOIN kind_type kt ON t.kind_id = kt.id",
        expected_fql="aggregate(filter_values(dbf.title, Exists('kind_id')), n=AggregationFunction(lambda values: len(set(values)), 'kind_id__kind')).result",
    ),
    Case(
        "agg.count_distinct_nullable_column",
        "SELECT COUNT(DISTINCT mc.note) AS n FROM movie_companies AS mc",
        expected_fql="aggregate(dbf.movie_companies, n=AggregationFunction(lambda values: len(set(values)), 'note')).result",
    ),
    Case(
        "agg.avg_distinct_empty",
        "SELECT AVG(DISTINCT t.production_year) AS m FROM title t WHERE t.id < 0",
        expected_fql="aggregate(filter_values(dbf.title, Lt('id', 0)), m=AggregationFunction(lambda values: fmean(set(values)), 'production_year')).result",
    ),
    Case(
        "agg.count_distinct_foreign_key",
        "SELECT COUNT(DISTINCT t.kind_id) AS n FROM title t",
        expected_fql="aggregate(dbf.title, n=AggregationFunction(lambda values: len(set(values)), 'kind_id__id')).result",
    ),
    Case(
        "agg.count_distinct_parenthesized_foreign_key",
        "SELECT COUNT(DISTINCT (t.kind_id)) AS n FROM title t",
        expected_fql="aggregate(dbf.title.add_computed_per_value('_computed_0', lambda tf: tf.kind_id.id), n=AggregationFunction(lambda values: len(set(values)), '_computed_0')).result",
    ),
    Case(
        "agg.count_distinct_two_columns",
        "SELECT COUNT(DISTINCT t.title, t.production_year) AS n FROM title t",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "agg.expression_of_single_aggregate",
        "SELECT COUNT(*) + 1 AS c FROM title AS t",
        expected_fql="aggregate(dbf.title, _aggregate_0=Count()).result.add_computed('c', lambda tf: tf._aggregate_0 + 1).c",
    ),
    Case(
        "agg.aggregate_times_decimal",
        "SELECT COUNT(*) * 1.5 AS c FROM title AS t",
        expected_fql="aggregate(dbf.title, _aggregate_0=Count()).result.add_computed('c', lambda tf: tf._aggregate_0 * Decimal('1.5')).c",
    ),
    Case(
        "agg.expression_with_another_aggregate",
        "SELECT COUNT(*) + 1 AS a, MAX(t.production_year) AS m FROM title AS t",
        reaches=Stage.EXECUTE,
        expected_fql="aggregate(dbf.title, m=Max('production_year'), _aggregate_0=Count()).result.add_computed('a', lambda tf: tf._aggregate_0 + 1)",
        expected_limitation=Limitation.UNGROUPED_AGGREGATE_NOT_PROJECTABLE,
    ),
    Case(
        "agg.count_nullable_column",
        "SELECT COUNT(mc.note) AS c FROM movie_companies AS mc",
        expected_fql="aggregate(dbf.movie_companies, c=Count('note')).result",
    ),
    Case(
        "agg.min_empty",
        "SELECT MIN(t.production_year) AS m FROM title AS t WHERE t.id < 0",
        expected_fql="aggregate(filter_values(dbf.title, Lt('id', 0)), m=Min('production_year')).result",
    ),
    Case(
        "agg.sum_empty",
        "SELECT SUM(t.production_year) AS s FROM title AS t "
        "WHERE t.production_year > 3000",
        expected_fql="aggregate(filter_values(dbf.title, Gt('production_year', 3000)), s=Sum('production_year')).result",
    ),
    Case(
        "agg.expression_of_aggregate_empty",
        "SELECT SUM(t.production_year) + 1 AS s FROM title AS t WHERE t.id < 0",
        reaches=Stage.RENDER,
        expected_fql="aggregate(filter_values(dbf.title, Lt('id', 0)), _aggregate_0=Sum('production_year')).result.add_computed('s', lambda tf: tf._aggregate_0 + 1).s",
        expected_limitation=Limitation.NULL_IN_AGGREGATE,
    ),
    Case(
        "agg.repeated_aggregate_empty",
        "SELECT MAX(t.production_year) AS a, MAX(t.production_year) AS b "
        "FROM title AS t WHERE t.id < 0",
        reaches=Stage.RENDER,
        expected_fql="aggregate(filter_values(dbf.title, Lt('id', 0)), a=Max('production_year')).result.add_computed('b', lambda tf: tf.a)",
        expected_limitation=Limitation.NULL_IN_AGGREGATE,
    ),
    Case(
        "agg.count_empty",
        "SELECT COUNT(*) AS n FROM title AS t WHERE t.id < 0",
        expected_fql="aggregate(filter_values(dbf.title, Lt('id', 0)), n=Count()).result",
    ),
    Case(
        "agg.count_distinct_empty",
        "SELECT COUNT(DISTINCT t.production_year) AS n FROM title AS t WHERE t.id < 0",
        reaches=Stage.EXECUTE,
        expected_fql="aggregate(filter_values(dbf.title, Lt('id', 0)), n=AggregationFunction(lambda values: len(set(values)), 'production_year')).result",
        expected_limitation=Limitation.NULL_IN_AGGREGATE,
    ),
    Case(
        "agg.max_foreign_key",
        "SELECT MAX(mc.company_id) AS m FROM movie_companies AS mc",
        expected_fql="aggregate(dbf.movie_companies, m=Max('company_id__id')).result",
    ),
    Case(
        "agg.count_foreign_key",
        "SELECT COUNT(t.episode_of_id) AS n FROM title AS t",
        expected_fql="aggregate(dbf.title, n=Count('episode_of_id')).result",
    ),
    Case(
        "agg.of_expression_through_reference",
        "SELECT SUM(t.production_year + 1) AS s FROM movie_companies mc "
        "JOIN title t ON mc.movie_id = t.id",
        expected_fql="aggregate(filter_values(dbf.movie_companies, Exists('movie_id')).result.add_computed_per_value('_computed_0', lambda tf: tf.movie_id.production_year + 1), s=Sum('_computed_0')).result",
    ),
    Case(
        "agg.count_qualified_star",
        "SELECT COUNT(t.*) AS c FROM title t",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "agg.min_max_text",
        "SELECT MIN(t.title) AS first_title, MAX(t.title) AS last_title FROM title t",
        expected_fql="aggregate(dbf.title, first_title=Min('title'), last_title=Max('title')).result",
    ),
    Case(
        "agg.avg_grouped",
        "SELECT t.production_year, AVG(t.id) AS a FROM title t "
        "GROUP BY t.production_year",
        expected_fql="project(key_to_value(group_by_aggregate(dbf.title, 'production_year', a=Avg('id')), 'production_year'), 'production_year', 'a').result",
    ),
    Case(
        "agg.avg_grouped_through_join",
        "SELECT kt.kind, AVG(t.production_year) AS a FROM title t "
        "JOIN kind_type kt ON t.kind_id = kt.id GROUP BY kt.kind",
        expected_fql="project(key_to_value(group_by_aggregate(filter_values(dbf.title, Exists('kind_id')), 'kind_id__kind', a=Avg('production_year')), 'kind_id_kind'), kind='kind_id_kind', a='a').result",
    ),
    # ------------------------------------------------------------------ #
    # WHERE - comparison & boolean operators
    # ------------------------------------------------------------------ #
    Case(
        "where.eq",
        "SELECT t.title FROM title t WHERE t.production_year = 2003",
        expected_fql="project(filter_values(dbf.title, Eq('production_year', 2003)), 'title').result",
    ),
    Case(
        "where.eq_string_with_apostrophe",
        "SELECT t.title FROM title t WHERE t.title = 'Trompe L''Oeil'",
        expected_fql="project(filter_values(dbf.title, Eq('title', \"Trompe L'Oeil\")), 'title').result",
    ),
    Case(
        "where.neq",
        "SELECT t.title FROM title t WHERE t.production_year != 2003",
        expected_fql="project(filter_values(dbf.title, Not(Eq('production_year', 2003))), 'title').result",
    ),
    Case(
        "where.lt",
        "SELECT t.title FROM title t WHERE t.production_year < 2003",
        expected_fql="project(filter_values(dbf.title, Lt('production_year', 2003)), 'title').result",
    ),
    Case(
        "where.lte",
        "SELECT t.title FROM title t WHERE t.production_year <= 2003",
        expected_fql="project(filter_values(dbf.title, Lte('production_year', 2003)), 'title').result",
    ),
    Case(
        "where.gt",
        "SELECT t.title FROM title t WHERE t.production_year > 2003",
        expected_fql="project(filter_values(dbf.title, Gt('production_year', 2003)), 'title').result",
    ),
    Case(
        "where.gte",
        "SELECT t.title FROM title t WHERE t.production_year >= 2003",
        expected_fql="project(filter_values(dbf.title, Gte('production_year', 2003)), 'title').result",
    ),
    Case(
        "where.empty_result",
        "SELECT t.title FROM title t WHERE t.id < 0",
        expected_fql="project(filter_values(dbf.title, Lt('id', 0)), 'title').result",
    ),
    Case(
        "where.and",
        "SELECT t.title FROM title t "
        "WHERE t.production_year >= 2003 AND t.production_year <= 2010",
        expected_fql="project(filter_values(dbf.title, And(Lte('production_year', 2010), Gte('production_year', 2003))), 'title').result",
    ),
    Case(
        "where.or",
        "SELECT t.title FROM title t "
        "WHERE t.production_year = 1999 OR t.production_year = 2010",
        expected_fql="project(filter_values(dbf.title, Or(Eq('production_year', 1999), Eq('production_year', 2010))), 'title').result",
    ),
    Case(
        "where.or_through_reference_in_one_branch",
        "SELECT a.title FROM title AS a JOIN title AS z ON a.episode_of_id = z.id "
        "WHERE a.production_year > 1900 OR z.production_year > 2000",
        expected_fql="project(filter_values(dbf.title, And(Exists('episode_of_id'), Or(Gt('production_year', 1900), Gt('episode_of_id__production_year', 2000)))), 'title').result",
    ),
    Case(
        "where.and_chain",
        "SELECT t.title FROM title t WHERE t.production_year > 2000 "
        "AND t.production_year < 2010 AND t.title <> 'The Prestige'",
        expected_fql="project(filter_values(dbf.title, And(Lt('production_year', 2010), Gt('production_year', 2000), Not(Eq('title', 'The Prestige')))), 'title').result",
    ),
    Case(
        "where.not",
        "SELECT t.title FROM title t WHERE NOT (t.production_year < 2003)",
        expected_fql="project(filter_values(dbf.title, Gte('production_year', 2003)), 'title').result",
    ),
    Case(
        "where.raw_foreign_key",
        "SELECT t.title FROM title t WHERE t.kind_id = 2",
        expected_fql="project(filter_values(dbf.title, Eq('kind_id__id', 2)), 'title').result",
    ),
    Case(
        "where.raw_foreign_key_reversed",
        "SELECT mi.id FROM movie_info mi WHERE 1 < mi.movie_id",
        expected_fql="project(filter_values(dbf.movie_info, Gt('movie_id__id', 1)), 'id').result",
    ),
    Case(
        "where.neq_nullable",
        "SELECT mc.id FROM movie_companies mc WHERE mc.note <> '(presents)'",
        reaches=Stage.EXECUTE,
        expected_fql="project(filter_values(dbf.movie_companies, Not(Eq('note', '(presents)'))), 'id').result",
        expected_limitation=Limitation.NULL_IN_PREDICATE,
    ),
    Case(
        "where.not_neq_nullable",
        "SELECT mc.id FROM movie_companies AS mc WHERE NOT (mc.note <> "
        "'(presents)')",
        expected_fql="project(filter_values(dbf.movie_companies, Eq('note', '(presents)')), 'id').result",
    ),
    Case(
        "where.neq_through_reference",
        "SELECT c.c_custkey FROM customer AS c JOIN nation AS n "
        "ON c.c_nationkey = n.n_nationkey WHERE n.n_name <> 'FRANCE'",
        expected_fql="project(filter_values(dbf.customer, And(Exists('c_nationkey'), Not(Eq('c_nationkey__n_name', 'FRANCE')))), 'c_custkey').result",
        dataset="tpch",
    ),
    Case(
        "where.decimal_arithmetic",
        "SELECT COUNT(*) AS c FROM lineitem AS l WHERE l.l_discount + l.l_tax = 0.09",
        expected_fql="aggregate(filter_values(dbf.lineitem, lambda tf: 'l_discount' in tf and 'l_tax' in tf and (tf.l_discount + tf.l_tax == Decimal('0.09'))), c=Count()).result",
        dataset="tpch",
    ),
    Case(
        "where.foreign_keys_into_different_tables",
        "SELECT mc.id FROM movie_companies AS mc WHERE mc.company_id = mc.movie_id",
        expected_fql="project(filter_values(dbf.movie_companies, Eq('company_id__id', Ref('movie_id__id'))), 'id').result",
    ),
    Case(
        "where.foreign_key_equality_in_or",
        "SELECT COUNT(*) AS c FROM title t WHERE t.episode_of_id = t.episode_of_id "
        "OR t.id < 0",
        expected_fql="aggregate(filter_values(dbf.title, lambda tf: 'episode_of_id' in tf and tf.episode_of_id is tf.episode_of_id or ('id' in tf and tf.id < 0)), c=Count()).result",
    ),
    Case(
        "where.foreign_key_equality_in_or_correlated",
        "SELECT t.title FROM title t WHERE EXISTS (SELECT * FROM title t2 "
        "WHERE t2.episode_of_id = t.episode_of_id OR t2.id < 0)",
        expected_fql="project(filter_values(dbf.title, lambda tf: filter_values(dbf.title, lambda tf1: 'episode_of_id' in tf and 'episode_of_id' in tf1 and (tf.episode_of_id is tf1.episode_of_id) or ('id' in tf1 and tf1.id < 0)).result), 'title').result",
    ),
    Case(
        "where.foreign_key_inequality",
        "SELECT at.id FROM aka_title at WHERE at.movie_id <> at.episode_of_id",
        expected_fql="project(filter_values(dbf.aka_title, lambda tf: 'episode_of_id' not in tf or 'movie_id' not in tf or tf.episode_of_id is not tf.movie_id), 'id').result",
    ),
    Case(
        "where.foreign_keys_ordered",
        "SELECT ml.id FROM movie_link AS ml WHERE ml.movie_id < ml.linked_movie_id",
        expected_fql="project(filter_values(dbf.movie_link, Gt('linked_movie_id__id', Ref('movie_id__id'))), 'id').result",
    ),
    Case(
        "where.expression_through_reference",
        "SELECT mc.id FROM movie_companies mc JOIN title t "
        "ON mc.movie_id = t.id WHERE t.production_year + 1 > 2010",
        expected_fql="project(filter_values(dbf.movie_companies, Gt('movie_id__production_year', 2009)), 'id').result",
    ),
    Case(
        "where.double_column_against_decimal_literal",
        "CREATE TABLE sample (id INT PRIMARY KEY, score DOUBLE); "
        "INSERT INTO sample (id, score) VALUES (1, 1.5E0); "
        "SELECT s.id FROM sample s WHERE s.score = 1.5",
        reaches=Stage.PARSE_SQL,
        expected_fql="dbf.sample = RF({}, frozen=False)\ndbf.sample[1] = TF({'id': 1, 'score': 1.5}, frozen=False)",
        expected_limitation=Limitation.LITERAL_TYPE_COERCION,
    ),
    Case(
        "where.or_shared_conjunct",
        "SELECT t.title FROM title t WHERE (t.production_year > 2005 "
        "AND t.title LIKE 'The%') OR (t.production_year > 2005 AND t.id < 6)",
        expected_fql="project(filter_values(dbf.title, And(Or(Lt('id', 6), Like('title', 'The%')), Gt('production_year', 2005))), 'title').result",
    ),
    Case(
        "where.or_absorbed_branch",
        "SELECT t.title FROM title t WHERE (t.production_year = 2003 "
        "AND t.title LIKE 'The%') OR t.production_year = 2003",
        expected_fql="project(filter_values(dbf.title, Eq('production_year', 2003)), 'title').result",
    ),
    Case(
        "where.or_conjunct_shared_by_some_branches",
        "SELECT t.title FROM title t WHERE (t.production_year > 2010 "
        "AND t.title LIKE 'T%') OR (t.production_year > 2010 "
        "AND t.title LIKE 'I%') OR t.id = 1",
        expected_fql="project(filter_values(dbf.title, And(Or(Eq('id', 1), Gt('production_year', 2010)), Or(Eq('id', 1), Or(Like('title', 'I%'), Like('title', 'T%'))))), 'title').result",
    ),
    Case(
        "where.not_of_and",
        "SELECT t.id FROM title t WHERE NOT (t.production_year > 2005 AND t.id < 10)",
        expected_fql="project(filter_values(dbf.title, Or(Gte('id', 10), Lte('production_year', 2005))), 'id').result",
    ),
    Case(
        "where.not_of_or",
        "SELECT t.id FROM title t WHERE NOT (t.production_year < 2000 "
        "OR t.production_year > 2010)",
        expected_fql="project(filter_values(dbf.title, And(Lte('production_year', 2010), Gte('production_year', 2000))), 'id').result",
    ),
    Case(
        "where.and_with_parenthesized_or",
        "SELECT t.id FROM title t WHERE t.production_year > 2010 AND (t.id = 12 "
        "OR t.title LIKE 'The%')",
        expected_fql="project(filter_values(dbf.title, And(Or(Eq('id', 12), Like('title', 'The%')), Gt('production_year', 2010))), 'id').result",
    ),
    Case(
        "where.two_columns_of_one_table",
        "SELECT ci.id FROM cast_info ci WHERE ci.nr_order > ci.id",
        expected_fql="project(filter_values(dbf.cast_info, Lt('id', Ref('nr_order'))), 'id').result",
    ),
    Case(
        "where.arithmetic_subtraction",
        "SELECT t.id FROM title t WHERE t.production_year - 1999 > 16",
        expected_fql="project(filter_values(dbf.title, Gt('production_year', 2015)), 'id').result",
    ),
    Case(
        "where.arithmetic_multiplication",
        "SELECT t.id FROM title t WHERE t.id * 2 > 30",
        expected_fql="project(filter_values(dbf.title, lambda tf: 'id' in tf and tf.id * 2 > 30), 'id').result",
    ),
    Case(
        "where.arithmetic_division",
        "SELECT t.id FROM title t WHERE t.production_year / 4.0E0 > 504",
        expected_fql="project(filter_values(dbf.title, lambda tf: 'production_year' in tf and tf.production_year / 4.0 > 504), 'id').result",
    ),
    Case(
        "where.string_less_than",
        "SELECT t.title FROM title t WHERE t.title < 'D'",
        expected_fql="project(filter_values(dbf.title, Lt('title', 'D')), 'title').result",
    ),
    Case(
        "where.string_greater_equal",
        "SELECT t.title FROM title t WHERE t.title >= 'The Matrix'",
        expected_fql="project(filter_values(dbf.title, Gte('title', 'The Matrix')), 'title').result",
    ),
    # ------------------------------------------------------------------ #
    # WHERE - set membership, range, pattern, null, truth value
    # ------------------------------------------------------------------ #
    Case(
        "where.in",
        "SELECT t.title FROM title t WHERE t.production_year IN (1999, 2010)",
        expected_fql="project(filter_values(dbf.title, In('production_year', [1999, 2010])), 'title').result",
    ),
    Case(
        "where.in_single",
        "SELECT t.title FROM title t WHERE t.production_year IN (2010)",
        expected_fql="project(filter_values(dbf.title, In('production_year', [2010])), 'title').result",
    ),
    Case(
        "where.not_in",
        "SELECT t.title FROM title t WHERE t.production_year NOT IN (2003)",
        expected_fql="project(filter_values(dbf.title, Not(In('production_year', [2003]))), 'title').result",
    ),
    Case(
        "where.foreign_key_in_list",
        "SELECT mc.id FROM movie_companies mc WHERE mc.company_id IN (1, 2)",
        expected_fql="project(filter_values(dbf.movie_companies, In('company_id__id', [1, 2])), 'id').result",
    ),
    Case(
        "where.in_list_of_a_foreign_key",
        "SELECT mi.id FROM movie_info mi WHERE mi.id IN (mi.movie_id)",
        expected_fql="project(filter_values(dbf.movie_info, lambda tf: 'id' in tf and tf.id in [tf.movie_id.id]), 'id').result",
    ),
    Case(
        "where.between",
        "SELECT t.title FROM title t WHERE t.production_year BETWEEN 2003 AND 2010",
        expected_fql="project(filter_values(dbf.title, And(Lte('production_year', 2010), Gte('production_year', 2003))), 'title').result",
    ),
    Case(
        "where.foreign_key_as_between_bound",
        "SELECT mi.id FROM movie_info mi WHERE mi.id BETWEEN mi.movie_id AND 2",
        expected_fql="project(filter_values(dbf.movie_info, And(Lte('id', 2), Gte('id', Ref('movie_id__id')))), 'id').result",
    ),
    Case(
        "where.like_exact",
        "SELECT t.title FROM title AS t WHERE t.title LIKE 'The Matrix'",
        expected_fql="project(filter_values(dbf.title, Like('title', 'The Matrix')), 'title').result",
    ),
    Case(
        "where.like_prefix",
        "SELECT t.title FROM title t WHERE t.title LIKE 'The Matrix%'",
        expected_fql="project(filter_values(dbf.title, Like('title', 'The Matrix%')), 'title').result",
    ),
    Case(
        "where.like_suffix",
        "SELECT t.title FROM title t WHERE t.title LIKE '%Knight'",
        expected_fql="project(filter_values(dbf.title, Like('title', '%Knight')), 'title').result",
    ),
    Case(
        "where.like_contains",
        "SELECT t.title FROM title t WHERE t.title LIKE '%Matrix%'",
        expected_fql="project(filter_values(dbf.title, Like('title', '%Matrix%')), 'title').result",
    ),
    Case(
        "where.like_single_char",
        "SELECT t.title FROM title t WHERE t.title LIKE 'T_n%'",
        expected_fql="project(filter_values(dbf.title, lambda tf: 'title' in tf and re.fullmatch('(?s)T.n.*', tf.title) is not None), 'title').result",
    ),
    Case(
        "where.like_complex",
        "SELECT t.title FROM title t WHERE t.title LIKE 'The%Matrix'",
        expected_fql="project(filter_values(dbf.title, lambda tf: 'title' in tf and re.fullmatch('(?s)The.*Matrix', tf.title) is not None), 'title').result",
    ),
    Case(
        "where.like_regex_escapes_special_characters",
        "SELECT s.s_name FROM supplier s WHERE s.s_comment LIKE '%y._%'",
        expected_fql="project(filter_values(dbf.supplier, lambda tf: 's_comment' in tf and re.fullmatch('(?s).*y\\\\...*', tf.s_comment) is not None), 's_name').result",
        dataset="tpch",
    ),
    Case(
        "where.like_only_wildcard",
        "SELECT mc.id FROM movie_companies mc WHERE mc.note LIKE '%'",
        expected_fql="project(filter_values(dbf.movie_companies, Like('note', '%')), 'id').result",
    ),
    Case(
        "where.like_two_inner_wildcards",
        "SELECT p.p_name FROM part p WHERE p.p_name LIKE '%a%b%'",
        expected_fql="project(filter_values(dbf.part, lambda tf: 'p_name' in tf and re.fullmatch('(?s).*a.*b.*', tf.p_name) is not None), 'p_name').result",
        dataset="tpch",
    ),
    Case(
        "where.like_wildcard_spans_a_line_break",
        "SELECT o.id FROM \"order details\" AS o WHERE o.project LIKE 'back%line'",
        expected_fql="project(filter_values(dbf['order details'], lambda tf: 'project' in tf and re.fullmatch('(?s)back.*line', tf['project']) is not None), 'id').result",
        dataset="special_names",
    ),
    Case(
        "where.is_null",
        "SELECT mc.id FROM movie_companies mc WHERE mc.note IS NULL",
        expected_fql="project(filter_values(dbf.movie_companies, Missing('note')), 'id').result",
    ),
    Case(
        "where.is_null_of_computed_value",
        "SELECT mc.id FROM movie_companies AS mc "
        "WHERE SUBSTRING(mc.note, 1, 2) IS NULL",
        reaches=Stage.PARSE_IR,
        expected_limitation=Limitation.NULL_IN_PREDICATE,
    ),
    Case(
        "where.is_null_or_value",
        "SELECT mc.id FROM movie_companies AS mc "
        "WHERE mc.note IS NULL OR mc.note = '(presents)'",
        expected_fql="project(filter_values(dbf.movie_companies, Or(Eq('note', '(presents)'), Missing('note'))), 'id').result",
    ),
    Case(
        "where.is_null_through_reference",
        "SELECT t.id FROM title AS t JOIN title AS t2 ON t.episode_of_id = t2.id "
        "WHERE t2.series_years IS NULL",
        expected_fql="project(filter_values(dbf.title, And(Exists('episode_of_id'), Missing('episode_of_id__series_years'))), 'id').result",
    ),
    Case(
        "where.foreign_key_is_null",
        "SELECT t.id FROM title t WHERE t.episode_of_id IS NULL",
        expected_fql="project(filter_values(dbf.title, Missing('episode_of_id')), 'id').result",
    ),
    Case(
        "where.in_list_nullable_option",
        "SELECT mc.id FROM movie_companies AS mc "
        "WHERE '(presents)' IN (mc.note, '(presents)')",
        reaches=Stage.EXECUTE,
        expected_fql="project(filter_values(dbf.movie_companies, lambda tf: '(presents)' in [tf.note, '(presents)']), 'id').result",
        expected_limitation=Limitation.NULL_IN_PREDICATE,
    ),
    Case(
        "where.is_not_null",
        "SELECT mc.id FROM movie_companies mc WHERE mc.note IS NOT NULL",
        expected_fql="project(filter_values(dbf.movie_companies, Exists('note')), 'id').result",
    ),
    Case(
        "where.is_unknown",
        "SELECT mc.id FROM movie_companies mc "
        "WHERE (mc.note = '(presents)') IS UNKNOWN",
        reaches=Stage.PARSE_IR,
        expected_limitation=Limitation.NULL_IN_PREDICATE,
    ),
    Case(
        "where.is_not_unknown",
        "SELECT mc.id FROM movie_companies mc "
        "WHERE (mc.note = '(presents)') IS NOT UNKNOWN",
        reaches=Stage.PARSE_IR,
        expected_limitation=Limitation.NULL_IN_PREDICATE,
    ),
    Case(
        "where.is_true",
        "SELECT t.title FROM title t WHERE (t.season_nr = 1) IS TRUE",
        expected_fql="project(filter_values(dbf.title, lambda tf: ('season_nr' in tf and tf.season_nr == 1) == True), 'title').result",
    ),
    Case(
        "where.is_not_true",
        "SELECT t.title FROM title t WHERE (t.season_nr = 1) IS NOT TRUE",
        expected_fql="project(filter_values(dbf.title, lambda tf: not ('season_nr' in tf and tf.season_nr == 1) == True), 'title').result",
    ),
    Case(
        "where.is_false",
        "SELECT t.title FROM title t WHERE (t.production_year > 2000) IS FALSE",
        expected_fql="project(filter_values(dbf.title, lambda tf: ('production_year' in tf and tf.production_year > 2000) == False), 'title').result",
    ),
    Case(
        "where.is_not_false",
        "SELECT t.title FROM title t WHERE (t.production_year > 2000) IS NOT FALSE",
        expected_fql="project(filter_values(dbf.title, lambda tf: not ('production_year' in tf and tf.production_year > 2000) == False), 'title').result",
    ),
    Case(
        "where.is_true_of_null_test",
        "SELECT mc.id FROM movie_companies mc WHERE (mc.note IS NULL) IS TRUE",
        expected_fql="project(filter_values(dbf.movie_companies, lambda tf: ('note' not in tf) == True), 'id').result",
    ),
    Case(
        "where.is_true_without_sql_schema",
        "SELECT id FROM test_table WHERE active IS TRUE",
        reaches=Stage.RENDER,
        expected_fql="project(filter_values(dbf.test_table, Eq('active', True)), 'id').result",
        dataset="no_tables",
    ),
    Case(
        "where.is_true_of_null_literal",
        "SELECT t.title FROM title t WHERE NULL IS TRUE",
        expected_fql="project(filter_values(dbf.title, lambda tf: None == True), 'title').result",
    ),
    Case(
        "where.eq_null",
        "SELECT mc.id FROM movie_companies mc WHERE mc.note = NULL",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.NULL_LITERAL_COMPARISON,
    ),
    Case(
        "where.eq_null_reversed",
        "SELECT mc.id FROM movie_companies mc WHERE NULL <> mc.note",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.NULL_LITERAL_COMPARISON,
    ),
    Case(
        "where.eq_parenthesized_null",
        "SELECT mc.id FROM movie_companies mc WHERE mc.note = (NULL)",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.NULL_LITERAL_COMPARISON,
    ),
    Case(
        "where.not_in_with_null",
        "SELECT t.title FROM title t WHERE t.production_year NOT IN (2005, NULL)",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.NULL_LITERAL_COMPARISON,
    ),
    Case(
        "where.in_with_null",
        "SELECT mc.id FROM movie_companies mc WHERE mc.id IN (1, NULL)",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.NULL_LITERAL_COMPARISON,
    ),
    Case(
        "where.not_in_nullable",
        "SELECT mc.id FROM movie_companies mc WHERE mc.note NOT IN ('(presents)')",
        reaches=Stage.EXECUTE,
        expected_fql="project(filter_values(dbf.movie_companies, Not(In('note', ['(presents)']))), 'id').result",
        expected_limitation=Limitation.NULL_IN_PREDICATE,
    ),
    Case(
        "where.is_false_nullable",
        "SELECT mc.id FROM movie_companies mc WHERE (mc.note = '(presents)') IS FALSE",
        reaches=Stage.EXECUTE,
        expected_fql="project(filter_values(dbf.movie_companies, lambda tf: ('note' in tf and tf.note == '(presents)') == False), 'id').result",
        expected_limitation=Limitation.NULL_IN_PREDICATE,
    ),
    Case(
        "where.like_nullable",
        "SELECT mc.id FROM movie_companies mc WHERE mc.note LIKE '%on%'",
        expected_fql="project(filter_values(dbf.movie_companies, Like('note', '%on%')), 'id').result",
    ),
    Case(
        "where.not_like",
        "SELECT t.title FROM title t WHERE t.title NOT LIKE 'The%'",
        expected_fql="project(filter_values(dbf.title, Not(Like('title', 'The%'))), 'title').result",
    ),
    Case(
        "where.not_like_nullable",
        "SELECT mc.id FROM movie_companies AS mc WHERE mc.note NOT LIKE '%pres%'",
        reaches=Stage.EXECUTE,
        expected_fql="project(filter_values(dbf.movie_companies, Not(Like('note', '%pres%'))), 'id').result",
        expected_limitation=Limitation.NULL_IN_PREDICATE,
    ),
    Case(
        "where.like_column_pattern",
        "SELECT t.title FROM title t JOIN kind_type kt ON t.kind_id = kt.id "
        "WHERE t.title LIKE kt.kind",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.UNSUPPORTED_EXPRESSION,
    ),
    Case(
        "where.like_escape",
        "SELECT t.title FROM title t WHERE t.title LIKE 'The!_%' ESCAPE '!'",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.UNSUPPORTED_EXPRESSION,
    ),
    Case(
        "where.row_value_in",
        "SELECT t.title FROM title t "
        "WHERE (t.id, t.production_year) IN ((1, 1999), (4, 2010))",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.UNSUPPORTED_EXPRESSION,
    ),
    Case(
        "where.not_between",
        "SELECT t.title FROM title t WHERE t.production_year NOT BETWEEN 2000 AND 2010",
        expected_fql="project(filter_values(dbf.title, Or(Lt('production_year', 2000), Gt('production_year', 2010))), 'title').result",
    ),
    Case(
        "where.not_between_decimal",
        "SELECT COUNT(*) AS c FROM lineitem l WHERE l.l_discount NOT BETWEEN 0.02 "
        "AND 0.08",
        expected_fql="aggregate(filter_values(dbf.lineitem, Or(Lt('l_discount', Decimal('0.02')), Gt('l_discount', Decimal('0.08')))), c=Count()).result",
        dataset="tpch",
    ),
    Case(
        "where.not_between_date",
        "SELECT COUNT(*) AS c FROM orders o "
        "WHERE o.o_orderdate NOT BETWEEN DATE '1993-01-01' AND DATE '1996-12-31'",
        expected_fql="aggregate(filter_values(dbf.orders, Or(Lt('o_orderdate', date(1993, 1, 1)), Gt('o_orderdate', date(1996, 12, 31)))), c=Count()).result",
        dataset="tpch",
    ),
    Case(
        "where.in_negative_expression",
        "SELECT t.title FROM title t WHERE t.production_year - 2000 IN (-1)",
        expected_fql="project(filter_values(dbf.title, lambda tf: 'production_year' in tf and tf.production_year - 2000 in [-1]), 'title').result",
    ),
    Case(
        "where.in_single_decimal",
        "SELECT COUNT(*) AS c FROM lineitem l WHERE l.l_discount IN (0.05)",
        expected_fql="aggregate(filter_values(dbf.lineitem, In('l_discount', [Decimal('0.05')])), c=Count()).result",
        dataset="tpch",
    ),
    Case(
        "where.in_expression",
        "SELECT t.id FROM title t WHERE t.production_year + 1 IN (2000, 2004)",
        expected_fql="project(filter_values(dbf.title, lambda tf: 'production_year' in tf and tf.production_year + 1 in [2000, 2004]), 'id').result",
    ),
    Case(
        "where.between_text",
        "SELECT t.title FROM title t WHERE t.title BETWEEN 'D' AND 'M'",
        expected_fql="project(filter_values(dbf.title, And(Lte('title', 'M'), Gte('title', 'D'))), 'title').result",
    ),
    # ------------------------------------------------------------------ #
    # WHERE - IN / EXISTS subqueries
    # ------------------------------------------------------------------ #
    Case(
        "where.in_subquery",
        "SELECT t.title FROM title t WHERE t.production_year IN "
        "(SELECT at.production_year FROM aka_title at)",
        expected_fql="project(filter_values(dbf.title, lambda tf: 'production_year' in tf and tf.production_year in [x.value.production_year for x in dbf.aka_title]), 'title').result",
    ),
    Case(
        "where.not_in_subquery",
        "SELECT t.title FROM title t WHERE t.production_year NOT IN "
        "(SELECT at.production_year FROM aka_title at)",
        expected_fql="project(filter_values(dbf.title, lambda tf: 'production_year' not in tf or not tf.production_year in [x.value.production_year for x in dbf.aka_title]), 'title').result",
    ),
    Case(
        "where.not_in_subquery_nullable",
        "SELECT t.id FROM title AS t WHERE t.production_year NOT IN "
        "(SELECT at.season_nr FROM aka_title AS at)",
        expected_fql="project(filter_values(dbf.title, lambda tf: 'production_year' not in tf or not tf.production_year in [x.value.season_nr for x in dbf.aka_title]), 'id').result",
    ),
    Case(
        "where.in_subquery_nullable_value",
        "SELECT mc.id FROM movie_companies AS mc WHERE mc.note IN "
        "(SELECT mc2.note FROM movie_companies AS mc2)",
        reaches=Stage.EXECUTE,
        expected_fql="project(filter_values(dbf.movie_companies, lambda tf: 'note' in tf and tf.note in [x.value.note for x in dbf.movie_companies]), 'id').result",
        expected_limitation=Limitation.NULL_IN_PREDICATE,
    ),
    Case(
        "where.in_subquery_joined",
        "SELECT t.title FROM title t "
        "WHERE t.production_year IN (SELECT at.production_year FROM aka_title at "
        "JOIN kind_type kt ON at.kind_id = kt.id WHERE kt.kind = 'movie')",
        expected_fql="project(filter_values(dbf.title, lambda tf: 'production_year' in tf and tf.production_year in [x.value.production_year for x in filter_values(dbf.aka_title, Eq('kind_id__kind', 'movie')).result]), 'title').result",
    ),
    Case(
        "where.in_subquery_correlated",
        "SELECT t.title FROM title t WHERE t.production_year IN "
        "(SELECT t2.production_year FROM title t2 WHERE t2.title <> t.title)",
        expected_fql="project(filter_values(dbf.title, lambda tf: 'production_year' in tf and tf.production_year in [x.value.production_year for x in filter_values(dbf.title, lambda tf1: 'title' not in tf or 'title' not in tf1 or tf.title != tf1.title).result]), 'title').result",
    ),
    Case(
        "where.in_subquery_nested",
        "SELECT t.title FROM title t WHERE t.production_year IN "
        "(SELECT at.production_year FROM aka_title at WHERE at.production_year IN "
        "(SELECT t2.production_year FROM title t2 WHERE t2.title LIKE 'The%'))",
        expected_fql="project(filter_values(dbf.title, lambda tf: 'production_year' in tf and tf.production_year in [x.value.production_year for x in filter_values(dbf.aka_title, lambda tf1: 'production_year' in tf1 and tf1.production_year in [x.value.production_year for x in filter_values(dbf.title, Like('title', 'The%')).result]).result]), 'title').result",
    ),
    Case(
        "where.in_subquery_reference",
        "SELECT t.title FROM title t WHERE t.kind_id IN "
        "(SELECT at.kind_id FROM aka_title at)",
        expected_fql="project(filter_values(dbf.title, lambda tf: 'kind_id' in tf and tf.kind_id.id in [x.value.kind_id.id for x in dbf.aka_title]), 'title').result",
    ),
    Case(
        "where.in_subquery_foreign_key_projected",
        "SELECT mc.id FROM movie_companies mc "
        "WHERE mc.id IN (SELECT m2.company_id FROM movie_companies m2)",
        expected_fql="project(filter_values(dbf.movie_companies, lambda tf: 'id' in tf and tf.id in [x.value.company_id.id for x in dbf.movie_companies]), 'id').result",
    ),
    Case(
        "where.in_subquery_foreign_key_value",
        "SELECT mc.id FROM movie_companies mc "
        "WHERE mc.company_id IN (SELECT m2.id FROM movie_companies m2)",
        expected_fql="project(filter_values(dbf.movie_companies, lambda tf: 'company_id' in tf and tf.company_id.id in [x.value.id for x in dbf.movie_companies]), 'id').result",
    ),
    # true for each row: the list holds the tested foreign key itself
    Case(
        "where.in_list_of_foreign_keys",
        "SELECT ml.id FROM movie_link ml "
        "WHERE ml.movie_id IN (ml.linked_movie_id, ml.movie_id)",
        expected_fql="project(filter_values(dbf.movie_link, lambda tf: 'movie_id' in tf and tf.movie_id in [tf.linked_movie_id, tf.movie_id]), 'id').result",
    ),
    Case(
        "where.in_subquery_grouped",
        "SELECT t.title FROM title t WHERE t.production_year IN "
        "(SELECT t2.production_year FROM title t2 GROUP BY t2.production_year "
        "HAVING COUNT(t2.id) > 1)",
        expected_fql="project(filter_values(dbf.title, lambda tf: 'production_year' in tf and tf.production_year in [x.value.production_year for x in filter_values(key_to_value(group_by_aggregate(dbf.title, 'production_year', _aggregate_0=Count('id')), 'production_year'), Gt('_aggregate_0', 1)).result]), 'title').result",
    ),
    Case(
        "where.in_subquery_grouped_joined_key",
        "SELECT t.title FROM title t JOIN kind_type k ON t.kind_id = k.id "
        "WHERE k.kind IN (SELECT kt.kind FROM title t2 "
        "JOIN kind_type kt ON t2.kind_id = kt.id GROUP BY kt.kind "
        "HAVING COUNT(t2.id) > 1)",
        expected_fql="project(filter_values(dbf.title, lambda tf: 'kind' in tf.kind_id and tf.kind_id.kind in [x.value.kind_id_kind for x in filter_values(key_to_value(group_by_aggregate(filter_values(dbf.title, Exists('kind_id')), 'kind_id__kind', _aggregate_0=Count('id')), 'kind_id_kind'), Gt('_aggregate_0', 1)).result]), 'title').result",
    ),
    Case(
        "where.in_subquery_of_aggregate",
        "SELECT t.title FROM title t WHERE t.production_year IN "
        "(SELECT MAX(t2.production_year) FROM title t2)",
        expected_fql="project(filter_values(dbf.title, lambda tf: 'production_year' in tf and tf.production_year == aggregate(dbf.title, _col_0=Max('production_year')).result._col_0), 'title').result",
    ),
    Case(
        "where.not_in_subquery_of_aggregate",
        "SELECT t.title FROM title t WHERE t.production_year NOT IN "
        "(SELECT MIN(t2.production_year) FROM title t2)",
        expected_fql="project(filter_values(dbf.title, lambda tf: 'production_year' not in tf or not tf.production_year == aggregate(dbf.title, _col_0=Min('production_year')).result._col_0), 'title').result",
    ),
    Case(
        "where.in_subquery_of_grouped_aggregate",
        "SELECT t.title FROM title t WHERE t.id IN (SELECT MAX(t2.id) AS m "
        "FROM title t2 GROUP BY t2.production_year)",
        expected_fql="project(filter_values(dbf.title, lambda tf: 'id' in tf and tf.id in [x.value.m for x in key_to_value(group_by_aggregate(dbf.title, 'production_year', m=Max('id')), 'production_year').result]), 'title').result",
    ),
    # an EXISTS without correlation keeps all rows or none; here it keeps all
    Case(
        "where.exists",
        "SELECT t.title FROM title t WHERE EXISTS "
        "(SELECT * FROM kind_type kt WHERE kt.kind = 'movie')",
        expected_fql="project(filter_values(dbf.title, lambda tf: filter_values(dbf.kind_type, Eq('kind', 'movie')).result), 'title').result",
    ),
    Case(
        "where.exists_correlated",
        "SELECT t.title FROM title t WHERE EXISTS "
        "(SELECT * FROM aka_title at WHERE at.production_year = t.production_year)",
        expected_fql="project(filter_values(dbf.title, lambda tf: filter_values(dbf.aka_title, lambda tf1: 'production_year' in tf1 and 'production_year' in tf and (tf1.production_year == tf.production_year)).result), 'title').result",
    ),
    Case(
        "where.not_exists_correlated",
        "SELECT t.title FROM title t WHERE NOT EXISTS "
        "(SELECT * FROM aka_title at WHERE at.production_year = t.production_year)",
        expected_fql="project(filter_values(dbf.title, lambda tf: not filter_values(dbf.aka_title, lambda tf1: 'production_year' in tf1 and 'production_year' in tf and (tf1.production_year == tf.production_year)).result), 'title').result",
    ),
    Case(
        "where.exists_over_in_subquery",
        "SELECT t.title FROM title t WHERE EXISTS "
        "(SELECT * FROM aka_title at WHERE at.production_year = t.production_year "
        "AND at.production_year IN (SELECT t2.production_year FROM title t2 "
        "WHERE t2.title LIKE 'The Matrix%'))",
        expected_fql="project(filter_values(dbf.title, lambda tf: filter_values(filter_values(dbf.aka_title, lambda tf1: 'production_year' in tf1 and 'production_year' in tf and (tf1.production_year == tf.production_year)), lambda tf1: 'production_year' in tf1 and tf1.production_year in [x.value.production_year for x in filter_values(dbf.title, Like('title', 'The Matrix%')).result]).result), 'title').result",
    ),
    Case(
        "where.exists_correlated_two_levels",
        "SELECT t.title FROM title t WHERE EXISTS (SELECT * "
        "FROM movie_companies mc WHERE mc.movie_id = t.id AND EXISTS (SELECT * "
        "FROM aka_title at WHERE at.production_year = t.production_year))",
        expected_fql="project(filter_values(dbf.title, lambda tf: filter_values(filter_values(dbf.movie_companies, lambda tf1: tf1.movie_id is tf), lambda tf1: filter_values(dbf.aka_title, lambda tf2: 'production_year' in tf2 and 'production_year' in tf and (tf2.production_year == tf.production_year)).result).result), 'title').result",
    ),
    Case(
        "where.exists_correlated_on_foreign_key",
        "SELECT t.title FROM title t WHERE EXISTS "
        "(SELECT * FROM movie_info mi WHERE mi.movie_id = t.id)",
        expected_fql="project(filter_values(dbf.title, lambda tf: filter_values(dbf.movie_info, lambda tf1: tf1.movie_id is tf).result), 'title').result",
    ),
    Case(
        "where.foreign_key_not_equal_key",
        "SELECT kt.kind FROM kind_type kt WHERE EXISTS (SELECT t.id "
        "FROM title t WHERE t.kind_id <> kt.id AND t.production_year = 1999)",
        expected_fql="project(filter_values(dbf.kind_type, lambda tf: filter_values(filter_values(dbf.title, lambda tf1: not tf1.kind_id is tf), Eq('production_year', 1999)).result), 'kind').result",
    ),
    Case(
        "where.exists_over_aggregate",
        "SELECT t.id FROM title AS t WHERE EXISTS (SELECT COUNT(*) "
        "FROM aka_title AS at WHERE at.production_year = t.production_year + 1000)",
        reaches=Stage.PARSE_IR,
        expected_limitation=Limitation.EXISTS_OVER_AGGREGATE,
    ),
    Case(
        "where.in_subquery_union",
        "SELECT t.title FROM title t WHERE t.production_year IN "
        "(SELECT t2.production_year FROM title t2 "
        "UNION SELECT at.production_year FROM aka_title at)",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.SET_OPERATION,
    ),
    # valid SQL: EXISTS reads no column, but the star of the join gives two columns 'id'
    Case(
        "where.exists_star_of_join",
        "SELECT kt.kind FROM kind_type kt WHERE EXISTS (SELECT * "
        "FROM title t, movie_info mi WHERE t.kind_id = kt.id AND mi.movie_id = t.id)",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.DUPLICATE_OUTPUT_NAME,
    ),
    Case(
        "where.any_subquery",
        "SELECT t.title FROM title t "
        "WHERE t.production_year = ANY (SELECT at.production_year FROM aka_title at)",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.UNSUPPORTED_EXPRESSION,
    ),
    Case(
        "where.all_subquery",
        "SELECT t.title FROM title t "
        "WHERE t.production_year >= ALL (SELECT at.production_year FROM aka_title at)",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.UNSUPPORTED_EXPRESSION,
    ),
    Case(
        "where.some_subquery",
        "SELECT t.title FROM title t "
        "WHERE t.production_year < SOME (SELECT at.production_year FROM aka_title at)",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.UNSUPPORTED_EXPRESSION,
    ),
    Case(
        "where.subquery_with_order_and_limit",
        "SELECT t.title FROM title t "
        "WHERE t.production_year IN (SELECT at.production_year "
        "FROM aka_title at ORDER BY at.id LIMIT 1)",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "where.in_values",
        "SELECT t.title FROM title t WHERE t.production_year IN (VALUES (1999))",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.UNSUPPORTED_EXPRESSION,
    ),
    Case(
        "where.in_subquery_with_join_inside",
        "SELECT t.title FROM title t WHERE t.title IN (SELECT t2.title "
        "FROM title t2 JOIN kind_type kt ON t2.kind_id = kt.id "
        "WHERE kt.kind = 'episode')",
        expected_fql="project(filter_values(dbf.title, lambda tf: 'title' in tf and tf.title in [x.value.title for x in filter_values(dbf.title, Eq('kind_id__kind', 'episode')).result]), 'title').result",
    ),
    # ------------------------------------------------------------------ #
    # WHERE - scalar subqueries
    # ------------------------------------------------------------------ #
    Case(
        "where.scalar_subquery",
        "SELECT t.title FROM title t "
        "WHERE t.production_year = (SELECT MAX(t2.production_year) FROM title t2)",
        expected_fql="project(filter_values(dbf.title, lambda tf: 'production_year' in tf and tf.production_year == aggregate(dbf.title, _col_0=Max('production_year')).result._col_0), 'title').result",
    ),
    Case(
        "where.scalar_subquery_correlated",
        "SELECT t.title FROM title t WHERE t.production_year = "
        "(SELECT MAX(at.production_year) FROM aka_title at WHERE at.title <> t.title)",
        expected_fql="project(filter_values(dbf.title, lambda tf: 'production_year' in tf and tf.production_year == aggregate(filter_values(dbf.aka_title, lambda tf1: 'title' not in tf1 or 'title' not in tf or tf1.title != tf.title), _col_0=Max('production_year')).result._col_0), 'title').result",
    ),
    Case(
        "where.scalar_subquery_row",
        "SELECT t.title FROM title t WHERE t.production_year = "
        "(SELECT t2.production_year FROM title t2 WHERE t2.title = 'Inception')",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.SCALAR_SUBQUERY_ROWS,
    ),
    Case(
        "where.scalar_subquery_row_foreign_key",
        "SELECT t.title FROM title t "
        "WHERE t.id = (SELECT mi.movie_id FROM movie_info mi WHERE mi.id = 1)",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.SCALAR_SUBQUERY_ROWS,
    ),
    Case(
        "where.scalar_subquery_grouped",
        "SELECT t.title FROM title t "
        "WHERE t.production_year < (SELECT t2.production_year FROM title t2 "
        "GROUP BY t2.production_year)",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.SCALAR_SUBQUERY_ROWS,
    ),
    Case(
        "where.scalar_subquery_in_expression",
        "SELECT t.title FROM title t WHERE t.production_year > "
        "(SELECT MIN(t2.production_year) FROM title t2) + 5",
        expected_fql="project(filter_values(dbf.title, lambda tf: 'production_year' in tf and tf.production_year > aggregate(dbf.title, _col_0=Min('production_year')).result._col_0 + 5), 'title').result",
    ),
    Case(
        "where.scalar_subquery_expression_of_aggregate",
        "SELECT t.title FROM title AS t WHERE t.production_year = "
        "(SELECT MAX(t2.production_year) - 3 FROM title AS t2)",
        expected_fql="project(filter_values(dbf.title, lambda tf: 'production_year' in tf and tf.production_year == aggregate(dbf.title, _aggregate_0=Max('production_year')).result.add_computed('_col_0', lambda tf1: tf1._aggregate_0 - 3)._col_0), 'title').result",
    ),
    Case(
        "where.scalar_subquery_empty",
        "SELECT t.id FROM title AS t WHERE t.production_year > "
        "(SELECT MAX(t2.production_year) AS m FROM title AS t2 WHERE t2.id < 0)",
        expected_fql="project(filter_values(dbf.title, lambda tf: 'production_year' in tf and tf.production_year > aggregate(filter_values(dbf.title, Lt('id', 0)), m=Max('production_year')).result.m), 'id').result",
    ),
    Case(
        "where.scalar_subquery_aggregate_against_foreign_key",
        "SELECT mc.id FROM movie_companies mc "
        "WHERE mc.company_id = (SELECT COUNT(*) FROM company_name cn)",
        expected_fql="project(filter_values(dbf.movie_companies, lambda tf: 'company_id' in tf and tf.company_id.id == aggregate(dbf.company_name, _col_0=Count()).result._col_0), 'id').result",
    ),
    Case(
        "where.scalar_subquery_max_less_than",
        "SELECT t.title FROM title t "
        "WHERE t.production_year < (SELECT MAX(t2.production_year) FROM title t2)",
        expected_fql="project(filter_values(dbf.title, lambda tf: 'production_year' in tf and tf.production_year < aggregate(dbf.title, _col_0=Max('production_year')).result._col_0), 'title').result",
    ),
    # ------------------------------------------------------------------ #
    # FROM
    # ------------------------------------------------------------------ #
    Case(
        "from.derived_table",
        "SELECT s.title FROM (SELECT * FROM title) s",
        expected_fql="project(dbf.title, 'title').result",
    ),
    Case(
        "from.tablesample",
        "SELECT t.title FROM title t TABLESAMPLE (2 ROWS)",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "from.schema_qualified_table",
        "SELECT t.id FROM main.title t",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.SCHEMA_QUALIFIED_TABLE,
    ),
    Case(
        "from.alias_column_list",
        "SELECT x.a FROM kind_type AS x (a, b)",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.ALIAS_COLUMN_LIST,
    ),
    Case(
        "from.derived_table_filtered",
        "SELECT s.title FROM (SELECT t.title, t.production_year FROM title t "
        "WHERE t.production_year > 2005) s WHERE s.title LIKE 'The%'",
        expected_fql="project(filter_values(dbf.title, And(Gt('production_year', 2005), Like('title', 'The%'))), 'title').result",
    ),
    Case(
        "from.derived_table_renamed_column",
        "SELECT s.title FROM (SELECT t.production_year AS title FROM title t "
        "WHERE t.title LIKE 'The%') s",
        expected_fql="project(filter_values(dbf.title, Like('title', 'The%')), title='production_year').result",
    ),
    Case(
        "from.derived_table_joined",
        "SELECT s.title, kt.kind FROM (SELECT t.title, t.kind_id FROM title t "
        "WHERE t.production_year = 2003) s JOIN kind_type kt ON s.kind_id = kt.id",
        expected_fql="project(filter_values(dbf.title, And(Exists('kind_id'), Eq('production_year', 2003))), 'title', 'kind_id.kind').result",
    ),
    Case(
        "from.derived_table_aggregate",
        "SELECT s.production_year FROM (SELECT t.production_year, COUNT(*) AS c "
        "FROM title t GROUP BY t.production_year) s WHERE s.c > 1",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.CTE_NOT_INLINABLE,
    ),
    # ------------------------------------------------------------------ #
    # JOIN
    # ------------------------------------------------------------------ #
    Case(
        "join.single_hop",
        "SELECT t.title, kt.kind FROM title t JOIN kind_type kt ON t.kind_id = kt.id",
        expected_fql="project(filter_values(dbf.title, Exists('kind_id')), 'title', 'kind_id.kind').result",
    ),
    Case(
        "join.explicit_inner",
        "SELECT t.title, kt.kind FROM title t INNER JOIN kind_type kt "
        "ON t.kind_id = kt.id",
        expected_fql="project(filter_values(dbf.title, Exists('kind_id')), 'title', 'kind_id.kind').result",
    ),
    Case(
        "join.two_hops",
        "SELECT ci.id, t.title, n.name FROM cast_info ci "
        "JOIN title t ON ci.movie_id = t.id JOIN name n ON ci.person_id = n.id",
        expected_fql="project(filter_values(dbf.cast_info, And(Exists('movie_id'), Exists('person_id'))), 'id', 'movie_id.title', 'person_id.name').result",
    ),
    Case(
        "join.predicate_on_joined",
        "SELECT mc.note FROM movie_companies mc "
        "JOIN company_name cn ON mc.company_id = cn.id WHERE cn.country_code = '[us]'",
        expected_fql="project(filter_values(dbf.movie_companies, Eq('company_id__country_code', '[us]')), 'note').result",
    ),
    Case(
        "join.predicate_via_traversal",
        "SELECT t.title FROM title t JOIN kind_type kt ON t.kind_id = kt.id "
        "WHERE kt.kind = 'tv series'",
        expected_fql="project(filter_values(dbf.title, Eq('kind_id__kind', 'tv series')), 'title').result",
    ),
    Case(
        "join.implicit_comma",
        "SELECT mc.note FROM movie_companies mc, company_name cn "
        "WHERE mc.company_id = cn.id AND cn.name = 'Syncopy'",
        expected_fql="project(filter_values(dbf.movie_companies, Eq('company_id__name', 'Syncopy')), 'note').result",
    ),
    Case(
        "join.implicit_chain",
        "SELECT mc.id, cn.name FROM movie_companies mc, company_name cn, company_type "
        "ct WHERE mc.company_id = cn.id AND mc.company_type_id = ct.id "
        "AND ct.kind = 'distributors'",
        expected_fql="project(filter_values(dbf.movie_companies, And(Exists('company_id'), Eq('company_type_id__kind', 'distributors'))), 'id', 'company_id.name').result",
    ),
    Case(
        "join.where_or_across",
        "SELECT mc.id FROM movie_companies mc "
        "JOIN company_name cn ON mc.company_id = cn.id "
        "JOIN company_type ct ON mc.company_type_id = ct.id "
        "WHERE cn.country_code = '[gb]' OR ct.kind = 'distributors'",
        expected_fql="project(filter_values(dbf.movie_companies, And(Exists('company_id'), Exists('company_type_id'), Or(Eq('company_id__country_code', '[gb]'), Eq('company_type_id__kind', 'distributors')))), 'id').result",
    ),
    Case(
        "join.reference_off_the_join_in_an_or",
        "SELECT mc.note FROM title AS t, movie_companies AS mc, movie_info AS mi, "
        "title AS z WHERE mc.movie_id = t.id AND mi.movie_id = t.id "
        "AND t.episode_of_id = z.id AND (mc.note IS NULL OR z.title LIKE 'A%')",
        expected_fql="project(join(DBF({'t': dbf.title, 'mc': filter_values(dbf.movie_companies, And(Exists('movie_id__episode_of_id'), Or(Missing('note'), Like('movie_id__episode_of_id__title', 'A%')))).result, 'mi': dbf.movie_info})), 'mc.note').result",
    ),
    # the EXISTS has no correlation and is true, so it keeps all rows
    Case(
        "join.exists_in_on",
        "SELECT mc.note FROM movie_companies mc "
        "JOIN company_name cn ON mc.company_id = cn.id "
        "AND EXISTS (SELECT * FROM company_type ct WHERE ct.kind = 'distributors') "
        "WHERE cn.country_code = '[us]'",
        expected_fql="project(filter_values(filter_values(dbf.movie_companies, lambda tf: filter_values(dbf.company_type, Eq('kind', 'distributors')).result), Eq('company_id__country_code', '[us]')), 'note').result",
    ),
    Case(
        "join.ab_reversed_condition",
        "SELECT A.id, B.field FROM A JOIN B ON B.id = A.b_id",
        reaches=Stage.RENDER,
        expected_fql="project(filter_values(dbf.a, Exists('b_id')), 'id', 'b_id.field').result",
        dataset="join_graph",
    ),
    Case(
        "join.foreign_key_mapping_applied",
        "SELECT A.id, B.field FROM A JOIN B ON A.b_r_id = B.id",
        reaches=Stage.RENDER,
        expected_fql="project(filter_values(dbf.a, Exists('renamed')), 'id', 'renamed.field').result",
        dataset="join_graph",
    ),
    Case(
        "join.ab_root_flipped",
        "SELECT A.id, B.field FROM B JOIN A ON A.b_id = B.id",
        reaches=Stage.RENDER,
        expected_fql="project(filter_values(dbf.a, Exists('b_id')), 'id', 'b_id.field').result",
        dataset="join_graph",
    ),
    Case(
        "join.abc",
        "SELECT aa.id, bb.field, cc.name FROM A aa JOIN B bb ON aa.b_id = bb.id "
        "JOIN C cc ON bb.c_id = cc.id",
        reaches=Stage.RENDER,
        expected_fql="project(filter_values(dbf.a, Exists('b_id__c_id')), 'id', 'b_id.field', 'b_id.c_id.name').result",
        dataset="join_graph",
    ),
    Case(
        "join.abc_where_traversal",
        "SELECT A.* FROM A JOIN B ON A.b_id = B.id JOIN C ON B.c_id = C.id "
        "WHERE C.flag = true",
        reaches=Stage.RENDER,
        expected_fql="filter_values(dbf.a, Eq('b_id__c_id__flag', True)).result",
        dataset="join_graph",
    ),
    Case(
        "join.abab_where_two_aliases",
        "SELECT A.* FROM A JOIN B AS b0 ON A.b1_id = b0.id JOIN B AS b1 "
        "ON A.b2_id = b1.id WHERE b0.a = true OR b1.b = true",
        reaches=Stage.RENDER,
        expected_fql="filter_values(dbf.a, And(Exists('b1_id'), Exists('b2_id'), Or(Eq('b1_id__a', True), Eq('b2_id__b', True)))).result",
        dataset="join_graph",
    ),
    Case(
        "join.implicit_ab",
        "SELECT A.* FROM A, B WHERE A.b_id = B.id AND B.flag = true",
        reaches=Stage.RENDER,
        expected_fql="filter_values(dbf.a, Eq('b_id__flag', True)).result",
        dataset="join_graph",
    ),
    Case(
        "join.implicit_ab_reversed",
        "SELECT A.* FROM A, B WHERE B.id = A.b_id AND B.flag = true",
        reaches=Stage.RENDER,
        expected_fql="filter_values(dbf.a, Eq('b_id__flag', True)).result",
        dataset="join_graph",
    ),
    Case(
        "join.foreign_key_equality_condition",
        "SELECT A.* FROM A, B, C, D WHERE A.b_id = B.id AND A.c_id = C.id "
        "AND B.d_id = D.id AND C.d_id = D.id AND B.d_id = C.d_id",
        reaches=Stage.RENDER,
        expected_fql="filter_values(dbf.a, lambda tf: tf.c_id.d_id is tf.b_id.d_id).result",
        dataset="join_graph",
    ),
    Case(
        "join.column_column_predicate",
        "SELECT A.* FROM A, B WHERE A.b_id = B.id AND B.name = A.name",
        reaches=Stage.RENDER,
        expected_fql="filter_values(dbf.a, Eq('name', Ref('b_id__name'))).result",
        dataset="join_graph",
    ),
    Case(
        "join.edge_on_later_join",
        "SELECT A.id, D.name FROM A, D, C, B "
        "WHERE C.d_id = D.id AND B.c_id = C.id AND A.b_id = B.id",
        reaches=Stage.RENDER,
        expected_fql="project(filter_values(dbf.a, Exists('b_id__c_id__d_id')), 'id', 'b_id.c_id.d_id.name').result",
        dataset="join_graph",
    ),
    Case(
        "join.cycle_below_a_root",
        "SELECT at.id FROM aka_title at, title t1, title t2 WHERE at.movie_id = "
        "t1.id AND t1.episode_of_id = t2.id AND t2.episode_of_id = t1.id",
        expected_fql="project(filter_values(dbf.aka_title, lambda tf: tf.movie_id.episode_of_id.episode_of_id is tf.movie_id), 'id').result",
    ),
    Case(
        "join.multi_root",
        "SELECT A.id, B.field FROM A JOIN C ON A.c_id = C.id JOIN B ON B.c_id = C.id",
        reaches=Stage.RENDER,
        expected_fql="project(join(drop_reference(drop_reference(drop_reference(drop_reference(drop_reference(DBF({'a': dbf.a, 'c': dbf.c, 'b': dbf.b}), source='a', ref_key='b_id', target='b'), source='a', ref_key='renamed', target='b'), source='a', ref_key='b1_id', target='b'), source='a', ref_key='b2_id', target='b'), source='b', ref_key='a_id', target='a')), 'a.id', 'b.field').result",
        dataset="join_graph",
    ),
    Case(
        "join.multi_root_branching",
        "SELECT A.id, B.field, C.name FROM A JOIN B ON A.b_id = B.id "
        "JOIN C ON A.c_id = C.id JOIN B AS bb ON bb.c_id = C.id",
        reaches=Stage.RENDER,
        expected_fql="project(join(drop_reference(drop_reference(drop_reference(drop_reference(DBF({'a': filter_values(dbf.a, Exists('b_id')).result, 'c': dbf.c, 'bb': dbf.b}), source='a', ref_key='b_id', target='bb'), source='a', ref_key='renamed', target='bb'), source='a', ref_key='b1_id', target='bb'), source='a', ref_key='b2_id', target='bb')), 'a.id', 'a.b_id.field', 'a.c_id.name').result",
        dataset="join_graph",
    ),
    Case(
        "join.multi_root_self_join",
        "SELECT a1.id, a2.field FROM A AS a1, A AS a2, B "
        "WHERE a1.b_id = B.id AND a2.b_id = B.id",
        reaches=Stage.RENDER,
        expected_fql="project(join(DBF({'a1': dbf.a, 'a2': dbf.a, 'b': dbf.b})), 'a1.id', 'a2.field').result",
        dataset="join_graph",
    ),
    Case(
        "join.multi_root_equality",
        "SELECT A.id FROM A, B AS bb, C "
        "WHERE A.c_id = C.id AND bb.c_id = C.id AND A.num = bb.num",
        reaches=Stage.RENDER,
        expected_fql="project(filter_values(join(drop_reference(drop_reference(drop_reference(drop_reference(drop_reference(DBF({'a': dbf.a, 'bb': dbf.b, 'c': dbf.c}), source='a', ref_key='b_id', target='bb'), source='a', ref_key='renamed', target='bb'), source='a', ref_key='b1_id', target='bb'), source='a', ref_key='b2_id', target='bb'), source='bb', ref_key='a_id', target='a')), Eq('a__num', Ref('bb__num'))), 'a.id').result",
        dataset="join_graph",
    ),
    Case(
        "join.multi_root_subquery",
        "SELECT A.id FROM A, B AS bb, C "
        "WHERE A.c_id = C.id AND bb.c_id = C.id AND A.num IN (SELECT D.num FROM D)",
        reaches=Stage.RENDER,
        expected_fql="project(filter_values(join(drop_reference(drop_reference(drop_reference(drop_reference(drop_reference(DBF({'a': dbf.a, 'bb': dbf.b, 'c': dbf.c}), source='a', ref_key='b_id', target='bb'), source='a', ref_key='renamed', target='bb'), source='a', ref_key='b1_id', target='bb'), source='a', ref_key='b2_id', target='bb'), source='bb', ref_key='a_id', target='a')), lambda tf: 'num' in tf.a and tf.a.num in [x.value.num for x in dbf.d]), 'a.id').result",
        dataset="join_graph",
    ),
    Case(
        "join.multi_root_theta",
        "SELECT A.id FROM A, B AS bb, C "
        "WHERE A.c_id = C.id AND bb.c_id = C.id AND A.num > bb.num",
        reaches=Stage.RENDER,
        expected_fql="project(filter_values(join(drop_reference(drop_reference(drop_reference(drop_reference(drop_reference(DBF({'a': dbf.a, 'bb': dbf.b, 'c': dbf.c}), source='a', ref_key='b_id', target='bb'), source='a', ref_key='renamed', target='bb'), source='a', ref_key='b1_id', target='bb'), source='a', ref_key='b2_id', target='bb'), source='bb', ref_key='a_id', target='a')), Gt('a__num', Ref('bb__num'))), 'a.id').result",
        dataset="join_graph",
    ),
    Case(
        "join.multi_root_product",
        "SELECT A.id, B.field FROM A, B",
        reaches=Stage.RENDER,
        expected_fql="project(join(drop_reference(drop_reference(drop_reference(drop_reference(drop_reference(DBF({'a': dbf.a, 'b': dbf.b}), source='a', ref_key='b_id', target='b'), source='a', ref_key='renamed', target='b'), source='a', ref_key='b1_id', target='b'), source='a', ref_key='b2_id', target='b'), source='b', ref_key='a_id', target='a')), 'a.id', 'b.field').result",
        dataset="join_graph",
    ),
    Case(
        "join.multi_root_product_mixed",
        "SELECT A.id, B.field, C.name, D.label FROM A JOIN B ON A.b_id = B.id, C "
        "JOIN D ON C.d_id = D.id",
        reaches=Stage.RENDER,
        expected_fql="project(join(DBF({'a': filter_values(dbf.a, Exists('b_id')).result, 'c': filter_values(dbf.c, Exists('d_id')).result})), 'a.id', 'a.b_id.field', 'c.name', 'c.d_id.label').result",
        dataset="join_graph",
    ),
    Case(
        "join.multi_root_aliased",
        "SELECT A.id, B.field FROM A JOIN B ON A.b_id = B.id JOIN C "
        "ON A.c_id  = C.id JOIN B AS bb ON bb.c_id = C.id",
        reaches=Stage.RENDER,
        expected_fql="project(join(drop_reference(drop_reference(drop_reference(drop_reference(DBF({'a': filter_values(dbf.a, Exists('b_id')).result, 'c': dbf.c, 'bb': dbf.b}), source='a', ref_key='b_id', target='bb'), source='a', ref_key='renamed', target='bb'), source='a', ref_key='b1_id', target='bb'), source='a', ref_key='b2_id', target='bb')), 'a.id', 'a.b_id.field').result",
        dataset="join_graph",
    ),
    Case(
        "join.multi_root_roots_meeting_twice",
        "SELECT A.id FROM A, B, C, D WHERE A.c_id = C.id AND B.c_id = C.id "
        "AND A.d_id = D.id AND B.d_id = D.id",
        reaches=Stage.RENDER,
        expected_fql="project(filter_values(join(drop_reference(drop_reference(drop_reference(drop_reference(drop_reference(DBF({'a': dbf.a, 'b': dbf.b, 'c': dbf.c}), source='a', ref_key='b_id', target='b'), source='a', ref_key='renamed', target='b'), source='a', ref_key='b1_id', target='b'), source='a', ref_key='b2_id', target='b'), source='b', ref_key='a_id', target='a')), lambda tf: tf.b.d_id is tf.a.d_id), 'a.id').result",
        dataset="join_graph",
    ),
    Case(
        "join.multi_root_pushdown_gathers_on_one_root",
        "SELECT A.id FROM A, B AS bb, C "
        "WHERE A.c_id = C.id AND bb.c_id = C.id AND C.name = 'x' AND bb.num > 1",
        reaches=Stage.RENDER,
        expected_fql="project(join(drop_reference(DBF({'a': dbf.a, 'bb': filter_values(dbf.b, And(Gt('num', 1), Eq('c_id__name', 'x'))).result, 'c': dbf.c}), source='bb', ref_key='a_id', target='a')), 'a.id').result",
        dataset="join_graph",
    ),
    Case(
        "join.multi_root_tie_goes_to_first_root",
        "SELECT t.title FROM movie_companies mc JOIN title t "
        "ON mc.movie_id = t.id JOIN movie_info mi ON mi.movie_id = mc.movie_id "
        "WHERE t.title = 'The Matrix'",
        expected_fql="project(join(DBF({'mc': filter_values(dbf.movie_companies, Eq('movie_id__title', 'The Matrix')).result, 't': dbf.title, 'mi': dbf.movie_info})), 'mc.movie_id.title').result",
    ),
    Case(
        "join.multi_root_key_equality",
        "SELECT A.id FROM A, B, C WHERE A.c_id = C.id AND B.c_id = A.c_id",
        reaches=Stage.RENDER,
        expected_fql="project(join(drop_reference(drop_reference(drop_reference(drop_reference(drop_reference(DBF({'a': dbf.a, 'b': dbf.b, 'c': dbf.c}), source='a', ref_key='b_id', target='b'), source='a', ref_key='renamed', target='b'), source='a', ref_key='b1_id', target='b'), source='a', ref_key='b2_id', target='b'), source='b', ref_key='a_id', target='a')), 'a.id').result",
        dataset="join_graph",
    ),
    Case(
        "join.multi_root_key_equality_chain",
        "SELECT A.id FROM A, B AS b1, B AS b2, C "
        "WHERE b2.c_id = b1.c_id AND b1.c_id = A.c_id AND A.c_id = C.id",
        reaches=Stage.RENDER,
        expected_fql="project(join(DBF({'a': dbf.a, 'b1': dbf.b, 'b2': dbf.b, 'c': dbf.c})), 'a.id').result",
        dataset="join_graph",
    ),
    Case(
        "join.key_equality_within_one_root",
        "SELECT A.id FROM A JOIN B ON A.b_id = B.id JOIN C ON A.c_id = C.id "
        "WHERE B.c_id = A.c_id",
        reaches=Stage.RENDER,
        expected_fql="project(filter_values(dbf.a, lambda tf: tf.b_id.c_id is tf.c_id), 'id').result",
        dataset="join_graph",
    ),
    Case(
        "join.multi_root_key_equality_within_one_root",
        "SELECT A.id FROM A, B, B AS b2, C "
        "WHERE A.b_id = B.id AND A.c_id = C.id AND b2.c_id = C.id AND B.c_id = A.c_id",
        reaches=Stage.RENDER,
        expected_fql="project(join(drop_reference(drop_reference(drop_reference(drop_reference(DBF({'a': filter_values(dbf.a, lambda tf: tf.b_id.c_id is tf.c_id).result, 'b2': dbf.b, 'c': dbf.c}), source='a', ref_key='b_id', target='b2'), source='a', ref_key='renamed', target='b2'), source='a', ref_key='b1_id', target='b2'), source='a', ref_key='b2_id', target='b2')), 'a.id').result",
        dataset="join_graph",
    ),
    Case(
        "join.multi_root_key_equality_unjoined_target",
        "SELECT mc.note "
        "FROM movie_companies AS mc, movie_keyword AS mk "
        "WHERE mk.movie_id = mc.movie_id",
        expected_fql="project(join(DBF({'mc': dbf.movie_companies, 'mk': dbf.movie_keyword, 'title_0': dbf.title})), 'mc.note').result",
    ),
    # the EXISTS is true for each row; the case pins the alias name title_1
    Case(
        "join.provisional_alias_skips_an_enclosing_alias",
        "SELECT title_0.title FROM title title_0 WHERE EXISTS (SELECT mc.id "
        "FROM movie_companies mc, movie_info mi WHERE mc.movie_id = "
        "mi.movie_id)",
        expected_fql="project(filter_values(dbf.title, lambda tf: join(DBF({'mc': dbf.movie_companies, 'mi': dbf.movie_info, 'title_1': dbf.title})).result), 'title').result",
    ),
    Case(
        "join.key_equality_without_target_alias",
        "SELECT at.id FROM aka_title at WHERE at.movie_id = at.episode_of_id",
        expected_fql="project(filter_values(dbf.aka_title, lambda tf: tf.movie_id is tf.episode_of_id), 'id').result",
    ),
    Case(
        "join.key_equality_chain_without_target_alias",
        "SELECT A.id FROM A WHERE A.b_id = A.b1_id AND A.b1_id = A.b2_id",
        reaches=Stage.RENDER,
        expected_fql="project(filter_values(filter_values(dbf.a, lambda tf: tf.b2_id is tf.b1_id), lambda tf: tf.b_id is tf.b1_id), 'id').result",
        dataset="join_graph",
    ),
    # at.kind_id = kt.id keeps all rows: each aka_title has the kind of its title
    Case(
        "join.multi_root_upstream_hub_first",
        "SELECT ci.id FROM kind_type kt, cast_info ci, aka_title at, title t "
        "WHERE ci.movie_id = t.id AND at.movie_id = t.id AND t.kind_id = kt.id "
        "AND at.kind_id = kt.id",
        expected_fql="project(join(drop_reference(DBF({'ci': dbf.cast_info, 'at': filter_values(dbf.aka_title, lambda tf: tf.movie_id.kind_id is tf.kind_id).result, 't': dbf.title}), source='at', ref_key='episode_of_id', target='t')), 'ci.id').result",
    ),
    Case(
        "join.multi_root_later_hub_with_the_larger_reach",
        "SELECT mi.id FROM movie_info AS mi, movie_info_idx AS mii, movie_keyword AS "
        "mk, info_type AS it, title AS t WHERE mi.info_type_id = it.id "
        "AND mii.info_type_id = it.id AND mii.movie_id = t.id "
        "AND mk.movie_id = t.id AND mi.movie_id = t.id",
        expected_fql="project(filter_values(join(DBF({'mi': dbf.movie_info, 'mii': dbf.movie_info_idx, 'mk': dbf.movie_keyword, 't': dbf.title})), lambda tf: tf.mii.info_type_id is tf.mi.info_type_id), 'mi.id').result",
    ),
    Case(
        "join.multi_root_provisional_hub_with_the_larger_reach",
        "SELECT mi.id FROM movie_info AS mi, movie_info_idx AS mii, movie_keyword AS "
        "mk, info_type AS it WHERE mi.movie_id = mii.movie_id "
        "AND mii.movie_id = mk.movie_id AND mi.info_type_id = it.id "
        "AND mii.info_type_id = it.id",
        expected_fql="project(filter_values(join(DBF({'mi': dbf.movie_info, 'mii': dbf.movie_info_idx, 'mk': dbf.movie_keyword, 'title_0': dbf.title})), lambda tf: tf.mii.info_type_id is tf.mi.info_type_id), 'mi.id').result",
    ),
    Case(
        "join.multi_root_upstream_hub_before_the_larger_reach",
        "SELECT l.l_linenumber, ps.ps_availqty, c.c_name FROM lineitem AS l, "
        "partsupp AS ps, supplier AS s, nation AS n, customer AS c "
        "WHERE l.l_suppkey = s.s_suppkey AND ps.ps_suppkey = s.s_suppkey "
        "AND s.s_nationkey = n.n_nationkey AND c.c_nationkey = n.n_nationkey "
        "AND l.l_linenumber = 7 AND ps.ps_availqty < 20 AND c.c_custkey < 5",
        expected_fql="project(join(DBF({'l': filter_values(dbf.lineitem, Eq('l_linenumber', 7)).result, 'ps': filter_values(dbf.partsupp, Lt('ps_availqty', 20)).result, 's': dbf.supplier, 'n': dbf.nation, 'c': filter_values(dbf.customer, Lt('c_custkey', 5)).result})), 'l.l_linenumber', 'ps.ps_availqty', 'c.c_name').result",
        dataset="tpch",
    ),
    Case(
        "join.nullable_reference_without_a_read_through_it",
        "SELECT t.title FROM title AS t, title AS t2 WHERE t.episode_of_id = t2.id",
        expected_fql="project(filter_values(dbf.title, Exists('episode_of_id')), 'title').result",
    ),
    Case(
        "join.nullable_reference_with_a_read_through_it",
        "SELECT t.title FROM title AS t, title AS t2 "
        "WHERE t.episode_of_id = t2.id AND t2.production_year > 2011",
        expected_fql="project(filter_values(dbf.title, Gt('episode_of_id__production_year', 2011)), 'title').result",
    ),
    Case(
        "join.multi_root_identity_inside_the_second_root",
        "SELECT A.id FROM A AS a2, A, C, B, D WHERE a2.d_id = D.id AND A.c_id = "
        "C.id AND A.b_id = B.id AND C.d_id = D.id AND B.d_id = D.id",
        reaches=Stage.RENDER,
        expected_fql="project(join(DBF({'a2': dbf.a, 'a': filter_values(dbf.a, lambda tf: tf.c_id.d_id is tf.b_id.d_id).result, 'b': dbf.b, 'd': dbf.d})), 'a.id').result",
        dataset="join_graph",
    ),
    Case(
        "join.multi_root_cycle_identity_into_the_root_of_its_tuple",
        "SELECT s.id FROM A AS s, A AS x, B AS r, A AS s2 WHERE s.a_id = x.id "
        "AND x.b_id = r.id AND s2.b1_id = r.id AND r.a_id = x.id AND s2.num = 1",
        reaches=Stage.RENDER,
        expected_fql="project(join(DBF({'s': filter_values(dbf.a, lambda tf: tf.a_id.b_id.a_id is tf.a_id).result, 'x': dbf.a, 'r': dbf.b, 's2': filter_values(dbf.a, Eq('num', 1)).result})), 's.id').result",
        dataset="join_graph",
    ),
    # the year filter keeps all rows: only title 1 has a link and keywords
    Case(
        "join.multi_root_hub_filter_and_parallel_reference",
        "SELECT t.title, k.keyword "
        "FROM movie_link AS ml, title AS t, movie_keyword AS mk, keyword AS k "
        "WHERE ml.linked_movie_id = t.id AND mk.movie_id = t.id "
        "AND mk.keyword_id = k.id AND t.production_year < 2010",
        expected_fql="project(join(drop_reference(DBF({'ml': dbf.movie_link, 't': dbf.title, 'mk': filter_values(dbf.movie_keyword, And(Exists('keyword_id'), Lt('movie_id__production_year', 2010))).result}), source='ml', ref_key='movie_id', target='t')), 'ml.linked_movie_id.title', 'mk.keyword_id.keyword').result",
    ),
    Case(
        "join.multi_root_root_filters",
        "SELECT mc.note, mi_idx.info "
        "FROM movie_companies AS mc, movie_info_idx AS mi_idx, title AS t, info_type "
        "AS it WHERE mc.movie_id = t.id AND mi_idx.movie_id = t.id "
        "AND mi_idx.info_type_id = it.id AND it.info = 'rating' "
        "AND mc.note IS NOT NULL",
        expected_fql="project(join(DBF({'mc': filter_values(dbf.movie_companies, Exists('note')).result, 'mi_idx': filter_values(dbf.movie_info_idx, Eq('info_type_id__info', 'rating')).result, 't': dbf.title})), 'mc.note', 'mi_idx.info').result",
    ),
    Case(
        "join.multi_root_cross_root_condition",
        "SELECT mc.note, k.keyword FROM movie_companies AS mc, movie_keyword AS mk, "
        "title AS t, keyword AS k WHERE mc.movie_id = t.id AND mk.movie_id = t.id "
        "AND mk.keyword_id = k.id AND mc.id < mk.id",
        expected_fql="project(filter_values(join(DBF({'mc': dbf.movie_companies, 'mk': filter_values(dbf.movie_keyword, Exists('keyword_id')).result, 't': dbf.title})), Lt('mc__id', Ref('mk__id'))), 'mc.note', 'mk.keyword_id.keyword').result",
    ),
    Case(
        "join.multi_root_enclosing_conjunct_pushed_into_a_root",
        "SELECT t.title FROM title AS t WHERE EXISTS (SELECT mc.id "
        "FROM movie_companies AS mc, movie_info AS mi, title AS t2 "
        "WHERE mc.movie_id = t2.id AND mi.movie_id = t2.id "
        "AND t.production_year > 2000)",
        expected_fql="project(filter_values(dbf.title, lambda tf: join(DBF({'mc': filter_values(dbf.movie_companies, lambda tf1: 'production_year' in tf and tf.production_year > 2000).result, 'mi': dbf.movie_info, 't2': dbf.title})).result), 'title').result",
    ),
    Case(
        "join.multi_root_key_equality_joined",
        "SELECT mc.note, k.keyword "
        "FROM movie_companies AS mc, movie_keyword AS mk, title AS t, keyword AS k "
        "WHERE mc.movie_id = t.id AND mk.movie_id = mc.movie_id "
        "AND mk.keyword_id = k.id",
        expected_fql="project(join(DBF({'mc': dbf.movie_companies, 'mk': filter_values(dbf.movie_keyword, Exists('keyword_id')).result, 't': dbf.title})), 'mc.note', 'mk.keyword_id.keyword').result",
    ),
    # empty for any data: both foreign keys equal `t.id`
    Case(
        "join.multi_root_key_inequality_joined",
        "SELECT mc.note FROM movie_companies AS mc JOIN title t "
        "ON mc.movie_id = t.id JOIN movie_info AS mi ON mi.movie_id = t.id "
        "WHERE mc.movie_id != mi.movie_id",
        expected_fql="project(filter_values(join(DBF({'mc': dbf.movie_companies, 't': dbf.title, 'mi': dbf.movie_info})), lambda tf: 'movie_id' not in tf.mc or 'movie_id' not in tf.mi or tf.mc.movie_id is not tf.mi.movie_id), 'mc.note').result",
    ),
    Case(
        "join.composite_foreign_key_through_hub",
        "SELECT COUNT(*) AS c FROM lineitem AS l, partsupp AS ps "
        "WHERE l.l_partkey = ps.ps_partkey AND l.l_suppkey = ps.ps_suppkey",
        expected_fql="aggregate(filter_values(join(DBF({'l': dbf.lineitem, 'ps': dbf.partsupp, 'part_0': dbf.part})), lambda tf: tf.ps.ps_suppkey is tf.l.l_suppkey), c=Count()).result",
        dataset="tpch",
    ),
    Case(
        "join.diamond_without_agreement",
        "SELECT cc.id FROM complete_cast cc "
        "JOIN comp_cast_type cct ON cc.subject_id = cct.id AND cc.status_id = cct.id",
        expected_fql="project(filter_values(dbf.complete_cast, lambda tf: tf.subject_id is tf.status_id), 'id').result",
    ),
    Case(
        "join.diamond_agreement_in_where",
        "SELECT at.id FROM aka_title at, title t "
        "WHERE at.movie_id = t.id AND at.episode_of_id = t.id "
        "AND at.movie_id = at.episode_of_id",
        expected_fql="project(filter_values(dbf.aka_title, lambda tf: tf.movie_id is tf.episode_of_id), 'id').result",
    ),
    Case(
        "join.diamond_on_with_agreement_in_where",
        "SELECT at.id, t.title FROM aka_title at JOIN title t "
        "ON at.movie_id = t.id AND at.episode_of_id = t.id "
        "WHERE at.movie_id = at.episode_of_id",
        expected_fql="project(filter_values(dbf.aka_title, lambda tf: tf.movie_id is tf.episode_of_id), 'id', 'episode_of_id.title').result",
    ),
    Case(
        "join.diamond_agreement_between_filters",
        "SELECT at.id FROM aka_title AS at, title AS t WHERE at.movie_id = t.id "
        "AND at.episode_of_id = t.id AND at.production_year > 2003 "
        "AND at.movie_id = at.episode_of_id AND at.title <> 'Origen'",
        expected_fql="project(filter_values(filter_values(dbf.aka_title, lambda tf: tf.movie_id is tf.episode_of_id), And(Gt('production_year', 2003), Not(Eq('title', 'Origen')))), 'id').result",
    ),
    Case(
        "join.diamond_in_on_before_the_filters",
        "SELECT at.id FROM aka_title AS at JOIN title AS t ON at.movie_id = t.id "
        "AND at.episode_of_id = t.id AND at.production_year > 2003 "
        "WHERE at.title <> 'Origen'",
        expected_fql="project(filter_values(filter_values(dbf.aka_title, lambda tf: tf.movie_id is tf.episode_of_id), And(Gt('production_year', 2003), Not(Eq('title', 'Origen')))), 'id').result",
    ),
    Case(
        "join.diamond_agreement_in_on_and_where",
        "SELECT at.id FROM aka_title AS at JOIN title AS t ON at.movie_id = t.id "
        "AND at.episode_of_id = t.id AND at.movie_id = at.episode_of_id "
        "WHERE at.episode_of_id = at.movie_id AND at.production_year > 2003",
        expected_fql="project(filter_values(filter_values(dbf.aka_title, lambda tf: tf.movie_id is tf.episode_of_id), Gt('production_year', 2003)), 'id').result",
    ),
    Case(
        "join.edge_restated_in_a_later_on",
        "SELECT at.id, kt.kind FROM aka_title at JOIN title t "
        "ON at.movie_id = t.id JOIN kind_type kt ON t.kind_id = kt.id "
        "AND at.movie_id = t.id",
        expected_fql="project(filter_values(dbf.aka_title, Exists('movie_id__kind_id')), 'id', 'movie_id.kind_id.kind').result",
    ),
    Case(
        "join.diamond_agreement_upstream",
        "SELECT at.id, kt.kind FROM aka_title at, title t1, title t2, kind_type kt "
        "WHERE at.movie_id = t1.id AND at.episode_of_id = t2.id "
        "AND t1.kind_id = kt.id AND t2.kind_id = kt.id "
        "AND at.movie_id = at.episode_of_id",
        expected_fql="project(filter_values(filter_values(dbf.aka_title, lambda tf: tf.episode_of_id.kind_id is tf.movie_id.kind_id), lambda tf: tf.episode_of_id is tf.movie_id), 'id', 'movie_id.kind_id.kind').result",
    ),
    # t1.kind_id = t2.kind_id keeps all rows: both joins to kt imply it
    Case(
        "join.diamond_agreement_at_last_hop",
        "SELECT at.id, kt.kind FROM aka_title at, title t1, title t2, kind_type kt "
        "WHERE at.movie_id = t1.id AND at.episode_of_id = t2.id "
        "AND t1.kind_id = kt.id AND t2.kind_id = kt.id AND t1.kind_id = t2.kind_id",
        expected_fql="project(filter_values(dbf.aka_title, lambda tf: tf.episode_of_id.kind_id is tf.movie_id.kind_id), 'id', 'movie_id.kind_id.kind').result",
    ),
    Case(
        "join.diamond_two_hops_without_agreement",
        "SELECT at.id, kt.kind FROM aka_title at, title t1, title t2, kind_type kt "
        "WHERE at.movie_id = t1.id AND at.episode_of_id = t2.id "
        "AND t1.kind_id = kt.id AND t2.kind_id = kt.id",
        expected_fql="project(filter_values(dbf.aka_title, lambda tf: tf.episode_of_id.kind_id is tf.movie_id.kind_id), 'id', 'movie_id.kind_id.kind').result",
    ),
    # t1 and t2 read the same reference, so their identity keeps all rows
    Case(
        "join.two_aliases_on_one_path_trivial_identity",
        "SELECT at.id, kt.kind FROM aka_title AS at, title AS t1, title AS t2, "
        "kind_type AS kt WHERE at.movie_id = t1.id AND at.movie_id = t2.id "
        "AND t1.kind_id = kt.id AND t2.kind_id = kt.id",
        expected_fql="project(filter_values(dbf.aka_title, And(Exists('movie_id'), Exists('movie_id__kind_id'))), 'id', 'movie_id.kind_id.kind').result",
    ),
    Case(
        "join.identity_restated_at_a_second_hub",
        "SELECT at.id FROM aka_title AS at, title AS t1, title AS t2 "
        "WHERE at.movie_id = t1.id AND at.episode_of_id = t1.id "
        "AND at.movie_id = t2.id AND at.episode_of_id = t2.id",
        expected_fql="project(filter_values(dbf.aka_title, lambda tf: tf.movie_id is tf.episode_of_id), 'id').result",
    ),
    Case(
        "join.diamond_upstream_agreement_other_reference",
        "SELECT A.id FROM A, A AS x1, A AS x2, B AS k WHERE A.a1_id = x1.id "
        "AND A.a2_id = x2.id AND x1.b_id = k.id AND x2.b1_id = k.id "
        "AND A.a1_id = A.a2_id",
        reaches=Stage.RENDER,
        expected_fql="project(filter_values(filter_values(dbf.a, lambda tf: tf.a2_id.b1_id is tf.a1_id.b_id), lambda tf: tf.a2_id is tf.a1_id), 'id').result",
        dataset="join_graph",
    ),
    Case(
        "join.diamond_agreement_transitive",
        "SELECT A.id FROM A, B WHERE A.b_id = B.id AND A.b1_id = B.id "
        "AND A.b2_id = B.id AND A.b_id = A.b1_id AND A.b1_id = A.b2_id",
        reaches=Stage.RENDER,
        expected_fql="project(filter_values(filter_values(dbf.a, lambda tf: tf.b2_id is tf.b1_id), lambda tf: tf.b_id is tf.b1_id), 'id').result",
        dataset="join_graph",
    ),
    Case(
        "join.diamond_agreement_incomplete",
        "SELECT A.id FROM A, B WHERE A.b_id = B.id AND A.b1_id = B.id "
        "AND A.b2_id = B.id AND A.b_id = A.b1_id",
        reaches=Stage.RENDER,
        expected_fql="project(filter_values(filter_values(dbf.a, lambda tf: tf.b2_id is tf.b1_id), lambda tf: tf.b_id is tf.b1_id), 'id').result",
        dataset="join_graph",
    ),
    Case(
        "join.diamond_derived_agreement_does_not_chain",
        "SELECT A.id FROM A, A AS x1, A AS x2, A AS x3, B AS k "
        "WHERE A.a_id = x1.id AND A.a1_id = x2.id AND A.a2_id = x3.id "
        "AND x1.b_id = k.id AND x2.b_id = k.id AND x3.b_id = k.id "
        "AND A.a_id = A.a1_id AND x2.b_id = x3.b_id",
        reaches=Stage.RENDER,
        expected_fql="project(filter_values(filter_values(filter_values(dbf.a, lambda tf: tf.a1_id.b_id is tf.a_id.b_id), lambda tf: tf.a2_id.b_id is tf.a_id.b_id), lambda tf: tf.a1_id is tf.a_id), 'id').result",
        dataset="join_graph",
    ),
    Case(
        "join.multi_root_roots_meeting_twice_executed",
        "SELECT t.title FROM cast_info ci1, cast_info ci2, title t, name n "
        "WHERE ci1.movie_id = t.id AND ci2.movie_id = t.id "
        "AND ci1.person_id = n.id AND ci2.person_id = n.id",
        expected_fql="project(filter_values(join(DBF({'ci1': dbf.cast_info, 'ci2': dbf.cast_info, 't': dbf.title})), lambda tf: tf.ci2.person_id is tf.ci1.person_id), 'ci1.movie_id.title').result",
    ),
    Case(
        "join.self_loop_in_where",
        "SELECT t.title FROM title t WHERE t.episode_of_id = t.id",
        expected_fql="project(filter_values(dbf.title, lambda tf: tf.episode_of_id is tf), 'title').result",
    ),
    # true for each row by design: the equality is no join condition
    Case(
        "join.foreign_key_equated_with_itself",
        "SELECT mc.id FROM movie_companies mc WHERE mc.movie_id = mc.movie_id",
        expected_fql="project(filter_values(dbf.movie_companies, lambda tf: 'movie_id' in tf and tf.movie_id is tf.movie_id), 'id').result",
    ),
    Case(
        "join.self_loop_and_diamond_agreement",
        "SELECT at.id FROM aka_title AS at, title AS t WHERE t.episode_of_id = "
        "t.id AND at.movie_id = t.id AND at.episode_of_id = t.id AND "
        "at.movie_id = at.episode_of_id",
        expected_fql="project(filter_values(filter_values(dbf.aka_title, lambda tf: tf.movie_id is tf.episode_of_id), lambda tf: tf.episode_of_id.episode_of_id is tf.episode_of_id), 'id').result",
    ),
    Case(
        "join.two_alias_cycle_in_where",
        "SELECT t1.title FROM title t1, title t2 "
        "WHERE t1.episode_of_id = t2.id AND t2.episode_of_id = t1.id",
        expected_fql="project(filter_values(dbf.title, lambda tf: tf.episode_of_id.episode_of_id is tf), 'title').result",
    ),
    Case(
        "join.correlated_foreign_key_equality",
        "SELECT t.title FROM title t WHERE EXISTS "
        "(SELECT * FROM aka_title at WHERE at.movie_id = t.episode_of_id)",
        expected_fql="project(filter_values(dbf.title, lambda tf: filter_values(dbf.aka_title, lambda tf1: 'movie_id' in tf1 and 'episode_of_id' in tf and (tf1.movie_id is tf.episode_of_id)).result), 'title').result",
    ),
    Case(
        "join.multi_root_hub_self_reference",
        "SELECT mc.note, mi.info FROM movie_companies mc, movie_info mi, title t "
        "WHERE mc.movie_id = t.id AND mi.movie_id = t.id",
        expected_fql="project(join(DBF({'mc': dbf.movie_companies, 'mi': dbf.movie_info, 't': dbf.title})), 'mc.note', 'mi.info').result",
    ),
    Case(
        "join.multi_root_hub_restated_key_equality",
        "SELECT mc.id FROM movie_companies AS mc, movie_info AS mi, title AS t "
        "WHERE mc.movie_id = t.id AND mi.movie_id = t.id AND mc.movie_id = "
        "mi.movie_id",
        expected_fql="project(join(DBF({'mc': dbf.movie_companies, 'mi': dbf.movie_info, 't': dbf.title})), 'mc.id').result",
    ),
    Case(
        "join.self_reference_key_collision",
        "SELECT at.title, mc.note FROM aka_title at, title t, movie_companies mc "
        "WHERE at.episode_of_id = t.id AND mc.movie_id = t.id",
        expected_fql="project(join(drop_reference(DBF({'at': dbf.aka_title, 't': dbf.title, 'mc': dbf.movie_companies}), source='at', ref_key='movie_id', target='t')), 'at.title', 'mc.note').result",
    ),
    # the comparison is a filter over the key values, so no reference links the tables
    Case(
        "join.non_equality",
        "SELECT mi.id FROM movie_info mi JOIN title t ON mi.movie_id > t.id",
        expected_fql="project(filter_values(join(drop_reference(DBF({'mi': dbf.movie_info, 't': dbf.title}), source='mi', ref_key='movie_id', target='t')), Gt('mi__movie_id__id', Ref('t__id'))), 'mi.id').result",
        reaches=Stage.RENDER,
        expected_limitation=Limitation.CARTESIAN_PRODUCT,
    ),
    Case(
        "join.aliased_relation_twice",
        "SELECT t1.title AS first_movie, t2.production_year AS second_year "
        "FROM movie_link AS ml, title AS t1, title AS t2, "
        "movie_companies AS mc1, movie_companies AS mc2 "
        "WHERE ml.movie_id = t1.id AND ml.linked_movie_id = t2.id "
        "AND mc1.movie_id = t1.id AND mc2.movie_id = t2.id",
        reaches=Stage.RENDER,
        expected_fql="project(join(DBF({'ml': dbf.movie_link, 't1': dbf.title, 't2': dbf.title, 'mc1': dbf.movie_companies, 'mc2': dbf.movie_companies})), first_movie='ml.movie_id.title', second_year='ml.linked_movie_id.production_year').result",
        expected_limitation=Limitation.ALIASED_RELATION,
    ),
    Case(
        "join.multi_root_literal",
        "SELECT mi.id FROM movie_info mi JOIN title t ON mi.movie_id = 1",
        expected_fql="project(join(drop_reference(DBF({'mi': filter_values(dbf.movie_info, Eq('movie_id__id', 1)).result, 't': dbf.title}), source='mi', ref_key='movie_id', target='t')), 'mi.id').result",
        reaches=Stage.RENDER,
        expected_limitation=Limitation.CARTESIAN_PRODUCT,
    ),
    Case(
        "join.multi_root_non_equality",
        "SELECT title.id FROM title, name WHERE title.id > name.id",
        reaches=Stage.RENDER,
        expected_fql="project(filter_values(join(DBF({'title': dbf.title, 'name': dbf.name})), Lt('name__id', Ref('title__id'))), 'title.id').result",
        expected_limitation=Limitation.CARTESIAN_PRODUCT,
    ),
    Case(
        "join.multi_root_key_equality_different_targets",
        "SELECT A.id FROM A, B, C WHERE A.c_id = C.id AND B.d_id = A.c_id",
        expected_fql="project(filter_values(join(drop_reference(drop_reference(drop_reference(drop_reference(DBF({'a': filter_values(dbf.a, Exists('c_id')).result, 'b': dbf.b}), source='a', ref_key='b_id', target='b'), source='a', ref_key='renamed', target='b'), source='a', ref_key='b1_id', target='b'), source='a', ref_key='b2_id', target='b')), Eq('a__c_id__id', Ref('b__d_id__id'))), 'a.id').result",
        reaches=Stage.RENDER,
        dataset="join_graph",
    ),
    Case(
        "join.left_outer",
        "SELECT t.title, mi.info FROM title t LEFT JOIN movie_info mi "
        "ON mi.movie_id = t.id",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.OUTER_JOIN,
    ),
    # the FQL renders, then join() refuses a product: the shared column id is no
    # reference
    Case(
        "join.natural",
        "SELECT t.title FROM title t NATURAL JOIN movie_info mi",
        reaches=Stage.RENDER,
        expected_fql="project(filter_values(join(drop_reference(DBF({'t': dbf.title, 'mi': dbf.movie_info}), source='mi', ref_key='movie_id', target='t')), Eq('mi__id', Ref('t__id'))), 't.title').result",
        expected_limitation=Limitation.CARTESIAN_PRODUCT,
    ),
    Case(
        "join.natural_star",
        "SELECT * FROM title t NATURAL JOIN movie_info mi",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.UNSUPPORTED_EXPRESSION,
    ),
    # OUTER_JOIN covers each join that is not a plain inner join, also this one
    Case(
        "join.natural_without_known_columns",
        "SELECT * FROM A NATURAL JOIN B",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.OUTER_JOIN,
        dataset="join_graph",
    ),
    # OUTER_JOIN covers each join that is not a plain inner join, also this one
    Case(
        "join.natural_without_shared_columns",
        "SELECT n_name FROM nation NATURAL JOIN region",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.OUTER_JOIN,
        dataset="tpch",
    ),
    Case(
        "join.foreign_key_to_non_key",
        "SELECT mi.id, t.title FROM movie_info mi JOIN title t "
        "ON mi.movie_id = t.production_year",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.FOREIGN_KEY_AS_VALUE,
    ),
    Case(
        "join.foreign_key_to_non_key_reversed",
        "SELECT mi.id, t.title FROM movie_info mi JOIN title t "
        "ON t.production_year = mi.movie_id",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.FOREIGN_KEY_AS_VALUE,
    ),
    Case(
        "join.foreign_key_into_another_table",
        "SELECT mi.id FROM movie_info mi JOIN title t ON mi.info_type_id = t.id",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.FOREIGN_KEY_AS_VALUE,
    ),
    Case(
        "join.multi_root_product_executed",
        "SELECT kt.kind, rt.role FROM kind_type kt, role_type rt",
        reaches=Stage.RENDER,
        expected_fql="project(join(DBF({'kt': dbf.kind_type, 'rt': dbf.role_type})), 'kt.kind', 'rt.role').result",
        expected_limitation=Limitation.CARTESIAN_PRODUCT,
    ),
    Case(
        "join.cross_executed",
        "SELECT kt.kind, rt.role FROM kind_type kt CROSS JOIN role_type rt",
        reaches=Stage.RENDER,
        expected_fql="project(join(DBF({'kt': dbf.kind_type, 'rt': dbf.role_type})), 'kt.kind', 'rt.role').result",
        expected_limitation=Limitation.CARTESIAN_PRODUCT,
    ),
    Case(
        "join.cross_after_reference",
        "SELECT t.title, kt.kind, rt.role FROM title t JOIN kind_type kt "
        "ON t.kind_id = kt.id CROSS JOIN role_type rt",
        reaches=Stage.RENDER,
        expected_fql="project(join(DBF({'t': filter_values(dbf.title, Exists('kind_id')).result, 'rt': dbf.role_type})), 't.title', 't.kind_id.kind', 'rt.role').result",
        expected_limitation=Limitation.CARTESIAN_PRODUCT,
    ),
    Case(
        "join.using_plain_columns",
        "SELECT t.title FROM title t JOIN kind_type kt USING (id)",
        reaches=Stage.RENDER,
        expected_fql="project(filter_values(join(drop_reference(DBF({'t': dbf.title, 'kt': dbf.kind_type}), source='t', ref_key='kind_id', target='kt')), Eq('kt__id', Ref('t__id'))), 't.title').result",
        expected_limitation=Limitation.CARTESIAN_PRODUCT,
    ),
    Case(
        "join.semi",
        "SELECT t.title FROM title t SEMI JOIN kind_type kt ON t.kind_id = kt.id",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "join.or_shared_join_condition",
        "SELECT t.title, kt.kind FROM title t, kind_type kt "
        "WHERE (t.kind_id = kt.id AND t.production_year = 2003) "
        "OR (t.kind_id = kt.id AND t.production_year = 2016)",
        expected_fql="project(filter_values(dbf.title, And(Exists('kind_id'), Or(Eq('production_year', 2003), Eq('production_year', 2016)))), 'title', 'kind_id.kind').result",
    ),
    Case(
        "join.right_outer",
        "SELECT t.title, mi.info FROM title t RIGHT JOIN movie_info mi "
        "ON mi.movie_id = t.id",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.OUTER_JOIN,
    ),
    Case(
        "join.full_outer",
        "SELECT t.title, mi.info FROM title t FULL OUTER JOIN movie_info mi "
        "ON mi.movie_id = t.id",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.OUTER_JOIN,
    ),
    Case(
        "join.natural_left",
        "SELECT t.title FROM title t NATURAL LEFT JOIN movie_info mi",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.OUTER_JOIN,
    ),
    Case(
        "join.in_list_on_joined_column",
        "SELECT t.title FROM title t JOIN kind_type kt ON t.kind_id = kt.id "
        "WHERE kt.kind IN ('movie', 'episode')",
        expected_fql="project(filter_values(dbf.title, In('kind_id__kind', ['movie', 'episode'])), 'title').result",
    ),
    Case(
        "join.three_tables_filter_on_last",
        "SELECT mc.id FROM movie_companies mc JOIN title t ON mc.movie_id = t.id "
        "JOIN kind_type kt ON t.kind_id = kt.id WHERE kt.kind = 'episode'",
        expected_fql="project(filter_values(dbf.movie_companies, Eq('movie_id__kind_id__kind', 'episode')), 'id').result",
    ),
    # ------------------------------------------------------------------ #
    # WITH CTEs
    # ------------------------------------------------------------------ #
    Case(
        "cte.inlined",
        "WITH cct AS (SELECT id, kind FROM comp_cast_type "
        "WHERE kind <> 'crew') "
        "SELECT complete_cast.id, subject.kind FROM complete_cast "
        "JOIN cct AS subject ON complete_cast.subject_id = subject.id",
        expected_fql="project(filter_values(dbf.complete_cast, And(Exists('subject_id'), Not(Eq('subject_id__kind', 'crew')))), 'id', 'subject_id.kind').result",
    ),
    Case(
        "cte.inlined_join_order_reversed",
        "WITH cct AS (SELECT id, kind FROM comp_cast_type "
        "WHERE kind <> 'crew') "
        "SELECT cc.id, cct.kind FROM cct "
        "JOIN complete_cast AS cc ON cc.subject_id = cct.id",
        expected_fql="project(filter_values(dbf.complete_cast, And(Exists('subject_id'), Not(Eq('subject_id__kind', 'crew')))), 'id', 'subject_id.kind').result",
    ),
    Case(
        "cte.referenced_twice",
        "WITH cct AS (SELECT id, kind FROM comp_cast_type "
        "WHERE kind NOT IN ('crew', 'complete+verified')) "
        "SELECT complete_cast.id, subject.kind FROM complete_cast "
        "JOIN cct AS subject ON complete_cast.subject_id = subject.id "
        "JOIN cct AS status ON complete_cast.status_id = status.id",
        expected_fql="project(filter_values(dbf.complete_cast, And(Exists('subject_id'), Exists('status_id'), Not(In('subject_id__kind', ['crew', 'complete+verified'])), Not(In('status_id__kind', ['crew', 'complete+verified'])))), 'id', 'subject_id.kind').result",
    ),
    Case(
        "cte.two_ctes",
        "WITH cct1 AS (SELECT id, kind FROM comp_cast_type "
        "WHERE kind <> 'crew'), cct2 AS (SELECT id, kind FROM comp_cast_type "
        "WHERE kind <> 'complete+verified') "
        "SELECT complete_cast.id, subject.kind FROM complete_cast "
        "JOIN cct1 AS subject ON complete_cast.subject_id = subject.id "
        "JOIN cct2 AS status ON complete_cast.status_id = status.id",
        expected_fql="project(filter_values(dbf.complete_cast, And(Exists('subject_id'), Exists('status_id'), Not(Eq('subject_id__kind', 'crew')), Not(Eq('status_id__kind', 'complete+verified')))), 'id', 'subject_id.kind').result",
    ),
    Case(
        "cte.two_ctes_chain",
        "WITH t1 AS (SELECT title.title AS title FROM title "
        "WHERE title.production_year > 2010), t2 AS (SELECT t1.title AS title "
        "FROM t1 WHERE t1.title <> 'Tenet') SELECT t2.title AS title FROM t2",
        expected_fql="project(filter_values(dbf.title, And(Gt('production_year', 2010), Not(Eq('title', 'Tenet')))), 'title').result",
    ),
    Case(
        "cte.internal_alias_declared_by_the_outer_query",
        "WITH c AS (SELECT * FROM title t WHERE t.production_year > 2000) "
        "SELECT x.title, t.production_year AS series_year FROM c x "
        "JOIN c y ON x.episode_of_id = y.id JOIN title t ON y.episode_of_id = t.id "
        "WHERE t.production_year > 1900",
        expected_fql="project(filter_values(dbf.title, And(Gt('production_year', 2000), Gt('episode_of_id__production_year', 2000), Gt('episode_of_id__episode_of_id__production_year', 1900))), title='title', series_year='episode_of_id.episode_of_id.production_year').result",
    ),
    Case(
        "cte.over_cte_referenced_twice",
        "WITH a AS (SELECT * FROM title t "
        "WHERE t.production_year > 1990), b AS (SELECT * FROM a s "
        "WHERE s.production_year < 2017) "
        "SELECT x.title, z.production_year AS series_year FROM b x JOIN b y "
        "ON x.episode_of_id = y.id JOIN a z ON y.episode_of_id = z.id",
        expected_fql="project(filter_values(dbf.title, And(Gt('production_year', 1990), Lt('production_year', 2017), Gt('episode_of_id__production_year', 1990), Lt('episode_of_id__production_year', 2017), Gt('episode_of_id__episode_of_id__production_year', 1990))), title='title', series_year='episode_of_id.episode_of_id.production_year').result",
    ),
    Case(
        "cte.subquery_declares_the_reading_alias",
        "WITH c AS (SELECT * FROM title t WHERE EXISTS (SELECT * FROM title x "
        "WHERE x.title = t.title AND x.production_year > 2011)) "
        "SELECT x.title, y.production_year AS series_year FROM c x JOIN c y "
        "ON x.episode_of_id = y.id",
        expected_fql="project(filter_values(filter_values(filter_values(dbf.title, lambda tf: filter_values(filter_values(dbf.title, lambda tf1: 'title' in tf and 'title' in tf1 and (tf.title == tf1.title)), Gt('production_year', 2011)).result), lambda tf: filter_values(filter_values(dbf.title, lambda tf1: 'title' in tf.episode_of_id and 'title' in tf1 and (tf.episode_of_id.title == tf1.title)), Gt('production_year', 2011)).result), Exists('episode_of_id')), title='title', series_year='episode_of_id.production_year').result",
    ),
    # the EXISTS is true for each row; the case pins the alias names
    Case(
        "cte.subquery_declares_the_cte_alias_again",
        "WITH cct AS (SELECT * FROM comp_cast_type t WHERE EXISTS "
        "(SELECT * FROM kind_type t WHERE t.kind = 'movie')) "
        "SELECT complete_cast.id FROM complete_cast "
        "JOIN cct AS subject ON complete_cast.subject_id = subject.id "
        "JOIN cct AS status ON complete_cast.status_id = status.id",
        expected_fql="project(filter_values(filter_values(filter_values(dbf.complete_cast, lambda tf: filter_values(dbf.kind_type, Eq('kind', 'movie')).result), lambda tf: filter_values(dbf.kind_type, Eq('kind', 'movie')).result), And(Exists('subject_id'), Exists('status_id'))), 'id').result",
    ),
    Case(
        "cte.grouped_reference",
        "WITH per_year AS (SELECT production_year, COUNT(*) AS cnt FROM title "
        "GROUP BY production_year) SELECT per_year.cnt FROM per_year",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.CTE_NOT_INLINABLE,
    ),
    # ------------------------------------------------------------------ #
    # GROUP BY
    # ------------------------------------------------------------------ #
    Case(
        "group.scalar_key",
        "SELECT t.production_year, COUNT(t.id) AS c FROM title t "
        "GROUP BY t.production_year",
        expected_fql="project(key_to_value(group_by_aggregate(dbf.title, 'production_year', c=Count('id')), 'production_year'), 'production_year', 'c').result",
    ),
    Case(
        "group.joined_key",
        "SELECT kt.kind, COUNT(t.id) AS c FROM title t "
        "JOIN kind_type kt ON t.kind_id = kt.id GROUP BY kt.kind",
        expected_fql="project(key_to_value(group_by_aggregate(filter_values(dbf.title, Exists('kind_id')), 'kind_id__kind', c=Count('id')), 'kind_id_kind'), kind='kind_id_kind', c='c').result",
    ),
    Case(
        "group.multiple_keys",
        "SELECT rt.role, t.title, COUNT(ci.id) AS c FROM cast_info ci "
        "JOIN role_type rt ON ci.role_id = rt.id JOIN title t ON ci.movie_id = t.id "
        "GROUP BY rt.role, t.title",
        expected_fql="project(key_to_value(group_by_aggregate(filter_values(dbf.cast_info, And(Exists('role_id'), Exists('movie_id'))), 'role_id__role', 'movie_id__title', c=Count('id')), ('role_id_role', 'movie_id_title')), role='role_id_role', title='movie_id_title', c='c').result",
    ),
    Case(
        "group.key_not_in_select",
        "SELECT COUNT(t.id) AS c FROM title t GROUP BY t.production_year",
        expected_fql="project(key_to_value(group_by_aggregate(dbf.title, 'production_year', c=Count('id')), 'production_year'), 'c').result",
    ),
    Case(
        "group.only_key_in_select",
        "SELECT kt.kind FROM title t JOIN kind_type kt ON t.kind_id = kt.id "
        "GROUP BY kt.kind",
        expected_fql="project(key_to_value(group_by_aggregate(filter_values(dbf.title, Exists('kind_id')), 'kind_id__kind'), 'kind_id_kind'), kind='kind_id_kind').result",
    ),
    Case(
        "group.multiple_aggregates",
        "SELECT t.production_year, COUNT(t.id) AS c, MIN(t.id) AS m FROM title t "
        "GROUP BY t.production_year",
        expected_fql="project(key_to_value(group_by_aggregate(dbf.title, 'production_year', c=Count('id'), m=Min('id')), 'production_year'), 'production_year', 'c', 'm').result",
    ),
    Case(
        "group.expression_in_aggregate",
        "SELECT t.production_year, SUM(t.production_year + 1) AS s FROM title t "
        "GROUP BY t.production_year",
        expected_fql="project(key_to_value(group_by_aggregate(dbf.title.add_computed_per_value('_computed_0', lambda tf: tf.production_year + 1), 'production_year', s=Sum('_computed_0')), 'production_year'), 'production_year', 's').result",
    ),
    Case(
        "group.key_mixed_with_aggregate",
        "SELECT t.production_year + COUNT(*) AS x FROM title t "
        "GROUP BY t.production_year",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.AGGREGATE_MIXED_WITH_COLUMN,
    ),
    Case(
        "group.raw_foreign_key",
        "SELECT t.kind_id, COUNT(t.id) AS c FROM title t GROUP BY t.kind_id",
        expected_fql="project(key_to_value(group_by_aggregate(dbf.title, 'kind_id__id', c=Count('id')), 'kind_id_id'), kind_id='kind_id_id', c='c').result",
    ),
    Case(
        "group.parenthesized_foreign_key",
        "SELECT COUNT(*) AS c FROM title t GROUP BY (t.kind_id)",
        expected_fql="project(key_to_value(group_by_aggregate(dbf.title.add_computed_per_value('_computed_0', lambda tf: tf.kind_id.id), '_computed_0', c=Count()), '_computed_0'), 'c').result",
    ),
    Case(
        "group.single_unaliased",
        "SELECT production_year, COUNT(id) FROM title GROUP BY production_year",
        expected_fql="project(key_to_value(group_by_aggregate(dbf.title, 'production_year', _col_1=Count('id')), 'production_year'), 'production_year', '_col_1').result",
    ),
    Case(
        "group.nullable_key",
        "SELECT mc.note, COUNT(*) AS c FROM movie_companies AS mc GROUP BY mc.note",
        reaches=Stage.EXECUTE,
        expected_fql="project(key_to_value(group_by_aggregate(dbf.movie_companies, 'note', c=Count()), 'note'), 'note', 'c').result",
        expected_limitation=Limitation.NULL_IN_GROUPING,
    ),
    Case(
        "group.nullable_key_in_exists",
        "SELECT t.id FROM title AS t WHERE EXISTS (SELECT mc.note "
        "FROM movie_companies AS mc WHERE mc.id = t.id GROUP BY mc.note)",
        reaches=Stage.EXECUTE,
        expected_fql="project(filter_values(dbf.title, lambda tf: key_to_value(group_by_aggregate(filter_values(dbf.movie_companies, lambda tf1: 'id' in tf1 and 'id' in tf and (tf1.id == tf.id)), 'note'), 'note').result), 'id').result",
        expected_limitation=Limitation.NULL_IN_GROUPING,
    ),
    Case(
        "group.expression_key",
        "SELECT production_year + 1, COUNT(id) FROM title GROUP BY production_year + 1",
        expected_fql="project(key_to_value(group_by_aggregate(dbf.title.add_computed_per_value('_col_0', lambda tf: tf.production_year + 1), '_col_0', _col_1=Count('id')), '_col_0'), '_col_0', '_col_1').result",
    ),
    Case(
        "group.extract_key",
        "SELECT EXTRACT(YEAR FROM o_orderdate) AS o_year, COUNT(o_orderkey) AS c "
        "FROM orders GROUP BY EXTRACT(YEAR FROM o_orderdate)",
        expected_fql="project(key_to_value(group_by_aggregate(dbf.orders.add_computed_per_value('o_year', lambda tf: tf.o_orderdate.year), 'o_year', c=Count('o_orderkey')), 'o_year'), 'o_year', 'c').result",
        dataset="tpch",
    ),
    Case(
        "group.substring_key",
        "SELECT SUBSTRING(c_phone FROM 1 FOR 2) AS cntrycode, COUNT(c_custkey) AS c "
        "FROM customer GROUP BY SUBSTRING(c_phone FROM 1 FOR 2)",
        expected_fql="project(key_to_value(group_by_aggregate(dbf.customer.add_computed_per_value('cntrycode', lambda tf: tf.c_phone[0:2]), 'cntrycode', c=Count('c_custkey')), 'cntrycode'), 'cntrycode', 'c').result",
        dataset="tpch",
    ),
    Case(
        "group.expression_key_also_in_where",
        "SELECT EXTRACT(YEAR FROM o_orderdate) AS o_year, COUNT(o_orderkey) AS c "
        "FROM orders WHERE EXTRACT(YEAR FROM o_orderdate) > 1995 "
        "GROUP BY EXTRACT(YEAR FROM o_orderdate)",
        expected_fql="project(key_to_value(group_by_aggregate(filter_values(dbf.orders, lambda tf: 'o_orderdate' in tf and tf.o_orderdate.year > 1995).result.add_computed_per_value('o_year', lambda tf: tf.o_orderdate.year), 'o_year', c=Count('o_orderkey')), 'o_year'), 'o_year', 'c').result",
        dataset="tpch",
    ),
    Case(
        "group.expression_key_not_in_select",
        "SELECT COUNT(o_orderkey) AS c FROM orders "
        "GROUP BY EXTRACT(YEAR FROM o_orderdate)",
        expected_fql="project(key_to_value(group_by_aggregate(dbf.orders.add_computed_per_value('_computed_0', lambda tf: tf.o_orderdate.year), '_computed_0', c=Count('o_orderkey')), '_computed_0'), 'c').result",
        dataset="tpch",
    ),
    Case(
        "group.all",
        "SELECT t.production_year, COUNT(t.id) AS c FROM title t GROUP BY ALL",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "group.aggregate_named_like_group_key",
        "SELECT t.production_year AS c, COUNT(*) AS production_year FROM title AS t "
        "GROUP BY t.production_year",
        reaches=Stage.PARSE_IR,
        expected_limitation=Limitation.ATTRIBUTE_NAME_COLLISION,
    ),
    Case(
        "group.aggregate_named_like_foreign_group_key",
        "SELECT t.kind_id, COUNT(*) AS kind_id_id FROM title AS t GROUP BY t.kind_id",
        reaches=Stage.PARSE_IR,
        expected_limitation=Limitation.ATTRIBUTE_NAME_COLLISION,
    ),
    Case(
        "group.aggregate_value_named_like_group_key",
        "SELECT t.production_year AS c, COUNT(*) + 1 AS production_year FROM title AS t "
        "GROUP BY t.production_year",
        reaches=Stage.PARSE_IR,
        expected_limitation=Limitation.ATTRIBUTE_NAME_COLLISION,
    ),
    Case(
        "group.copy_named_like_foreign_group_key",
        "SELECT t.kind_id AS a, t.kind_id AS kind_id_id, COUNT(*) AS n FROM title AS t "
        "GROUP BY t.kind_id",
        expected_fql="project(key_to_value(group_by_aggregate(dbf.title, 'kind_id__id', n=Count()), 'kind_id_id'), a='kind_id_id', n='n').result.add_computed_per_value('kind_id_id', lambda tf: tf.a)",
    ),
    Case(
        "group.two_keys_with_one_path",
        "SELECT t.id AS a, mc.movie_id AS b, COUNT(*) AS n "
        "FROM movie_companies AS mc, title AS t WHERE mc.movie_id = t.id "
        "GROUP BY t.id, mc.movie_id",
        reaches=Stage.PARSE_IR,
        expected_limitation=Limitation.ATTRIBUTE_NAME_COLLISION,
    ),
    Case(
        "agg.copy_named_like_helper_aggregate",
        'SELECT MAX(t.id) AS a, MAX(t.id) AS "_aggregate_0", MIN(t.id) + 1 AS d '
        "FROM title AS t",
        reaches=Stage.PARSE_IR,
        expected_limitation=Limitation.ATTRIBUTE_NAME_COLLISION,
    ),
    Case(
        "group.aliased_key",
        "SELECT t.production_year AS yr, COUNT(*) AS c FROM title AS t "
        "GROUP BY t.production_year",
        expected_fql="project(key_to_value(group_by_aggregate(dbf.title, 'production_year', c=Count()), 'production_year'), yr='production_year', c='c').result",
    ),
    Case(
        "group.expression_through_reference",
        "SELECT t.production_year + 1 AS y, COUNT(*) AS c "
        "FROM movie_companies mc JOIN title t ON mc.movie_id = t.id "
        "GROUP BY t.production_year + 1",
        expected_fql="project(key_to_value(group_by_aggregate(filter_values(dbf.movie_companies, Exists('movie_id')).result.add_computed_per_value('y', lambda tf: tf.movie_id.production_year + 1), 'y', c=Count()), 'y'), 'y', 'c').result",
    ),
    Case(
        "group.two_keys_one_through_join",
        "SELECT kt.kind, t.production_year, COUNT(*) AS c FROM title t "
        "JOIN kind_type kt ON t.kind_id = kt.id GROUP BY kt.kind, t.production_year",
        expected_fql="project(key_to_value(group_by_aggregate(filter_values(dbf.title, Exists('kind_id')), 'kind_id__kind', 'production_year', c=Count()), ('kind_id_kind', 'production_year')), kind='kind_id_kind', production_year='production_year', c='c').result",
    ),
    Case(
        "group.two_keys_plain",
        "SELECT t.production_year, t.title, COUNT(*) AS c FROM title t "
        "GROUP BY t.production_year, t.title",
        expected_fql="project(key_to_value(group_by_aggregate(dbf.title, 'production_year', 'title', c=Count()), ('production_year', 'title')), 'production_year', 'title', 'c').result",
    ),
    # ------------------------------------------------------------------ #
    # HAVING
    # ------------------------------------------------------------------ #
    Case(
        "having.on_aggregate",
        "SELECT t.production_year, COUNT(t.id) AS c FROM title t "
        "GROUP BY t.production_year HAVING COUNT(t.id) > 1",
        expected_fql="project(filter_values(key_to_value(group_by_aggregate(dbf.title, 'production_year', c=Count('id')), 'production_year'), Gt('c', 1)), 'production_year', 'c').result",
    ),
    Case(
        "having.on_aggregate_not_in_select",
        "SELECT t.production_year FROM title t "
        "GROUP BY t.production_year HAVING COUNT(t.id) > 1",
        expected_fql="project(filter_values(key_to_value(group_by_aggregate(dbf.title, 'production_year', _aggregate_0=Count('id')), 'production_year'), Gt('_aggregate_0', 1)), 'production_year').result",
    ),
    Case(
        "having.on_multiple_aggregates",
        "SELECT t.production_year, COUNT(t.id) AS c FROM title t "
        "GROUP BY t.production_year HAVING COUNT(t.id) = SUM(t.id)",
        expected_fql="project(filter_values(key_to_value(group_by_aggregate(dbf.title, 'production_year', c=Count('id'), _aggregate_0=Sum('id')), 'production_year'), Eq('c', Ref('_aggregate_0'))), 'production_year', 'c').result",
    ),
    Case(
        "having.on_aggregate_expression",
        "SELECT t.production_year, COUNT(t.id) AS c FROM title t "
        "GROUP BY t.production_year HAVING SUM(t.id + 1) > 14",
        expected_fql="project(filter_values(key_to_value(group_by_aggregate(dbf.title.add_computed_per_value('_computed_0', lambda tf: tf.id + 1), 'production_year', c=Count('id'), _aggregate_0=Sum('_computed_0')), 'production_year'), Gt('_aggregate_0', 14)), 'production_year', 'c').result",
    ),
    Case(
        "having.is_true",
        "SELECT t.production_year, COUNT(t.id) AS c FROM title t "
        "GROUP BY t.production_year HAVING (COUNT(t.id) > 1) IS TRUE",
        expected_fql="project(filter_values(key_to_value(group_by_aggregate(dbf.title, 'production_year', c=Count('id')), 'production_year'), lambda tf: ('c' in tf and tf.c > 1) == True), 'production_year', 'c').result",
    ),
    Case(
        "having.subquery",
        "SELECT t.production_year, COUNT(t.id) AS c FROM title t "
        "GROUP BY t.production_year HAVING COUNT(t.id) > "
        "(SELECT MIN(t2.id) FROM title t2)",
        expected_fql="project(filter_values(key_to_value(group_by_aggregate(dbf.title, 'production_year', c=Count('id')), 'production_year'), lambda tf: 'c' in tf and aggregate(dbf.title, _col_0=Min('id')).result._col_0 < tf.c), 'production_year', 'c').result",
    ),
    Case(
        "having.on_group_key",
        "SELECT t.production_year, COUNT(t.id) AS c FROM title t "
        "GROUP BY t.production_year HAVING t.production_year > 2003",
        expected_fql="project(filter_values(key_to_value(group_by_aggregate(dbf.title, 'production_year', c=Count('id')), 'production_year'), Gt('production_year', 2003)), 'production_year', 'c').result",
    ),
    Case(
        "having.on_computed_group_key",
        "SELECT t.production_year + 1 AS y, COUNT(*) AS c FROM title AS t GROUP "
        "BY t.production_year + 1 HAVING t.production_year + 1 > 2000",
        expected_fql="project(filter_values(key_to_value(group_by_aggregate(dbf.title.add_computed_per_value('y', lambda tf: tf.production_year + 1), 'y', c=Count()), 'y'), lambda tf: 'y' in tf and tf.y > 2000), 'y', 'c').result",
    ),
    Case(
        "having.without_group_by",
        "SELECT COUNT(*) AS c FROM title AS t HAVING COUNT(*) > 100",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.HAVING_WITHOUT_GROUP_BY,
    ),
    Case(
        "having.on_computed_group_key_through_reference",
        "SELECT t.production_year, COUNT(*) AS c FROM movie_companies mc "
        "JOIN title t ON mc.movie_id = t.id GROUP BY t.production_year "
        "HAVING t.production_year + 1 > 2010",
        expected_fql="project(filter_values(key_to_value(group_by_aggregate(filter_values(dbf.movie_companies, Exists('movie_id')), 'movie_id__production_year', c=Count()), 'movie_id_production_year'), lambda tf: 'movie_id_production_year' in tf and tf.movie_id_production_year + 1 > 2010), production_year='movie_id_production_year', c='c').result",
    ),
    Case(
        "having.and",
        "SELECT t.production_year, COUNT(t.id) AS c FROM title t "
        "GROUP BY t.production_year HAVING COUNT(t.id) > 1 AND MIN(t.id) > 5",
        expected_fql="project(filter_values(key_to_value(group_by_aggregate(dbf.title, 'production_year', c=Count('id'), _aggregate_0=Min('id')), 'production_year'), And(Gt('c', 1), Gt('_aggregate_0', 5))), 'production_year', 'c').result",
    ),
    Case(
        "having.or",
        "SELECT t.production_year, COUNT(t.id) AS c FROM title t "
        "GROUP BY t.production_year HAVING COUNT(t.id) > 2 OR MIN(t.id) = 1",
        expected_fql="project(filter_values(key_to_value(group_by_aggregate(dbf.title, 'production_year', c=Count('id'), _aggregate_0=Min('id')), 'production_year'), Or(Gt('c', 2), Eq('_aggregate_0', 1))), 'production_year', 'c').result",
    ),
    Case(
        "having.not",
        "SELECT t.production_year, COUNT(t.id) AS c FROM title t "
        "GROUP BY t.production_year HAVING NOT COUNT(t.id) < 3",
        expected_fql="project(filter_values(key_to_value(group_by_aggregate(dbf.title, 'production_year', c=Count('id')), 'production_year'), Gte('c', 3)), 'production_year', 'c').result",
    ),
    # ------------------------------------------------------------------ #
    # ORDER BY
    # ------------------------------------------------------------------ #
    Case(
        "order.asc",
        "SELECT t.title, t.production_year, t.id FROM title t "
        "ORDER BY t.production_year, t.id",
        expected_fql="project(rank_by(dbf.title, ranking_key=lambda i: (i.value.production_year, i.value.id)), 'title', 'production_year', 'id').result",
    ),
    Case(
        "order.desc",
        "SELECT t.title, t.production_year, t.id FROM title t "
        "ORDER BY t.production_year DESC, t.id DESC",
        expected_fql="project(rank_by(dbf.title, ranking_key=lambda i: (i.value.production_year, i.value.id), reverse=True), 'title', 'production_year', 'id').result",
    ),
    Case(
        "order.select_alias",
        "SELECT t.title AS ttl FROM title AS t ORDER BY ttl",
        expected_fql="project(rank_by(dbf.title, ranking_key=lambda i: i.value.title), ttl='title').result",
    ),
    Case(
        "order.computed_select_alias",
        "SELECT t.production_year, t.production_year + 1 AS yr FROM title t "
        "ORDER BY yr",
        expected_fql="project(rank_by(dbf.title.add_computed_per_value('yr', lambda tf: tf.production_year + 1), ranking_key=lambda i: i.value.yr), 'production_year', 'yr').result",
    ),
    Case(
        "order.multiple_mixed",
        "SELECT ci.id, rt.role FROM cast_info ci "
        "JOIN role_type rt ON ci.role_id = rt.id ORDER BY rt.role ASC, ci.id DESC",
        expected_fql="project(rank_by(rank_by(filter_values(dbf.cast_info, Exists('role_id')), ranking_key=lambda i: i.value.id, reverse=True), ranking_key=lambda i: i.value.role_id.role), 'id', 'role_id.role').result",
    ),
    Case(
        "order.joined_column",
        "SELECT mc.id, cn.name FROM movie_companies mc "
        "JOIN company_name cn ON mc.company_id = cn.id ORDER BY cn.name, mc.id",
        expected_fql="project(rank_by(filter_values(dbf.movie_companies, Exists('company_id')), ranking_key=lambda i: (i.value.company_id.name, i.value.id)), 'id', 'company_id.name').result",
    ),
    Case(
        "order.after_group_aggregate",
        "SELECT COUNT(ci.id) AS c FROM cast_info ci "
        "JOIN title t ON ci.movie_id = t.id GROUP BY t.title ORDER BY c DESC",
        expected_fql="project(rank_by(key_to_value(group_by_aggregate(filter_values(dbf.cast_info, Exists('movie_id')), 'movie_id__title', c=Count('id')), 'movie_id_title'), ranking_key=lambda i: i.value.c, reverse=True), 'c').result",
    ),
    Case(
        "order.after_group_aggregate_multi_root",
        "SELECT COUNT(*) AS c FROM movie_companies AS mc, movie_keyword AS mk, title "
        "AS t WHERE mc.movie_id = t.id AND mk.movie_id = t.id GROUP BY t.title "
        "ORDER BY c",
        expected_fql="project(rank_by(key_to_value(group_by_aggregate(join(DBF({'mc': dbf.movie_companies, 'mk': dbf.movie_keyword, 't': dbf.title})), 'mc__movie_id__title', c=Count()), 'mc_movie_id_title'), ranking_key=lambda i: i.value.c), 'c').result",
    ),
    Case(
        "order.after_group_select_key",
        "SELECT t.production_year, COUNT(t.id) AS c FROM title t "
        "GROUP BY t.production_year ORDER BY c DESC, t.production_year",
        expected_fql="project(rank_by(rank_by(key_to_value(group_by_aggregate(dbf.title, 'production_year', c=Count('id')), 'production_year'), ranking_key=lambda i: i.value.production_year), ranking_key=lambda i: i.value.c, reverse=True), 'production_year', 'c').result",
    ),
    Case(
        "order.expression",
        "SELECT t.title, t.production_year, t.production_year * -1 AS k, t.id "
        "FROM title t ORDER BY t.production_year * -1, t.id",
        expected_fql="project(rank_by(dbf.title.add_computed_per_value('k', lambda tf: tf.production_year * -1), ranking_key=lambda i: (i.value.production_year * -1, i.value.id)), 'title', 'production_year', 'k', 'id').result",
    ),
    Case(
        "order.expression_and_column_key",
        "SELECT t.title, SUBSTRING(t.title, 1, 3) AS start, t.id FROM title t "
        "ORDER BY SUBSTRING(t.title, 1, 3), t.id",
        expected_fql="project(rank_by(dbf.title.add_computed_per_value('start', lambda tf: tf.title[0:3]), ranking_key=lambda i: (i.value.title[0:3], i.value.id)), 'title', 'start', 'id').result",
    ),
    Case(
        "order.expression_mixed_directions",
        "SELECT t.title, SUBSTRING(t.title, 1, 1) || '!' AS shout, t.production_year, "
        "t.production_year + 1 AS next_year FROM title t "
        "ORDER BY SUBSTRING(t.title, 1, 1) || '!' DESC, t.production_year + 1",
        expected_fql="project(rank_by(rank_by(dbf.title.add_computed_per_value('shout', lambda tf: tf.title[0:1] + '!').add_computed_per_value('next_year', lambda tf: tf.production_year + 1), ranking_key=lambda i: i.value.production_year + 1), ranking_key=lambda i: i.value.title[0:1] + '!', reverse=True), 'title', 'shout', 'production_year', 'next_year').result",
    ),
    Case(
        "order.expression_on_aggregate",
        "SELECT COUNT(t.id) AS c, COUNT(t.id) * -1 AS k FROM title t "
        "GROUP BY t.production_year ORDER BY COUNT(t.id) * -1",
        expected_fql="project(rank_by(key_to_value(group_by_aggregate(dbf.title, 'production_year', c=Count('id')), 'production_year').result.add_computed_per_value('k', lambda tf: tf.c * -1), ranking_key=lambda i: i.value.k), 'c', 'k').result",
    ),
    Case(
        "order.expression_over_aggregates",
        "SELECT SUM(t.id) AS s, COUNT(t.id) AS c, SUM(t.id) / COUNT(t.id) AS q "
        "FROM title t GROUP BY t.production_year ORDER BY SUM(t.id) / COUNT(t.id) DESC",
        expected_fql="project(rank_by(key_to_value(group_by_aggregate(dbf.title, 'production_year', s=Sum('id'), c=Count('id')), 'production_year').result.add_computed_per_value('q', lambda tf: tf.s / tf.c), ranking_key=lambda i: i.value.q, reverse=True), 's', 'c', 'q').result",
    ),
    # the comparison cannot check the order: the sort key is no output
    Case(
        "order.expression_on_unselected_aggregate",
        "SELECT COUNT(t.id) AS c FROM title t GROUP BY t.production_year "
        "ORDER BY SUM(t.id) DESC",
        expected_fql="project(rank_by(key_to_value(group_by_aggregate(dbf.title, 'production_year', c=Count('id'), _aggregate_0=Sum('id')), 'production_year'), ranking_key=lambda i: i.value._aggregate_0, reverse=True), 'c').result",
    ),
    Case(
        "order.expression_mixing_aggregate_and_group_key",
        "SELECT t.production_year FROM title t GROUP BY t.production_year "
        "ORDER BY COUNT(*) + t.production_year",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.AGGREGATE_MIXED_WITH_COLUMN,
    ),
    Case(
        "order.after_group_by_key",
        "SELECT production_year, COUNT(id) AS cnt FROM title "
        "GROUP BY production_year ORDER BY production_year DESC",
        expected_fql="project(rank_by(key_to_value(group_by_aggregate(dbf.title, 'production_year', cnt=Count('id')), 'production_year'), ranking_key=lambda i: i.value.production_year, reverse=True), 'production_year', 'cnt').result",
    ),
    Case(
        "order.output_name_across_join",
        "SELECT at.id, t.title FROM aka_title at JOIN title t ON at.movie_id = t.id "
        "ORDER BY title, at.id",
        expected_fql="project(rank_by(filter_values(dbf.aka_title, Exists('movie_id')), ranking_key=lambda i: (i.value.movie_id.title, i.value.id)), 'id', 'movie_id.title').result",
    ),
    Case(
        "order.output_name_after_group",
        "SELECT kt.kind, COUNT(*) AS c FROM title t "
        "JOIN kind_type kt ON t.kind_id = kt.id GROUP BY kt.kind ORDER BY kind DESC",
        expected_fql="project(rank_by(key_to_value(group_by_aggregate(filter_values(dbf.title, Exists('kind_id')), 'kind_id__kind', c=Count()), 'kind_id_kind'), ranking_key=lambda i: i.value.kind_id_kind, reverse=True), kind='kind_id_kind', c='c').result",
    ),
    Case(
        "order.computed_aggregation_alias",
        "SELECT t.production_year, SUM(t.id) / COUNT(*) AS r FROM title AS t "
        "GROUP BY t.production_year ORDER BY r, t.production_year",
        reaches=Stage.RENDER,
        expected_fql="project(rank_by(key_to_value(group_by_aggregate(dbf.title, 'production_year', _aggregate_0=Sum('id'), _aggregate_1=Count()), 'production_year').result.add_computed_per_value('r', lambda tf: tf._aggregate_0 / tf._aggregate_1), ranking_key=lambda i: (i.value.r, i.value.production_year)), 'production_year', 'r').result",
        expected_limitation=Limitation.PROJECT_DROPS_COMPUTED_SOURCE,
    ),
    Case(
        "order.nullable_key",
        "SELECT t.id FROM title AS t ORDER BY t.season_nr",
        reaches=Stage.RENDER,
        expected_fql="project(rank_by(dbf.title, ranking_key=lambda i: i.value.season_nr), 'id').result",
        expected_limitation=Limitation.NULL_ORDERING,
    ),
    Case(
        "order.foreign_key",
        "SELECT mc.id FROM movie_companies AS mc ORDER BY mc.company_id, mc.id",
        expected_fql="project(rank_by(dbf.movie_companies, ranking_key=lambda i: (i.value.company_id.id, i.value.id)), 'id').result",
    ),
    Case(
        "order.foreign_key_alias",
        "SELECT t.kind_id AS k FROM title t ORDER BY k",
        expected_fql="project(rank_by(dbf.title, ranking_key=lambda i: i.value.kind_id.id), k='kind_id.id').result",
    ),
    Case(
        "order.foreign_key_expression",
        "SELECT t.id FROM title t ORDER BY t.kind_id + 1",
        expected_fql="project(rank_by(dbf.title, ranking_key=lambda i: i.value.kind_id.id + 1), 'id').result",
    ),
    Case(
        "order.nulls_last",
        "SELECT t.id FROM title t ORDER BY t.id NULLS LAST",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "order.three_direction_groups",
        "SELECT t.production_year, t.title, SUBSTRING(t.title "
        "FROM 1 FOR 3) AS p, t.id FROM title t "
        "ORDER BY t.production_year, p DESC, t.id",
        expected_fql="project(rank_by(rank_by(rank_by(dbf.title.add_computed_per_value('p', lambda tf: tf.title[0:3]), ranking_key=lambda i: i.value.id), ranking_key=lambda i: i.value.p, reverse=True), ranking_key=lambda i: i.value.production_year), 'production_year', 'title', 'p', 'id').result",
    ),
    Case(
        "order.ordinal",
        "SELECT t.production_year, t.id FROM title t ORDER BY 2",
        expected_fql="project(rank_by(dbf.title, ranking_key=lambda i: i.value.id), 'production_year', 'id').result",
    ),
    Case(
        "order.ordinal_descending",
        "SELECT t.id, t.production_year FROM title t ORDER BY 2 DESC, 1",
        expected_fql="project(rank_by(rank_by(dbf.title, ranking_key=lambda i: i.value.id), ranking_key=lambda i: i.value.production_year, reverse=True), 'id', 'production_year').result",
    ),
    Case(
        "order.text_descending",
        "SELECT t.title FROM title t ORDER BY t.title DESC",
        expected_fql="project(rank_by(dbf.title, ranking_key=lambda i: i.value.title, reverse=True), 'title').result",
    ),
    Case(
        "order.alias_of_expression_descending",
        "SELECT t.id, t.production_year, t.production_year - 2000 AS since "
        "FROM title t ORDER BY since DESC, t.id",
        expected_fql="project(rank_by(rank_by(dbf.title.add_computed_per_value('since', lambda tf: tf.production_year - 2000), ranking_key=lambda i: i.value.id), ranking_key=lambda i: i.value.since, reverse=True), 'id', 'production_year', 'since').result",
    ),
    Case(
        "order.joined_column_second_key_descending",
        "SELECT kt.kind, t.id FROM title t JOIN kind_type kt "
        "ON t.kind_id = kt.id ORDER BY kt.kind DESC, t.id DESC",
        expected_fql="project(rank_by(filter_values(dbf.title, Exists('kind_id')), ranking_key=lambda i: (i.value.kind_id.kind, i.value.id), reverse=True), 'kind_id.kind', 'id').result",
    ),
    # ------------------------------------------------------------------ #
    # LIMIT / OFFSET
    # ------------------------------------------------------------------ #
    Case(
        "limit.only",
        "SELECT t.title, t.production_year FROM title t "
        "ORDER BY t.production_year LIMIT 2",
        expected_fql="project(subset(dbf.title, ranking_key=lambda i: i.value.production_year, k=2), 'title', 'production_year').result",
    ),
    Case(
        "limit.multiple_orderings_mixed",
        "SELECT ci.id, rt.role FROM cast_info ci JOIN role_type rt "
        "ON ci.role_id = rt.id ORDER BY rt.role ASC, ci.id DESC LIMIT 20",
        expected_fql="project(subset(rank_by(filter_values(dbf.cast_info, Exists('role_id')), ranking_key=lambda i: i.value.id, reverse=True), ranking_key=lambda i: i.value.role_id.role, k=20), 'id', 'role_id.role').result",
    ),
    Case(
        "limit.offset",
        "SELECT t.title, t.production_year FROM title t "
        "ORDER BY t.production_year LIMIT 2 OFFSET 1",
        expected_fql="project(subset(dbf.title, ranking_key=lambda i: i.value.production_year, k=2, offset=1), 'title', 'production_year').result",
    ),
    Case(
        "limit.expression_ordering",
        "SELECT t.title, t.production_year, t.production_year * -1 AS k "
        "FROM title t ORDER BY t.production_year * -1 LIMIT 2",
        expected_fql="project(subset(dbf.title.add_computed_per_value('k', lambda tf: tf.production_year * -1), ranking_key=lambda i: i.value.production_year * -1, k=2), 'title', 'production_year', 'k').result",
    ),
    Case(
        "limit.without_ordering",
        "SELECT t.title FROM title t LIMIT 3",
        reaches=Stage.PARSE_IR,
        expected_limitation=Limitation.LIMIT_WITHOUT_ORDER,
    ),
    Case(
        "limit.without_ordering_with_offset",
        "SELECT t.title FROM title t LIMIT 3 OFFSET 1",
        reaches=Stage.PARSE_IR,
        expected_limitation=Limitation.LIMIT_WITHOUT_ORDER,
    ),
    Case(
        "limit.fraction",
        "SELECT t.title FROM title t ORDER BY t.title LIMIT 2.5",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "limit.offset_fraction",
        "SELECT t.title FROM title t ORDER BY t.title LIMIT 2 OFFSET 1.5",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "limit.subquery",
        "SELECT t.title FROM title t ORDER BY t.title "
        "LIMIT (SELECT COUNT(*) FROM kind_type)",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.NON_LITERAL_LIMIT,
    ),
    Case(
        "limit.percent",
        "SELECT t.title FROM title t ORDER BY t.title LIMIT 20 PERCENT",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "limit.by",
        "SELECT t.title FROM title t ORDER BY t.title LIMIT 1 BY t.kind_id",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "limit.offset_without_limit",
        "SELECT t.title FROM title t ORDER BY t.title OFFSET 2",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.OFFSET_WITHOUT_LIMIT,
    ),
    Case(
        "limit.zero",
        "SELECT t.title FROM title t ORDER BY t.id LIMIT 0",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.LIMIT_ZERO,
    ),
    Case(
        "limit.grouped_ordered",
        "SELECT t.production_year, COUNT(*) AS c FROM title t "
        "GROUP BY t.production_year ORDER BY c DESC, t.production_year LIMIT 3",
        expected_fql="project(subset(rank_by(key_to_value(group_by_aggregate(dbf.title, 'production_year', c=Count()), 'production_year'), ranking_key=lambda i: i.value.production_year), ranking_key=lambda i: i.value.c, reverse=True, k=3), 'production_year', 'c').result",
    ),
    # ------------------------------------------------------------------ #
    # Set operations
    # ------------------------------------------------------------------ #
    Case(
        "setop.union",
        "SELECT t.title FROM title t UNION SELECT at.title FROM aka_title at",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.SET_OPERATION,
    ),
    Case(
        "setop.union_by_name",
        "SELECT t.id FROM title t UNION BY NAME SELECT at.id FROM aka_title at",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "setop.union_all",
        "SELECT t.title FROM title t UNION ALL SELECT at.title FROM aka_title at",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.SET_OPERATION,
    ),
    Case(
        "setop.intersect",
        "SELECT t.title FROM title t INTERSECT SELECT at.title FROM aka_title at",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.SET_OPERATION,
    ),
    Case(
        "setop.except",
        "SELECT t.title FROM title t EXCEPT SELECT at.title FROM aka_title at",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.SET_OPERATION,
    ),
    # ------------------------------------------------------------------ #
    # Combinations
    # ------------------------------------------------------------------ #
    Case(
        "combo.where_group_having",
        "SELECT kt.kind, COUNT(t.id) AS c FROM title t JOIN kind_type kt "
        "ON t.kind_id = kt.id WHERE t.production_year >= 2000 GROUP BY kt.kind "
        "HAVING COUNT(t.id) >= 2",
        expected_fql="project(filter_values(key_to_value(group_by_aggregate(filter_values(dbf.title, And(Exists('kind_id'), Gte('production_year', 2000))), 'kind_id__kind', c=Count('id')), 'kind_id_kind'), Gte('c', 2)), kind='kind_id_kind', c='c').result",
    ),
    Case(
        "combo.where_order",
        "SELECT t.title, t.production_year, t.id FROM title t "
        "WHERE t.production_year >= 2003 ORDER BY t.production_year DESC, t.id DESC",
        expected_fql="project(rank_by(filter_values(dbf.title, Gte('production_year', 2003)), ranking_key=lambda i: (i.value.production_year, i.value.id), reverse=True), 'title', 'production_year', 'id').result",
    ),
    Case(
        "combo.group_having_order_aggregate",
        "SELECT COUNT(ci.id) AS c FROM cast_info ci JOIN role_type rt "
        "ON ci.role_id = rt.id GROUP BY rt.role HAVING COUNT(ci.id) >= 5 "
        "ORDER BY COUNT(ci.id) DESC",
        expected_fql="project(rank_by(filter_values(key_to_value(group_by_aggregate(filter_values(dbf.cast_info, Exists('role_id')), 'role_id__role', c=Count('id')), 'role_id_role'), Gte('c', 5)), ranking_key=lambda i: i.value.c, reverse=True), 'c').result",
    ),
    Case(
        "combo.join_where_group_having_order_limit",
        "SELECT kt.kind, COUNT(t.id) AS c FROM title t JOIN kind_type kt "
        "ON t.kind_id = kt.id WHERE t.production_year >= 2012 GROUP BY kt.kind "
        "HAVING COUNT(t.id) >= 2 ORDER BY c, kt.kind LIMIT 1",
        expected_fql="project(subset(filter_values(key_to_value(group_by_aggregate(filter_values(dbf.title, And(Exists('kind_id'), Gte('production_year', 2012))), 'kind_id__kind', c=Count('id')), 'kind_id_kind'), Gte('c', 2)), ranking_key=lambda i: (i.value.c, i.value.kind_id_kind), k=1), kind='kind_id_kind', c='c').result",
    ),
    Case(
        "combo.where_order_limit",
        "SELECT t.title, t.production_year FROM title t "
        "WHERE t.title LIKE 'The%' ORDER BY t.production_year DESC LIMIT 3",
        expected_fql="project(subset(filter_values(dbf.title, Like('title', 'The%')), ranking_key=lambda i: i.value.production_year, reverse=True, k=3), 'title', 'production_year').result",
    ),
    Case(
        "combo.join_where_order",
        "SELECT kt.kind, t.title FROM title t JOIN kind_type kt "
        "ON t.kind_id = kt.id WHERE kt.kind <> 'movie' ORDER BY kt.kind DESC, t.title",
        expected_fql="project(rank_by(rank_by(filter_values(dbf.title, And(Exists('kind_id'), Not(Eq('kind_id__kind', 'movie')))), ranking_key=lambda i: i.value.title), ranking_key=lambda i: i.value.kind_id.kind, reverse=True), 'kind_id.kind', 'title').result",
    ),
    Case(
        "combo.exists_order_limit",
        "SELECT t.title, t.production_year FROM title t "
        "WHERE EXISTS (SELECT mk.id FROM movie_keyword mk "
        "WHERE mk.movie_id = t.id) ORDER BY t.production_year DESC LIMIT 3",
        expected_fql="project(subset(filter_values(dbf.title, lambda tf: filter_values(dbf.movie_keyword, lambda tf1: tf1.movie_id is tf).result), ranking_key=lambda i: i.value.production_year, reverse=True, k=3), 'title', 'production_year').result",
    ),
    # ------------------------------------------------------------------ #
    # CASE
    # ------------------------------------------------------------------ #
    Case(
        "case.aggregate_argument",
        "SELECT SUM(CASE WHEN t.production_year >= 2000 THEN 1 ELSE 0 END) AS c "
        "FROM title t",
        expected_fql="aggregate(dbf.title.add_computed_per_value('_computed_0', lambda tf: 1 if 'production_year' in tf and tf.production_year >= 2000 else 0), c=Sum('_computed_0')).result",
    ),
    Case(
        "case.computed_column",
        "SELECT t.production_year, "
        "CASE WHEN t.production_year >= 2000 THEN 1 ELSE 0 END AS era FROM title t",
        expected_fql="project(dbf.title.add_computed_per_value('era', lambda tf: 1 if 'production_year' in tf and tf.production_year >= 2000 else 0), 'production_year', 'era').result",
    ),
    Case(
        "case.in_where",
        "SELECT t.title FROM title t "
        "WHERE (CASE WHEN t.production_year >= 2000 THEN 1 ELSE 0 END) = 1",
        expected_fql="project(filter_values(dbf.title, lambda tf: (1 if 'production_year' in tf and tf.production_year >= 2000 else 0) == 1), 'title').result",
    ),
    Case(
        "case.multi_branch",
        "SELECT SUM(CASE WHEN t.production_year >= 2010 THEN 2 "
        "WHEN t.production_year >= 2000 THEN 1 ELSE 0 END) AS c FROM title t",
        expected_fql="aggregate(dbf.title.add_computed_per_value('_computed_0', lambda tf: 2 if 'production_year' in tf and tf.production_year >= 2010 else 1 if 'production_year' in tf and tf.production_year >= 2000 else 0), c=Sum('_computed_0')).result",
    ),
    Case(
        "case.no_else",
        "SELECT t.production_year, "
        "CASE WHEN t.production_year >= 2000 THEN 1 END AS flag FROM title t",
        expected_fql="project(dbf.title.add_computed_per_value('flag', lambda tf: 1 if 'production_year' in tf and tf.production_year >= 2000 else None), 'production_year', 'flag').result",
    ),
    Case(
        "case.on_is_null",
        "SELECT mc.id, mc.note, CASE WHEN mc.note IS NULL THEN 'none' ELSE 'x' END AS "
        "n FROM movie_companies AS mc",
        expected_fql="project(dbf.movie_companies.add_computed_per_value('n', lambda tf: 'none' if 'note' not in tf else 'x'), 'id', 'note', 'n').result",
    ),
    # no error: each row reads 'none', because project() drops note first
    Case(
        "case.on_is_null_source_dropped",
        "SELECT mc.id, CASE WHEN mc.note IS NULL THEN 'none' ELSE 'x' END AS n "
        "FROM movie_companies AS mc",
        reaches=Stage.EXECUTE,
        expected_fql="project(dbf.movie_companies.add_computed_per_value('n', lambda tf: 'none' if 'note' not in tf else 'x'), 'id', 'n').result",
        expected_limitation=Limitation.PROJECT_DROPS_COMPUTED_SOURCE,
    ),
    Case(
        "case.in_subquery",
        "SELECT t.production_year, CASE WHEN t.production_year IN "
        "(SELECT at.production_year FROM aka_title at) THEN 1 ELSE 0 END AS aka "
        "FROM title t",
        expected_fql="project(dbf.title.add_computed_per_value('aka', lambda tf: 1 if 'production_year' in tf and tf.production_year in [x.value.production_year for x in dbf.aka_title] else 0), 'production_year', 'aka').result",
    ),
    # no error: each row reads 'other', because project() drops kind_id first
    Case(
        "case.base_value",
        "SELECT t.production_year, "
        "CASE t.kind_id WHEN 1 THEN 'movie' ELSE 'other' END AS k FROM title t",
        expected_fql="project(dbf.title.add_computed_per_value('k', lambda tf: 'movie' if 'kind_id' in tf and tf.kind_id.id == 1 else 'other'), 'production_year', 'k').result",
        reaches=Stage.EXECUTE,
        expected_limitation=Limitation.PROJECT_DROPS_COMPUTED_SOURCE,
    ),
    Case(
        "case.base_value_in_update",
        "UPDATE title SET title = CASE production_year WHEN 1999 THEN 'x' WHEN 2003 "
        "THEN 'y' ELSE title END WHERE id < 5; "
        "SELECT t.id, t.title FROM title t WHERE t.id < 9",
        expected_fql="for value, new in [(value, ['x' if 'production_year' in value and value.production_year == 1999 else 'y' if 'production_year' in value and value.production_year == 2003 else value.title]) for value in filter_values(dbf.title, Lt('id', 5)).result.values()]:\n    [value.title] = new\nproject(filter_values(dbf.title, Lt('id', 9)), 'id', 'title').result",
    ),
    Case(
        "case.base_value_null_in_update",
        "UPDATE keyword SET keyword = CASE phonetic_code WHEN NULL THEN 'x' ELSE "
        "keyword END WHERE id < 3",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.NULL_LITERAL_COMPARISON,
    ),
    Case(
        "case.base_value_foreign_key_in_update",
        "UPDATE title SET title = CASE kind_id WHEN 1 THEN 'x' ELSE title END; "
        "SELECT t.id, t.title FROM title t",
        expected_fql="for value, new in [(value, ['x' if 'kind_id' in value and value.kind_id.id == 1 else value.title]) for value in dbf.title.values()]:\n    [value.title] = new\nproject(dbf.title, 'id', 'title').result",
    ),
    # no error: each row reads NULL, because project() drops id first
    Case(
        "case.foreign_key_result",
        "SELECT CASE WHEN mc.id = 1 THEN mc.company_id END AS c "
        "FROM movie_companies AS mc",
        expected_fql="project(dbf.movie_companies.add_computed_per_value('c', lambda tf: tf.company_id.id if 'id' in tf and tf.id == 1 else None), 'c').result",
        reaches=Stage.EXECUTE,
        expected_limitation=Limitation.PROJECT_DROPS_COMPUTED_SOURCE,
    ),
    Case(
        "case.foreign_key_default",
        "SELECT CASE WHEN mc.id = 1 THEN 1 ELSE mc.company_id END AS c "
        "FROM movie_companies AS mc",
        expected_fql="project(dbf.movie_companies.add_computed_per_value('c', lambda tf: 1 if 'id' in tf and tf.id == 1 else tf.company_id.id), 'c').result",
        reaches=Stage.RENDER,
        expected_limitation=Limitation.PROJECT_DROPS_COMPUTED_SOURCE,
    ),
    Case(
        "case.select_multi_branch",
        "SELECT production_year, CASE WHEN production_year > 2010 THEN 'new' WHEN "
        "production_year > 2002 THEN 'mid' ELSE 'old' END AS bucket FROM title",
        expected_fql="project(dbf.title.add_computed_per_value('bucket', lambda tf: 'new' if 'production_year' in tf and tf.production_year > 2010 else 'mid' if 'production_year' in tf and tf.production_year > 2002 else 'old'), 'production_year', 'bucket').result",
    ),
    Case(
        "case.correlated_exists_in_aggregate",
        "SELECT SUM(CASE WHEN EXISTS (SELECT * FROM aka_title AS at "
        "WHERE at.production_year = t.production_year) THEN 1 ELSE 0 END) AS s "
        "FROM title AS t",
        expected_fql="aggregate(dbf.title.add_computed_per_value('_computed_0', lambda tf: 1 if filter_values(dbf.aka_title, lambda tf1: 'production_year' in tf1 and 'production_year' in tf and (tf1.production_year == tf.production_year)).result else 0), s=Sum('_computed_0')).result",
    ),
    Case(
        "case.correlated_exists_in_where_and_aggregate",
        "SELECT SUM(CASE WHEN EXISTS (SELECT * FROM aka_title AS at "
        "WHERE at.production_year = t.production_year) THEN 1 ELSE 0 END) AS s "
        "FROM title AS t WHERE EXISTS (SELECT * FROM aka_title AS a2 "
        "WHERE a2.id = t.id)",
        expected_fql="aggregate(filter_values(dbf.title, lambda tf: filter_values(dbf.aka_title, lambda tf1: 'id' in tf1 and 'id' in tf and (tf1.id == tf.id)).result).result.add_computed_per_value('_computed_0', lambda tf: 1 if filter_values(dbf.aka_title, lambda tf1: 'production_year' in tf1 and 'production_year' in tf and (tf1.production_year == tf.production_year)).result else 0), s=Sum('_computed_0')).result",
    ),
    Case(
        "case.correlated_exists_two_levels_in_aggregate",
        "SELECT SUM(CASE WHEN EXISTS (SELECT * FROM movie_companies mc "
        "WHERE mc.movie_id = t.id AND EXISTS (SELECT * FROM aka_title at "
        "WHERE at.production_year = t.production_year)) THEN 1 ELSE 0 END) AS s "
        "FROM title t",
        expected_fql="aggregate(dbf.title.add_computed_per_value('_computed_0', lambda tf: 1 if filter_values(filter_values(dbf.movie_companies, lambda tf1: tf1.movie_id is tf), lambda tf1: filter_values(dbf.aka_title, lambda tf2: 'production_year' in tf2 and 'production_year' in tf and (tf2.production_year == tf.production_year)).result).result else 0), s=Sum('_computed_0')).result",
    ),
    Case(
        "where.case_date_against_date",
        "SELECT o.o_orderkey FROM orders o "
        "WHERE CASE WHEN o.o_orderkey = 1 THEN o.o_orderdate + INTERVAL '1' DAY ELSE "
        "o.o_orderdate END = DATE '1996-01-03'",
        expected_fql="project(filter_values(dbf.orders, lambda tf: (tf.o_orderdate + timedelta(days=1) if 'o_orderkey' in tf and tf.o_orderkey == 1 else tf.o_orderdate) == date(1996, 1, 3)), 'o_orderkey').result",
        dataset="tpch",
    ),
    Case(
        "case.and_condition",
        "SELECT t.id, t.production_year, CASE WHEN t.production_year > 2000 "
        "AND t.id < 5 THEN 'a' ELSE 'b' END AS c FROM title t",
        expected_fql="project(dbf.title.add_computed_per_value('c', lambda tf: 'a' if ('id' in tf and tf.id < 5) and ('production_year' in tf and tf.production_year > 2000) else 'b'), 'id', 'production_year', 'c').result",
    ),
    Case(
        "case.like_shapes",
        "SELECT t.id, t.title, CASE WHEN t.title LIKE 'The%' THEN 'a' WHEN t.title "
        "LIKE '%Matrix%' THEN 'm' WHEN t.title LIKE '%s' THEN 's' ELSE 'b' END AS c "
        "FROM title t",
        expected_fql="project(dbf.title.add_computed_per_value('c', lambda tf: 'a' if 'title' in tf and tf.title.startswith('The') else 'm' if 'title' in tf and 'Matrix' in tf.title else 's' if 'title' in tf and tf.title.endswith('s') else 'b'), 'id', 'title', 'c').result",
    ),
    Case(
        "case.nested",
        "SELECT t.id, t.production_year, CASE WHEN t.production_year >= 2010 THEN "
        "CASE WHEN t.production_year >= 2016 THEN 'recent' ELSE 'new' END ELSE 'old' "
        "END AS bucket FROM title t",
        expected_fql="project(dbf.title.add_computed_per_value('bucket', lambda tf: ('recent' if 'production_year' in tf and tf.production_year >= 2016 else 'new') if 'production_year' in tf and tf.production_year >= 2010 else 'old'), 'id', 'production_year', 'bucket').result",
    ),
    Case(
        "case.comparison_of_two_columns",
        "SELECT ci.id, ci.nr_order, CASE WHEN ci.nr_order > ci.id THEN 'late' ELSE "
        "'early' END AS position FROM cast_info ci",
        expected_fql="project(dbf.cast_info.add_computed_per_value('position', lambda tf: 'late' if 'id' in tf and 'nr_order' in tf and (tf.id < tf.nr_order) else 'early'), 'id', 'nr_order', 'position').result",
    ),
    Case(
        "case.in_where_on_joined_column",
        "SELECT t.title FROM title t JOIN kind_type kt ON t.kind_id = kt.id "
        "WHERE CASE WHEN kt.kind = 'movie' THEN 1 ELSE 0 END = 1",
        expected_fql="project(filter_values(filter_values(dbf.title, lambda tf: (1 if 'kind' in tf.kind_id and tf.kind_id.kind == 'movie' else 0) == 1), Exists('kind_id')), 'title').result",
    ),
    Case(
        "case.simple_in_select",
        "SELECT t.id, t.production_year, CASE t.production_year WHEN 2003 THEN 'a' "
        "WHEN 2016 THEN 'b' ELSE 'c' END AS tag FROM title t",
        expected_fql="project(dbf.title.add_computed_per_value('tag', lambda tf: 'a' if 'production_year' in tf and tf.production_year == 2003 else 'b' if 'production_year' in tf and tf.production_year == 2016 else 'c'), 'id', 'production_year', 'tag').result",
    ),
    # ------------------------------------------------------------------ #
    # SUBSTRING
    # ------------------------------------------------------------------ #
    Case(
        "substring.with_length",
        "SELECT cn.country_code, SUBSTRING(cn.country_code FROM 2 FOR 2) AS code "
        "FROM company_name cn",
        expected_fql="project(dbf.company_name.add_computed_per_value('code', lambda tf: tf.country_code[1:3]), 'country_code', 'code').result",
    ),
    Case(
        "substring.without_length",
        "SELECT cn.country_code, SUBSTRING(cn.country_code FROM 2) AS rest "
        "FROM company_name cn",
        expected_fql="project(dbf.company_name.add_computed_per_value('rest', lambda tf: tf.country_code[1:]), 'country_code', 'rest').result",
    ),
    Case(
        "substring.from_first_character",
        "SELECT cn.name, SUBSTRING(cn.name FROM 1 FOR 3) AS prefix "
        "FROM company_name cn",
        expected_fql="project(dbf.company_name.add_computed_per_value('prefix', lambda tf: tf.name[0:3]), 'name', 'prefix').result",
    ),
    Case(
        "substring.in_where",
        "SELECT cn.name FROM company_name cn "
        "WHERE SUBSTRING(cn.country_code FROM 2 FOR 2) = 'us'",
        expected_fql="project(filter_values(dbf.company_name, lambda tf: 'country_code' in tf and tf.country_code[1:3] == 'us'), 'name').result",
    ),
    Case(
        "substring.start_below_one",
        "SELECT t.id FROM title AS t WHERE SUBSTRING(t.title, 0, 4) = 'The'",
        expected_fql="project(filter_values(dbf.title, lambda tf: 'title' in tf and tf.title[0:3] == 'The'), 'id').result",
    ),
    Case(
        "substring.negative_start",
        "SELECT t.id FROM title AS t WHERE SUBSTRING(t.title, -2) = 'ix'",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "substring.negative_length",
        "SELECT t.id FROM title AS t WHERE SUBSTRING(t.title, 1, -1) = 'x'",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "substring.column_start",
        "SELECT t.id FROM title AS t WHERE SUBSTRING(t.title FROM t.id) = 'x'",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.SUBSTRING_BOUNDS,
    ),
    # ------------------------------------------------------------------ #
    # CONCAT (|| mapped to +)
    # ------------------------------------------------------------------ #
    Case(
        "concat.dpipe",
        "SELECT cn.name, cn.country_code, cn.name || ' (' || cn.country_code || ')' "
        "AS label FROM company_name cn",
        expected_fql="project(dbf.company_name.add_computed_per_value('label', lambda tf: tf.name + ' (' + tf.country_code + ')'), 'name', 'country_code', 'label').result",
    ),
    Case(
        "concat.function",
        "SELECT cn.name, cn.country_code, CONCAT(cn.name, '/', cn.country_code) "
        "AS label FROM company_name cn",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "concat.in_where",
        "SELECT cn.name FROM company_name cn WHERE cn.country_code || '!' = '[us]!'",
        expected_fql="project(filter_values(dbf.company_name, lambda tf: 'country_code' in tf and tf.country_code + '!' == '[us]!'), 'name').result",
    ),
    Case(
        "concat.without_sql_schema",
        "SELECT name || '!' AS shout FROM test_table",
        reaches=Stage.RENDER,
        expected_fql="project(dbf.test_table.add_computed_per_value('shout', lambda tf: tf.name + '!'), 'shout').result",
        dataset="no_tables",
    ),
    Case(
        "concat.foreign_key",
        "SELECT a.b_id || 'x' AS c FROM a",
        expected_fql="project(dbf.a.add_computed_per_value('c', lambda tf: tf.b_id.id + 'x'), 'c').result",
        reaches=Stage.RENDER,
        dataset="join_graph",
    ),
    Case(
        "concat.source_dropped",
        "SELECT cn.name || ' (' || cn.country_code || ')' AS label "
        "FROM company_name cn",
        reaches=Stage.RENDER,
        expected_fql="project(dbf.company_name.add_computed_per_value('label', lambda tf: tf.name + ' (' + tf.country_code + ')'), 'label').result",
        expected_limitation=Limitation.PROJECT_DROPS_COMPUTED_SOURCE,
    ),
    Case(
        "concat.function_number",
        "SELECT t.title FROM title AS t "
        "WHERE CONCAT(t.title, t.production_year) = 'The Matrix1999'",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "concat.two_columns",
        "SELECT cn.name, cn.country_code, cn.name || cn.country_code AS tagged "
        "FROM company_name cn",
        expected_fql="project(dbf.company_name.add_computed_per_value('tagged', lambda tf: tf.name + tf.country_code), 'name', 'country_code', 'tagged').result",
    ),
    # ------------------------------------------------------------------ #
    # EXTRACT (a part of a stored date or timestamp, via attribute access)
    # ------------------------------------------------------------------ #
    Case(
        "extract.year",
        "SELECT EXTRACT(YEAR FROM o_orderdate) AS o_year, o_orderdate FROM orders "
        "WHERE o_orderkey <= 7",
        expected_fql="project(filter_values(dbf.orders, Lte('o_orderkey', 7)).result.add_computed_per_value('o_year', lambda tf: tf.o_orderdate.year), 'o_year', 'o_orderdate').result",
        dataset="tpch",
    ),
    Case(
        "extract.month",
        "SELECT EXTRACT(MONTH FROM o_orderdate) AS o_month, o_orderdate FROM orders "
        "WHERE o_orderkey <= 7",
        expected_fql="project(filter_values(dbf.orders, Lte('o_orderkey', 7)).result.add_computed_per_value('o_month', lambda tf: tf.o_orderdate.month), 'o_month', 'o_orderdate').result",
        dataset="tpch",
    ),
    Case(
        "extract.day",
        "SELECT EXTRACT(DAY FROM o_orderdate) AS o_day, o_orderdate FROM orders "
        "WHERE o_orderkey <= 7",
        expected_fql="project(filter_values(dbf.orders, Lte('o_orderkey', 7)).result.add_computed_per_value('o_day', lambda tf: tf.o_orderdate.day), 'o_day', 'o_orderdate').result",
        dataset="tpch",
    ),
    Case(
        "extract.hour",
        "SELECT EXTRACT(HOUR FROM ts) AS h, ts FROM events",
        expected_fql="project(dbf.events.add_computed_per_value('h', lambda tf: tf.ts.hour), 'h', 'ts').result",
        dataset="events",
    ),
    Case(
        "extract.minute",
        "SELECT EXTRACT(MINUTE FROM ts) AS m, ts FROM events",
        expected_fql="project(dbf.events.add_computed_per_value('m', lambda tf: tf.ts.minute), 'm', 'ts').result",
        dataset="events",
    ),
    Case(
        "extract.second",
        "SELECT EXTRACT(SECOND FROM ts) AS s, ts FROM events",
        expected_fql="project(dbf.events.add_computed_per_value('s', lambda tf: tf.ts.second), 's', 'ts').result",
        dataset="events",
    ),
    Case(
        "extract.in_where",
        "SELECT o_orderdate FROM orders "
        "WHERE EXTRACT(YEAR FROM o_orderdate) = 1995 AND o_orderkey <= 40",
        expected_fql="project(filter_values(filter_values(dbf.orders, lambda tf: 'o_orderdate' in tf and tf.o_orderdate.year == 1995), Lte('o_orderkey', 40)), 'o_orderdate').result",
        dataset="tpch",
    ),
    Case(
        "extract.unsupported_part",
        "SELECT EXTRACT(QUARTER FROM o_orderdate) AS q FROM orders",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
        dataset="tpch",
    ),
    Case(
        "extract.timezone_part",
        "SELECT EXTRACT(TIMEZONE_HOUR FROM o_orderdate) AS z FROM orders",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.EXTRACT_TIMEZONE,
        dataset="tpch",
    ),
    # ------------------------------------------------------------------ #
    # Scalar functions
    # ------------------------------------------------------------------ #
    Case(
        "function.coalesce",
        "SELECT COALESCE(t.title, 'untitled') AS name FROM title t",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.UNSUPPORTED_EXPRESSION,
    ),
    Case(
        "function.upper",
        "SELECT UPPER(t.title) AS name FROM title t",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.UNSUPPORTED_EXPRESSION,
    ),
    Case(
        "function.trim",
        "SELECT TRIM(LEADING 'T' FROM t.title) AS name FROM title t",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.UNSUPPORTED_EXPRESSION,
    ),
    Case(
        "function.char_length",
        "SELECT t.title FROM title t WHERE CHAR_LENGTH(t.title) > 10",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.UNSUPPORTED_EXPRESSION,
    ),
    Case(
        "function.position",
        "SELECT t.title FROM title t WHERE POSITION('Matrix' IN t.title) > 1",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.UNSUPPORTED_EXPRESSION,
    ),
    Case(
        "function.current_date",
        "SELECT t.title FROM title t WHERE t.production_year < EXTRACT(YEAR "
        "FROM CURRENT_DATE)",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.UNSUPPORTED_EXPRESSION,
    ),
    # ------------------------------------------------------------------ #
    # CAST and date/datetime literals
    # ------------------------------------------------------------------ #
    Case(
        "literal.date",
        "SELECT l_shipdate FROM lineitem WHERE l_shipdate <= DATE '1992-01-10'",
        expected_fql="project(filter_values(dbf.lineitem, Lte('l_shipdate', date(1992, 1, 10))), 'l_shipdate').result",
        dataset="tpch",
    ),
    Case(
        "literal.date_unpadded",
        "SELECT o.o_orderkey FROM orders o WHERE o.o_orderdate < DATE '1995-3-1'",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.TEMPORAL_LITERAL,
        dataset="tpch",
    ),
    Case(
        "literal.datetime",
        "SELECT * FROM events WHERE ts <= TIMESTAMP '1998-12-01 12:30:00'",
        expected_fql="project(filter_values(dbf.events, Lte('ts', datetime(1998, 12, 1, 12, 30, 0, 0))), 'id', 'label', 'ts').result",
        dataset="events",
    ),
    Case(
        "literal.datetime_microseconds",
        "SELECT * FROM events WHERE ts <= TIMESTAMP '1998-12-01 12:30:00.5'",
        expected_fql="project(filter_values(dbf.events, Lte('ts', datetime(1998, 12, 1, 12, 30, 0, 500000))), 'id', 'label', 'ts').result",
        dataset="events",
    ),
    Case(
        "cast.int",
        "SELECT l_quantity, CAST(l_quantity AS INT) AS q FROM lineitem",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.INEXACT_CAST,
        dataset="tpch",
    ),
    Case(
        "cast.interval",
        "SELECT CAST(t.id AS INTERVAL DAY) AS i FROM title t",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.INEXACT_CAST,
    ),
    # the rows match without the CAST too: the comparison reads a Decimal as a float
    Case(
        "cast.double",
        "SELECT l_quantity, CAST(l_quantity AS DOUBLE) AS q FROM lineitem "
        "WHERE l_orderkey <= 3",
        expected_fql="project(filter_values(dbf.lineitem, Lte('l_orderkey__o_orderkey', 3)).result.add_computed_per_value('q', lambda tf: float(tf.l_quantity)), 'l_quantity', 'q').result",
        dataset="tpch",
    ),
    Case(
        "cast.foreign_key_to_double",
        "SELECT CAST(mc.company_id AS DOUBLE) AS d FROM movie_companies AS mc",
        expected_fql="project(dbf.movie_companies.add_computed_per_value('d', lambda tf: float(tf.company_id.id)), 'd').result",
        reaches=Stage.RENDER,
        expected_limitation=Limitation.PROJECT_DROPS_COMPUTED_SOURCE,
    ),
    Case(
        "cast.unsupported_type",
        "SELECT CAST(o_totalprice AS JSON) AS j FROM orders",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
        dataset="tpch",
    ),
    Case(
        "cast.decimal_scale",
        "SELECT t.title FROM title t "
        "WHERE CAST(t.production_year / 7.0 AS DECIMAL(10, 1)) = 286.9",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.INEXACT_CAST,
    ),
    Case(
        "cast.float_single_precision",
        "SELECT t.title FROM title t "
        "WHERE CAST(t.production_year / 7.0 AS FLOAT) = t.production_year / 7.0",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.INEXACT_CAST,
    ),
    Case(
        "cast.date_column_to_timestamp",
        "SELECT o.o_orderkey FROM orders AS o "
        "WHERE CAST(o.o_orderdate AS TIMESTAMP) = TIMESTAMP '1996-01-02 00:00:00'",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.TEMPORAL_CAST,
        dataset="tpch",
    ),
    Case(
        "cast.text_column_to_date",
        "SELECT o.o_orderkey FROM orders AS o "
        "WHERE CAST(o.o_comment AS DATE) = DATE '1996-01-02'",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.TEMPORAL_CAST,
        dataset="tpch",
    ),
    Case(
        "cast.timestamp_text_to_date",
        "SELECT o.o_orderkey FROM orders AS o "
        "WHERE o.o_orderdate = CAST('1996-01-02 10:00:00' AS DATE)",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
        dataset="tpch",
    ),
    Case(
        "cast.date_without_sql_schema",
        "SELECT CAST(ts AS DATE) AS day FROM events",
        reaches=Stage.RENDER,
        expected_fql="project(dbf.events.add_computed_per_value('day', lambda tf: tf.ts), 'day').result",
        dataset="no_tables",
    ),
    # the CAST changes nothing: the case pins that a DATE passes through
    Case(
        "cast.date_of_date_column_in_update",
        "UPDATE orders SET o_orderdate = CAST(o_orderdate AS DATE) "
        "WHERE o_orderkey = 1; SELECT o.o_orderkey, o.o_orderdate FROM orders o "
        "WHERE o.o_orderkey = 1",
        expected_fql="for value, new in [(value, [value.o_orderdate]) for value in filter_values(dbf.orders, Eq('o_orderkey', 1)).result.values()]:\n    [value.o_orderdate] = new\nproject(filter_values(dbf.orders, Eq('o_orderkey', 1)), 'o_orderkey', 'o_orderdate').result",
        dataset="tpch",
    ),
    Case(
        "where.date_against_timestamp",
        "SELECT o.o_orderkey FROM orders AS o "
        "WHERE o.o_orderdate = TIMESTAMP '1996-01-02 00:00:00'",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
        dataset="tpch",
    ),
    Case(
        "where.date_interval_against_timestamp",
        "SELECT o.o_orderkey FROM orders AS o "
        "WHERE o.o_orderdate + INTERVAL '1' DAY IN (TIMESTAMP '1996-01-03 00:00:00')",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
        dataset="tpch",
    ),
    Case(
        "where.in_subquery_date_against_timestamp",
        "SELECT o.o_orderkey FROM orders o "
        "WHERE o.o_orderdate IN (SELECT TIMESTAMP '1996-01-02 00:00:00' AS t "
        "FROM orders AS o2)",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
        dataset="tpch",
    ),
    Case(
        "where.between_date_against_timestamp_in_update",
        "UPDATE orders SET o_comment = 'x' "
        "WHERE o_orderdate BETWEEN TIMESTAMP '1996-01-02 00:00:00' "
        "AND DATE '1996-01-03'",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
        dataset="tpch",
    ),
    Case(
        "where.date_against_timestamp_parenthesized_in_delete",
        "DELETE FROM orders WHERE (o_orderdate) = TIMESTAMP '1996-01-02 00:00:00'",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
        dataset="tpch",
    ),
    Case(
        "cast.column_to_time",
        "SELECT CAST(t.title AS TIME) AS c FROM title t",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.TEMPORAL_CAST,
    ),
    Case(
        "cast.text_literal_to_time",
        "SELECT CAST('10:00:00' AS TIME) AS c FROM title t",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.TEMPORAL_LITERAL,
    ),
    Case(
        "cast.varchar_length",
        "SELECT CAST(t.title AS VARCHAR(5)) AS c FROM title t",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.INEXACT_CAST,
    ),
    # ------------------------------------------------------------------ #
    # INTERVAL (days via timedelta, months / years via relativedelta)
    # ------------------------------------------------------------------ #
    Case(
        "interval.months",
        "SELECT l_commitdate FROM lineitem "
        "WHERE l_commitdate < l_shipdate - INTERVAL '3' MONTH",
        expected_fql="project(filter_values(dbf.lineitem, lambda tf: 'l_commitdate' in tf and 'l_shipdate' in tf and (tf.l_commitdate < tf.l_shipdate - relativedelta(months=3))), 'l_commitdate').result",
        dataset="tpch",
    ),
    Case(
        "interval.days",
        "SELECT l_commitdate FROM lineitem "
        "WHERE l_commitdate < l_shipdate - INTERVAL '90' DAY",
        expected_fql="project(filter_values(dbf.lineitem, lambda tf: 'l_commitdate' in tf and 'l_shipdate' in tf and (tf.l_commitdate < tf.l_shipdate - timedelta(days=90))), 'l_commitdate').result",
        dataset="tpch",
    ),
    Case(
        "interval.years",
        "SELECT o_orderdate, o_orderdate + INTERVAL '1' YEAR AS due FROM orders "
        "WHERE o_orderkey <= 7",
        reaches=Stage.EXECUTE,
        expected_fql="project(filter_values(dbf.orders, Lte('o_orderkey', 7)).result.add_computed_per_value('due', lambda tf: tf.o_orderdate + relativedelta(years=1)), 'o_orderdate', 'due').result",
        expected_limitation=Limitation.DATE_VS_TIMESTAMP,
        dataset="tpch",
    ),
    Case(
        "interval.unsupported_unit",
        "SELECT * FROM orders "
        "WHERE o_orderdate < DATE '1995-03-01' + INTERVAL '2' DECADE",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
        dataset="tpch",
    ),
    Case(
        "interval.minutes_on_timestamp",
        "SELECT ts + INTERVAL '90' MINUTE AS later, ts FROM events",
        expected_fql="project(dbf.events.add_computed_per_value('later', lambda tf: tf.ts + timedelta(minutes=90)), 'later', 'ts').result",
        dataset="events",
    ),
    Case(
        "interval.hours_on_timestamp",
        "SELECT ts + INTERVAL '5' HOUR AS later, ts FROM events",
        expected_fql="project(dbf.events.add_computed_per_value('later', lambda tf: tf.ts + timedelta(hours=5)), 'later', 'ts').result",
        dataset="events",
    ),
    Case(
        "interval.seconds_on_timestamp",
        "SELECT ts + INTERVAL '7' SECOND AS later, ts FROM events",
        expected_fql="project(dbf.events.add_computed_per_value('later', lambda tf: tf.ts + timedelta(seconds=7)), 'later', 'ts').result",
        dataset="events",
    ),
    Case(
        "interval.span",
        "SELECT ts + INTERVAL '1 2' DAY TO HOUR AS later, ts FROM events",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.UNSUPPORTED_EXPRESSION,
        dataset="events",
    ),
    Case(
        "interval.fractional_seconds",
        "SELECT ts + INTERVAL '1.5' SECOND AS later, ts FROM events",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.UNSUPPORTED_EXPRESSION,
        dataset="events",
    ),
    Case(
        "interval.compared_to_interval",
        "SELECT ts FROM events WHERE INTERVAL '3' HOUR > INTERVAL '2' HOUR",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.INEXACT_INTERVAL,
        dataset="events",
    ),
    Case(
        "interval.hours_on_date",
        "SELECT l_commitdate FROM lineitem "
        "WHERE l_commitdate < l_shipdate - INTERVAL '3' HOUR",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
        dataset="tpch",
    ),
    Case(
        "interval.span_on_date",
        "SELECT o_orderkey FROM orders "
        "WHERE o_orderdate < DATE '1995-03-01' + INTERVAL '1 2' DAY TO HOUR",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.UNSUPPORTED_EXPRESSION,
        dataset="tpch",
    ),
    Case(
        "interval.hours_on_date_in_update",
        "UPDATE orders SET o_orderdate = o_orderdate + INTERVAL '3' HOUR "
        "WHERE o_orderkey = 1",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.INEXACT_INTERVAL,
        dataset="tpch",
    ),
    Case(
        "interval.hours_on_timestamp_literal_in_update",
        "UPDATE orders SET o_comment = 'x' WHERE o_orderkey = 1 "
        "AND TIMESTAMP '1996-01-02 00:00:00' + INTERVAL '5' HOUR > TIMESTAMP "
        "'1996-01-02 04:00:00'; SELECT o.o_orderkey, o.o_comment FROM orders o "
        "WHERE o.o_orderkey <= 3",
        expected_fql="for value, new in [(value, ['x']) for value in filter_values(filter_values(dbf.orders, lambda tf: datetime(1996, 1, 2, 0, 0, 0, 0) + timedelta(hours=5) > datetime(1996, 1, 2, 4, 0, 0, 0)), Eq('o_orderkey', 1)).result.values()]:\n    [value.o_comment] = new\nproject(filter_values(dbf.orders, Lte('o_orderkey', 3)), 'o_orderkey', 'o_comment').result",
        dataset="tpch",
    ),
    Case(
        "interval.plural_unit",
        "SELECT o_orderkey FROM orders "
        "WHERE o_orderdate < DATE '1995-03-01' + INTERVAL '3 months'",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
        dataset="tpch",
    ),
    # next three cases: the optimizer would fold the sub-day shift into a date literal
    Case(
        "interval.hours_after_days_on_date",
        "SELECT o_orderkey FROM orders "
        "WHERE o_orderdate + INTERVAL '1' DAY + INTERVAL '3' HOUR < DATE '1995-03-01'",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
        dataset="tpch",
    ),
    Case(
        "interval.hours_on_date_against_date",
        "SELECT o_orderkey FROM orders "
        "WHERE o_orderdate + INTERVAL '3' HOUR < DATE '1995-03-01'",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
        dataset="tpch",
    ),
    Case(
        "interval.minutes_on_date_literal",
        "SELECT o_orderkey FROM orders "
        "WHERE o_orderdate < DATE '1995-03-01' + INTERVAL '90' MINUTE",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
        dataset="tpch",
    ),
    Case(
        "interval.divided",
        "SELECT e.ts - INTERVAL '3' DAY / 2 AS x FROM events e",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.INEXACT_INTERVAL,
        dataset="events",
    ),
    Case(
        "interval.times_fraction",
        "SELECT e.ts - INTERVAL '3' DAY * 1.5 AS x FROM events e",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.INEXACT_INTERVAL,
        dataset="events",
    ),
    Case(
        "interval.fraction_times",
        "SELECT e.ts - 1.5 * INTERVAL '3' DAY AS x FROM events e",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.INEXACT_INTERVAL,
        dataset="events",
    ),
    Case(
        "interval.fractional_days",
        "SELECT e.id, e.ts + INTERVAL '1.5' DAY AS x FROM events e",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
        dataset="events",
    ),
    # ------------------------------------------------------------------ #
    # Multi-statement scripts
    # ------------------------------------------------------------------ #
    Case(
        "script.two_statements",
        "SELECT t.title FROM title t; SELECT n.name FROM name n",
        expected_fql="project(dbf.title, 'title').result\nproject(dbf.name, 'name').result",
    ),
    Case(
        "script.same_table_twice",
        "SELECT t.title FROM title t WHERE t.production_year < 2005; "
        "SELECT t.title FROM title t WHERE t.production_year >= 2005",
        expected_fql="project(filter_values(dbf.title, Lt('production_year', 2005)), 'title').result\nproject(filter_values(dbf.title, Gte('production_year', 2005)), 'title').result",
    ),
    Case(
        "script.trailing_semicolon",
        "SELECT t.title FROM title t;",
        expected_fql="project(dbf.title, 'title').result",
    ),
    Case(
        "script.later_statement_fails",
        "SELECT t.title FROM title t; SELECT t.title FROM title t LIMIT 3",
        reaches=Stage.PARSE_IR,
        expected_fql="project(dbf.title, 'title').result",
        expected_limitation=Limitation.LIMIT_WITHOUT_ORDER,
    ),
    Case(
        "script.insert_update_select",
        "INSERT INTO keyword (id, keyword, phonetic_code) "
        "VALUES (900, 'noir', 'N600'); "
        "UPDATE keyword SET keyword = 'neo-noir' WHERE id = 900; "
        "SELECT k.id, k.keyword FROM keyword k WHERE k.id = 900",
        expected_fql="dbf.keyword[900] = TF({'id': 900, 'keyword': 'noir', 'phonetic_code': 'N600'}, frozen=False)\nfor value, new in [(value, ['neo-noir']) for value in filter_values(dbf.keyword, Eq('id', 900)).result.values()]:\n    [value.keyword] = new\nproject(filter_values(dbf.keyword, Eq('id', 900)), 'id', 'keyword').result",
    ),
    Case(
        "script.three_selects",
        "SELECT t.title FROM title t WHERE t.id = 1; "
        "SELECT k.keyword FROM keyword k WHERE k.id = 2; "
        "SELECT kt.kind FROM kind_type kt WHERE kt.id = 3",
        expected_fql="project(filter_values(dbf.title, Eq('id', 1)), 'title').result\nproject(filter_values(dbf.keyword, Eq('id', 2)), 'keyword').result\nproject(filter_values(dbf.kind_type, Eq('id', 3)), 'kind').result",
    ),
    # ------------------------------------------------------------------ #
    # INSERT
    # ------------------------------------------------------------------ #
    Case(
        "insert.values",
        "INSERT INTO keyword (id, keyword, phonetic_code) "
        "VALUES (900, 'noir', 'N600'); "
        "SELECT k.keyword FROM keyword k WHERE k.id = 900",
        expected_fql="dbf.keyword[900] = TF({'id': 900, 'keyword': 'noir', 'phonetic_code': 'N600'}, frozen=False)\nproject(filter_values(dbf.keyword, Eq('id', 900)), 'keyword').result",
    ),
    Case(
        "insert.multiple_rows",
        "INSERT INTO keyword (id, keyword, phonetic_code) "
        "VALUES (900, 'noir', 'N600'), (901, 'heist', 'H230'); "
        "SELECT k.keyword FROM keyword k WHERE k.id >= 900",
        expected_fql="dbf.keyword[900] = TF({'id': 900, 'keyword': 'noir', 'phonetic_code': 'N600'}, frozen=False)\ndbf.keyword[901] = TF({'id': 901, 'keyword': 'heist', 'phonetic_code': 'H230'}, frozen=False)\nproject(filter_values(dbf.keyword, Gte('id', 900)), 'keyword').result",
    ),
    Case(
        "insert.foreign_key",
        "INSERT INTO aka_name (id, person_id, name) VALUES (900, 1, 'Nocturne'); "
        "SELECT a.name FROM aka_name a WHERE a.id = 900",
        expected_fql="dbf.aka_name[900] = TF({'id': 900, 'person_id': dbf.name[1], 'name': 'Nocturne'}, frozen=False)\nproject(filter_values(dbf.aka_name, Eq('id', 900)), 'name').result",
    ),
    Case(
        "insert.foreign_key_followed",
        "INSERT INTO aka_name (id, person_id, name) VALUES (900, 1, 'Nocturne'); "
        "SELECT a.id, n.name FROM aka_name a JOIN name n ON a.person_id = n.id "
        "WHERE a.id = 900",
        expected_fql="dbf.aka_name[900] = TF({'id': 900, 'person_id': dbf.name[1], 'name': 'Nocturne'}, frozen=False)\nproject(filter_values(dbf.aka_name, And(Exists('person_id'), Eq('id', 900))), 'id', 'person_id.name').result",
    ),
    Case(
        "insert.foreign_key_in_primary_key",
        "INSERT INTO partsupp (ps_partkey, ps_suppkey, ps_availqty, ps_supplycost, "
        "ps_comment) VALUES (2, 1, 5, 2.00, 'x'); "
        "SELECT p.p_name, s.s_name, ps.ps_availqty FROM partsupp ps JOIN part p "
        "ON ps.ps_partkey = p.p_partkey JOIN supplier s "
        "ON ps.ps_suppkey = s.s_suppkey WHERE ps.ps_comment = 'x'",
        expected_fql="dbf.partsupp[2, 1] = TF({'ps_partkey': dbf.part[2], 'ps_suppkey': dbf.supplier[1], 'ps_availqty': 5, 'ps_supplycost': Decimal('2.00'), 'ps_comment': 'x'}, frozen=False)\nproject(filter_values(dbf.partsupp, And(Exists('ps_partkey'), Exists('ps_suppkey'), Eq('ps_comment', 'x'))), 'ps_partkey.p_name', 'ps_suppkey.s_name', 'ps_availqty').result",
        dataset="tpch",
    ),
    Case(
        "insert.dangling_foreign_key",
        "INSERT INTO aka_name (id, person_id, name) VALUES (901, 999999, 'Ghost')",
        reaches=Stage.RENDER,
        expected_fql="dbf.aka_name[901] = TF({'id': 901, 'person_id': dbf.name[999999], 'name': 'Ghost'}, frozen=False)",
        expected_limitation=Limitation.REFERENTIAL_INTEGRITY,
    ),
    Case(
        "insert.foreign_key_renamed_reference",
        "INSERT INTO a (id, b_r_id) VALUES (9, 1)",
        reaches=Stage.RENDER,
        expected_fql="dbf.a[9] = TF({'id': 9, 'renamed': dbf.b[1]}, frozen=False)",
        dataset="join_graph",
    ),
    Case(
        "insert.null_foreign_key",
        "INSERT INTO aka_name (id, person_id, name) VALUES (907, NULL, 'x')",
        reaches=Stage.RENDER,
        expected_fql="dbf.aka_name[907] = TF({'id': 907, 'name': 'x'}, frozen=False)",
        expected_limitation=Limitation.NULL_FOREIGN_KEY_INSERT,
    ),
    Case(
        "insert.without_columns",
        "INSERT INTO keyword VALUES (900, 'noir', 'N600')",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.INSERT_WITHOUT_COLUMNS,
        dataset="no_tables",
    ),
    Case(
        "insert.from_select",
        "INSERT INTO keyword (id, keyword) SELECT k.id, k.keyword FROM keyword k",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.INSERT_FROM_SELECT,
        dataset="no_tables",
    ),
    Case(
        "insert.or_ignore",
        "INSERT OR IGNORE INTO keyword (id, keyword, phonetic_code) "
        "VALUES (1, 'noir', 'N600')",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "insert.on_conflict",
        "INSERT INTO keyword (id, keyword, phonetic_code) VALUES (1, 'noir', 'N600') "
        "ON CONFLICT DO NOTHING",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "insert.unlisted_column",
        "INSERT INTO kind_type (id) VALUES (99); "
        "SELECT kt.id, kt.kind FROM kind_type AS kt WHERE kt.id = 99",
        expected_fql="dbf.kind_type[99] = TF({'id': 99}, frozen=False)\nproject(filter_values(dbf.kind_type, Eq('id', 99)), 'id', 'kind').result",
    ),
    Case(
        "insert.columns_out_of_listing_order",
        "INSERT INTO keyword (keyword, id) VALUES ('noir', 900); "
        "SELECT k.keyword, k.phonetic_code FROM keyword k WHERE k.id = 900",
        expected_fql="dbf.keyword[900] = TF({'id': 900, 'keyword': 'noir'}, frozen=False)\nproject(filter_values(dbf.keyword, Eq('id', 900)), 'keyword', 'phonetic_code').result",
    ),
    Case(
        "insert.null_column",
        "CREATE TABLE g (id INT PRIMARY KEY, label VARCHAR); "
        "INSERT INTO g (id, label) VALUES (1, NULL), (2, 'noir'); "
        "SELECT g.id FROM g WHERE g.label IS NULL",
        expected_fql="dbf.g = RF({}, frozen=False)\ndbf.g[1] = TF({'id': 1}, frozen=False)\ndbf.g[2] = TF({'id': 2, 'label': 'noir'}, frozen=False)\nproject(filter_values(dbf.g, Missing('label')), 'id').result",
    ),
    Case(
        "insert.parenthesized_null",
        "INSERT INTO kind_type (id, kind) VALUES (99, (NULL)); "
        "SELECT kt.id FROM kind_type AS kt WHERE kt.kind IS NULL",
        expected_fql="dbf.kind_type[99] = TF({'id': 99}, frozen=False)\nproject(filter_values(dbf.kind_type, Missing('kind')), 'id').result",
    ),
    Case(
        "insert.without_sql_schema",
        "INSERT INTO d (id, label) VALUES (1, 'noir')",
        reaches=Stage.RENDER,
        expected_fql="dbf.d[1] = TF({'id': 1, 'label': 'noir'}, frozen=False)",
        dataset="join_graph",
    ),
    Case(
        "insert.literal_converted_by_sql",
        "INSERT INTO kind_type (id, kind) VALUES (100, 5)",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "insert.string_into_integer",
        "INSERT INTO kind_type (id, kind) VALUES ('100', 'x')",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "insert.second_row_converted",
        "INSERT INTO kind_type (id, kind) VALUES (100, 'a'), (101, 3)",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "insert.integer_into_boolean",
        "CREATE TABLE flag (id INT PRIMARY KEY, done BOOLEAN); "
        "INSERT INTO flag (id, done) VALUES (1, 1)",
        reaches=Stage.OPTIMIZE,
        expected_fql="dbf.flag = RF({}, frozen=False)",
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "insert.date_into_timestamp",
        "CREATE TABLE sample (id INT PRIMARY KEY, taken TIMESTAMP); "
        "INSERT INTO sample (id, taken) VALUES (1, DATE '2020-01-01')",
        reaches=Stage.OPTIMIZE,
        expected_fql="dbf.sample = RF({}, frozen=False)",
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "insert.literals_of_each_type_family",
        "CREATE TABLE sample (id INT PRIMARY KEY, label VARCHAR, ratio DECIMAL(4, 1), "
        "score DOUBLE, taken TIMESTAMP, done BOOLEAN); "
        "INSERT INTO sample (id, label, ratio, score, taken, done) "
        "VALUES (-1, 'a', 3.0, 1.5E0, TIMESTAMP '2020-01-01 10:00:00', TRUE); "
        "SELECT s.id, s.label, s.ratio, s.score, s.taken, s.done FROM sample s",
        expected_fql="dbf.sample = RF({}, frozen=False)\ndbf.sample[-1] = TF({'id': -1, 'label': 'a', 'ratio': Decimal('3.0'), 'score': 1.5, 'taken': datetime(2020, 1, 1, 10, 0, 0, 0), 'done': True}, frozen=False)\nproject(dbf.sample, 'id', 'label', 'ratio', 'score', 'taken', 'done').result",
    ),
    # no code raises this limitation: FDM refuses the tuple without its reference
    Case(
        "insert.omitted_foreign_key",
        "INSERT INTO aka_name (id, name) VALUES (907, 'Nocturne')",
        reaches=Stage.RENDER,
        expected_fql="dbf.aka_name[907] = TF({'id': 907, 'name': 'Nocturne'}, frozen=False)",
        expected_limitation=Limitation.NULL_FOREIGN_KEY_INSERT,
    ),
    Case(
        "insert.computed_value",
        "INSERT INTO kind_type (id, kind) VALUES (5, 'mini' || ' series'); "
        "SELECT kt.id, kt.kind FROM kind_type kt",
        expected_fql="dbf.kind_type[5] = TF({'id': 5, 'kind': 'mini' + ' series'}, frozen=False)\nproject(dbf.kind_type, 'id', 'kind').result",
    ),
    Case(
        "insert.computed_key",
        "INSERT INTO kind_type (id, kind) VALUES (4 + 1, 'mini series'); "
        "SELECT kt.id, kt.kind FROM kind_type kt",
        expected_fql="dbf.kind_type[4 + 1] = TF({'id': 4 + 1, 'kind': 'mini series'}, frozen=False)\nproject(dbf.kind_type, 'id', 'kind').result",
    ),
    Case(
        "insert.decimal_product",
        "CREATE TABLE sample (id INT PRIMARY KEY, r DECIMAL(4, 1)); "
        "INSERT INTO sample (id, r) VALUES (1, 1.5 * 1.5)",
        reaches=Stage.OPTIMIZE,
        expected_fql="dbf.sample = RF({}, frozen=False)",
        expected_limitation=Limitation.LITERAL_TYPE_COERCION,
    ),
    Case(
        "insert.computed_converted",
        "CREATE TABLE sample (id INT PRIMARY KEY, n INT); "
        "INSERT INTO sample (id, n) VALUES (1, 1.5 + 1)",
        reaches=Stage.OPTIMIZE,
        expected_fql="dbf.sample = RF({}, frozen=False)",
        expected_limitation=Limitation.LITERAL_TYPE_COERCION,
    ),
    Case(
        "insert.scalar_subquery_value",
        "INSERT INTO kind_type (id, kind) VALUES (5, (SELECT kt.kind "
        "FROM kind_type kt WHERE kt.id = 1))",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.SCALAR_SUBQUERY_ROWS,
    ),
    Case(
        "insert.empty_row",
        "INSERT INTO kind_type VALUES ()",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    # ------------------------------------------------------------------ #
    # DELETE / TRUNCATE
    # ------------------------------------------------------------------ #
    Case(
        "delete.where",
        "INSERT INTO keyword (id, keyword, phonetic_code) "
        "VALUES (900, 'noir', 'N600'); DELETE FROM keyword WHERE keyword.id = 900; "
        "SELECT COUNT(*) AS c FROM keyword",
        expected_fql="dbf.keyword[900] = TF({'id': 900, 'keyword': 'noir', 'phonetic_code': 'N600'}, frozen=False)\nfor key in list(filter_values(dbf.keyword, Eq('id', 900)).result.keys()):\n    del dbf.keyword[key]\naggregate(dbf.keyword, c=Count()).result",
    ),
    Case(
        "delete.all",
        "CREATE TABLE genre (id INT PRIMARY KEY, label VARCHAR); "
        "INSERT INTO genre (id, label) VALUES (1, 'noir'); "
        "DELETE FROM genre; "
        "SELECT COUNT(*) AS c FROM genre",
        expected_fql="dbf.genre = RF({}, frozen=False)\ndbf.genre[1] = TF({'id': 1, 'label': 'noir'}, frozen=False)\nfor key in list(dbf.genre.keys()):\n    del dbf.genre[key]\naggregate(dbf.genre, c=Count()).result",
    ),
    Case(
        "delete.truncate",
        "TRUNCATE TABLE keyword",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "delete.referenced_row",
        "DELETE FROM keyword WHERE keyword.id = 1; "
        "SELECT COUNT(*) AS c FROM keyword",
        reaches=Stage.RENDER,
        expected_fql="for key in list(filter_values(dbf.keyword, Eq('id', 1)).result.keys()):\n    del dbf.keyword[key]",
        expected_limitation=Limitation.REFERENTIAL_INTEGRITY,
    ),
    Case(
        "delete.aliased_target",
        "DELETE FROM keyword AS k WHERE k.id = 1",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "delete.using",
        "DELETE FROM keyword USING title AS t WHERE keyword.id = t.id",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "delete.scalar_subquery_unaliased",
        "INSERT INTO keyword (id, keyword, phonetic_code) "
        "VALUES (900, 'noir', 'N600'); "
        "DELETE FROM keyword WHERE id = (SELECT MAX(k2.id) FROM keyword AS k2); "
        "SELECT COUNT(*) AS c FROM keyword",
        expected_fql="dbf.keyword[900] = TF({'id': 900, 'keyword': 'noir', 'phonetic_code': 'N600'}, frozen=False)\nfor key in list(filter_values(dbf.keyword, lambda tf: 'id' in tf and tf.id == aggregate(dbf.keyword, _col_0=Max('id')).result._col_0).result.keys()):\n    del dbf.keyword[key]\naggregate(dbf.keyword, c=Count()).result",
    ),
    Case(
        "delete.multi_table",
        "DELETE k FROM keyword AS k JOIN movie_keyword AS mk ON mk.keyword_id = k.id",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "delete.foreign_key_unqualified",
        "DELETE FROM movie_companies WHERE company_id = 1; "
        "SELECT COUNT(*) AS c FROM movie_companies",
        expected_fql="for key in list(filter_values(dbf.movie_companies, Eq('company_id__id', 1)).result.keys()):\n    del dbf.movie_companies[key]\naggregate(dbf.movie_companies, c=Count()).result",
    ),
    Case(
        "delete.foreign_key_in_unqualified_subquery",
        "DELETE FROM movie_link WHERE id IN (SELECT movie_id FROM movie_companies); "
        "SELECT COUNT(*) AS c FROM movie_link",
        expected_fql="for key in list(filter_values(dbf.movie_link, lambda tf: 'id' in tf and tf.id in [x.value.movie_id.id for x in dbf.movie_companies]).result.keys()):\n    del dbf.movie_link[key]\naggregate(dbf.movie_link, c=Count()).result",
    ),
    Case(
        "delete.scalar_subquery_row",
        "DELETE FROM title WHERE production_year = "
        "(SELECT t2.production_year AS y FROM title AS t2 WHERE t2.id = 2)",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.SCALAR_SUBQUERY_ROWS,
    ),
    Case(
        "delete.foreign_key_parenthesized",
        "DELETE FROM movie_companies WHERE (company_id) = 1; "
        "SELECT COUNT(*) AS n FROM movie_companies AS mc",
        expected_fql="for key in list(filter_values(dbf.movie_companies, lambda tf: 'company_id' in tf and tf.company_id.id == 1).result.keys()):\n    del dbf.movie_companies[key]\naggregate(dbf.movie_companies, n=Count()).result",
    ),
    Case(
        "delete.foreign_keys_between",
        "DELETE FROM complete_cast WHERE subject_id BETWEEN status_id "
        "AND status_id; "
        "SELECT COUNT(*) AS c FROM complete_cast",
        expected_fql="for key in list(filter_values(dbf.complete_cast, And(Gte('subject_id__id', Ref('status_id__id')), Lte('subject_id__id', Ref('status_id__id')))).result.keys()):\n    del dbf.complete_cast[key]\naggregate(dbf.complete_cast, c=Count()).result",
    ),
    Case(
        "delete.derived_table_in_subquery",
        "DELETE FROM aka_title WHERE id IN (SELECT x.id FROM (SELECT at.id "
        "FROM aka_title at) x)",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.DERIVED_TABLE_IN_WRITE,
    ),
    Case(
        "delete.scalar_subquery",
        "INSERT INTO keyword (id, keyword, phonetic_code) "
        "VALUES (900, 'noir', 'N600'); "
        "DELETE FROM keyword WHERE id = (SELECT MAX(k2.id) AS m FROM keyword AS k2); "
        "SELECT k.id, k.keyword FROM keyword k WHERE k.id > 9",
        expected_fql="dbf.keyword[900] = TF({'id': 900, 'keyword': 'noir', 'phonetic_code': 'N600'}, frozen=False)\nfor key in list(filter_values(dbf.keyword, lambda tf: 'id' in tf and tf.id == aggregate(dbf.keyword, m=Max('id')).result.m).result.keys()):\n    del dbf.keyword[key]\nproject(filter_values(dbf.keyword, Gt('id', 9)), 'id', 'keyword').result",
    ),
    Case(
        "delete.matches_no_row",
        "DELETE FROM keyword WHERE id = 999; SELECT COUNT(*) AS c FROM keyword",
        expected_fql="for key in list(filter_values(dbf.keyword, Eq('id', 999)).result.keys()):\n    del dbf.keyword[key]\naggregate(dbf.keyword, c=Count()).result",
    ),
    Case(
        "delete.in_list",
        "INSERT INTO keyword (id, keyword, phonetic_code) "
        "VALUES (900, 'noir', 'N600'), (901, 'heist', 'H230'); "
        "DELETE FROM keyword WHERE id IN (900, 901); SELECT COUNT(*) AS c FROM keyword",
        expected_fql="dbf.keyword[900] = TF({'id': 900, 'keyword': 'noir', 'phonetic_code': 'N600'}, frozen=False)\ndbf.keyword[901] = TF({'id': 901, 'keyword': 'heist', 'phonetic_code': 'H230'}, frozen=False)\nfor key in list(filter_values(dbf.keyword, In('id', [900, 901])).result.keys()):\n    del dbf.keyword[key]\naggregate(dbf.keyword, c=Count()).result",
    ),
    # ------------------------------------------------------------------ #
    # UPDATE
    # ------------------------------------------------------------------ #
    Case(
        "update.set",
        "UPDATE keyword SET phonetic_code = 'X000' WHERE id = 1; "
        "SELECT k.id, k.phonetic_code FROM keyword k WHERE k.id <= 2",
        expected_fql="for value, new in [(value, ['X000']) for value in filter_values(dbf.keyword, Eq('id', 1)).result.values()]:\n    [value.phonetic_code] = new\nproject(filter_values(dbf.keyword, Lte('id', 2)), 'id', 'phonetic_code').result",
    ),
    Case(
        "update.set_default",
        "UPDATE keyword SET phonetic_code = DEFAULT WHERE id = 1",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.UNSUPPORTED_EXPRESSION,
    ),
    Case(
        "update.between",
        "UPDATE keyword SET phonetic_code = 'X000' WHERE id BETWEEN 1 AND 2; "
        "SELECT k.id, k.phonetic_code FROM keyword k WHERE k.id <= 3",
        expected_fql="for value, new in [(value, ['X000']) for value in filter_values(dbf.keyword, And(Gte('id', 1), Lte('id', 2))).result.values()]:\n    [value.phonetic_code] = new\nproject(filter_values(dbf.keyword, Lte('id', 3)), 'id', 'phonetic_code').result",
    ),
    Case(
        "update.between_null",
        "UPDATE keyword SET phonetic_code = 'X' WHERE id BETWEEN NULL AND 2",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.NULL_LITERAL_COMPARISON,
    ),
    Case(
        "update.from_own_column",
        "UPDATE title SET production_year = production_year + 1 WHERE id = 1; "
        "SELECT t.id, t.production_year FROM title t WHERE t.id <= 2",
        expected_fql="for value, new in [(value, [value.production_year + 1]) for value in filter_values(dbf.title, Eq('id', 1)).result.values()]:\n    [value.production_year] = new\nproject(filter_values(dbf.title, Lte('id', 2)), 'id', 'production_year').result",
    ),
    Case(
        "update.from",
        "UPDATE keyword SET phonetic_code = t.title FROM title AS t "
        "WHERE keyword.id = t.id",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "update.primary_key",
        "UPDATE keyword SET id = 999 WHERE id = 1",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.UPDATE_PRIMARY_KEY,
    ),
    Case(
        "update.primary_key_after_plain_column",
        "UPDATE keyword SET keyword = 'x', id = 999 WHERE id = 1",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.UPDATE_PRIMARY_KEY,
    ),
    Case(
        "update.foreign_key",
        "UPDATE movie_info SET movie_id = 2 WHERE id = 1; "
        "SELECT mi.id, t.title FROM movie_info mi JOIN title t "
        "ON mi.movie_id = t.id WHERE mi.id <= 3",
        expected_fql="for value, new in [(value, [dbf.title[2]]) for value in filter_values(dbf.movie_info, Eq('id', 1)).result.values()]:\n    [value.movie_id] = new\nproject(filter_values(dbf.movie_info, And(Exists('movie_id'), Lte('id', 3))), 'id', 'movie_id.title').result",
    ),
    Case(
        "update.foreign_key_to_null",
        "UPDATE movie_info SET movie_id = NULL WHERE id = 1; "
        "SELECT mi.id FROM movie_info mi WHERE mi.movie_id IS NULL",
        expected_fql="for value in list(filter_values(dbf.movie_info, Eq('id', 1)).result.values()):\n    if 'movie_id' in value:\n        del value.movie_id\nproject(filter_values(dbf.movie_info, Missing('movie_id')), 'id').result",
    ),
    Case(
        "update.foreign_key_computed",
        "UPDATE movie_info SET movie_id = 1 + 1 WHERE id = 1",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.FOREIGN_KEY_AS_VALUE,
    ),
    Case(
        "update.foreign_key_negative",
        "UPDATE movie_info SET movie_id = -2 WHERE id = 1",
        reaches=Stage.RENDER,
        expected_fql="for value, new in [(value, [dbf.title[-2]]) for value in filter_values(dbf.movie_info, Eq('id', 1)).result.values()]:\n    [value.movie_id] = new",
        expected_limitation=Limitation.REFERENTIAL_INTEGRITY,
    ),
    Case(
        "update.foreign_key_renamed_reference",
        "UPDATE a SET b_r_id = 1, b_id = NULL WHERE id = 1",
        reaches=Stage.RENDER,
        expected_fql="for value, new in [(value, [dbf.b[1]]) for value in filter_values(dbf.a, Eq('id', 1)).result.values()]:\n    [value.renamed] = new\n    if 'b_id' in value:\n        del value.b_id",
        dataset="join_graph",
    ),
    Case(
        "update.set_null",
        "UPDATE keyword SET keyword = NULL WHERE id = 2; "
        "SELECT k.id FROM keyword AS k WHERE k.keyword IS NULL",
        expected_fql="for value in list(filter_values(dbf.keyword, Eq('id', 2)).result.values()):\n    if 'keyword' in value:\n        del value.keyword\nproject(filter_values(dbf.keyword, Missing('keyword')), 'id').result",
    ),
    # phonetic_code is NULL before the UPDATE, so the rows show no change
    Case(
        "update.set_null_already_null",
        "UPDATE keyword SET phonetic_code = (NULL) WHERE id = 2; "
        "SELECT k.id, k.phonetic_code FROM keyword AS k WHERE k.id <= 3",
        expected_fql="for value in list(filter_values(dbf.keyword, Eq('id', 2)).result.values()):\n    if 'phonetic_code' in value:\n        del value.phonetic_code\nproject(filter_values(dbf.keyword, Lte('id', 3)), 'id', 'phonetic_code').result",
    ),
    Case(
        "update.set_case_without_else",
        "UPDATE keyword SET keyword = CASE WHEN id = 1 THEN 'x' END WHERE id <= 2; "
        "SELECT k.id FROM keyword AS k WHERE k.keyword IS NULL AND k.id <= 3",
        reaches=Stage.EXECUTE,
        expected_fql="for value, new in [(value, ['x' if 'id' in value and value.id == 1 else None]) for value in filter_values(dbf.keyword, Lte('id', 2)).result.values()]:\n    [value.keyword] = new\nproject(filter_values(dbf.keyword, And(Lte('id', 3), Missing('keyword'))), 'id').result",
        expected_limitation=Limitation.NULL_IN_VALUE,
    ),
    Case(
        "update.set_null_and_value",
        "UPDATE company_name SET country_code = NULL, name = 'x' WHERE id <= 2; "
        "SELECT cn.id, cn.name, cn.country_code FROM company_name AS cn "
        "WHERE cn.id <= 3",
        expected_fql="for value, new in [(value, ['x']) for value in filter_values(dbf.company_name, Lte('id', 2)).result.values()]:\n    [value.name] = new\n    if 'country_code' in value:\n        del value.country_code\nproject(filter_values(dbf.company_name, Lte('id', 3)), 'id', 'name', 'country_code').result",
    ),
    Case(
        "update.swap_columns",
        "UPDATE company_name SET name = country_code, country_code = name "
        "WHERE id = 1; SELECT cn.id, cn.name, cn.country_code "
        "FROM company_name cn WHERE cn.id <= 2",
        expected_fql="for value, new in [(value, [value.country_code, value.name]) for value in filter_values(dbf.company_name, Eq('id', 1)).result.values()]:\n    [value.name, value.country_code] = new\nproject(filter_values(dbf.company_name, Lte('id', 2)), 'id', 'name', 'country_code').result",
    ),
    Case(
        "update.swap_columns_with_null",
        "UPDATE keyword SET keyword = phonetic_code, phonetic_code = keyword "
        "WHERE id = 2; SELECT k.keyword, k.phonetic_code FROM keyword k WHERE k.id = 2",
        reaches=Stage.RENDER,
        expected_fql="for value, new in [(value, [value.phonetic_code, value.keyword]) for value in filter_values(dbf.keyword, Eq('id', 2)).result.values()]:\n    [value.keyword, value.phonetic_code] = new",
        expected_limitation=Limitation.NULL_IN_VALUE,
    ),
    Case(
        "update.scalar_subquery",
        "UPDATE title SET production_year = "
        "(SELECT MAX(t2.production_year) + 1 AS latest FROM title AS t2); "
        "SELECT t.id, t.production_year FROM title t",
        expected_fql="for value, new in [(value, [aggregate(dbf.title, _aggregate_0=Max('production_year')).result.add_computed('latest', lambda tf1: tf1._aggregate_0 + 1).latest]) for value in dbf.title.values()]:\n    [value.production_year] = new\nproject(dbf.title, 'id', 'production_year').result",
    ),
    Case(
        "update.scalar_subquery_unaliased",
        "UPDATE title SET production_year = "
        "(SELECT MAX(t2.production_year) + 1 FROM title AS t2); "
        "SELECT t.id, t.production_year FROM title t",
        expected_fql="for value, new in [(value, [aggregate(dbf.title, _aggregate_0=Max('production_year')).result.add_computed('_col_0', lambda tf1: tf1._aggregate_0 + 1)._col_0]) for value in dbf.title.values()]:\n    [value.production_year] = new\nproject(dbf.title, 'id', 'production_year').result",
    ),
    Case(
        "update.where_foreign_key_unqualified",
        "UPDATE movie_companies SET note = 'x' WHERE company_id = 1; "
        "SELECT mc.id, mc.note FROM movie_companies mc",
        expected_fql="for value, new in [(value, ['x']) for value in filter_values(dbf.movie_companies, Eq('company_id__id', 1)).result.values()]:\n    [value.note] = new\nproject(dbf.movie_companies, 'id', 'note').result",
    ),
    Case(
        "update.foreign_key_between",
        "UPDATE movie_companies SET note = 'x' WHERE company_id BETWEEN 1 AND 2; "
        "SELECT mc.id, mc.note FROM movie_companies mc",
        expected_fql="for value, new in [(value, ['x']) for value in filter_values(dbf.movie_companies, And(Gte('company_id__id', 1), Lte('company_id__id', 2))).result.values()]:\n    [value.note] = new\nproject(dbf.movie_companies, 'id', 'note').result",
    ),
    Case(
        "update.scalar_subquery_row",
        "UPDATE title SET production_year = "
        "(SELECT t2.production_year FROM title AS t2 WHERE t2.id = 2) WHERE id = 1",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.SCALAR_SUBQUERY_ROWS,
    ),
    Case(
        "update.set_foreign_key_value",
        "UPDATE title SET production_year = kind_id WHERE id = 1; "
        "SELECT t.id, t.production_year FROM title t",
        expected_fql="for value, new in [(value, [value.kind_id.id]) for value in filter_values(dbf.title, Eq('id', 1)).result.values()]:\n    [value.production_year] = new\nproject(dbf.title, 'id', 'production_year').result",
    ),
    Case(
        "update.set_foreign_key_value_parenthesized",
        "UPDATE title SET production_year = (kind_id) WHERE id = 1; "
        "SELECT t.id, t.production_year FROM title t",
        expected_fql="for value, new in [(value, [value.kind_id.id]) for value in filter_values(dbf.title, Eq('id', 1)).result.values()]:\n    [value.production_year] = new\nproject(dbf.title, 'id', 'production_year').result",
    ),
    Case(
        "update.concat_text",
        "UPDATE keyword SET keyword = keyword || '!' WHERE id = 1; "
        "SELECT k.id, k.keyword FROM keyword k WHERE k.id <= 2",
        expected_fql="for value, new in [(value, [value.keyword + '!']) for value in filter_values(dbf.keyword, Eq('id', 1)).result.values()]:\n    [value.keyword] = new\nproject(filter_values(dbf.keyword, Lte('id', 2)), 'id', 'keyword').result",
    ),
    Case(
        "update.literal_converted_by_sql",
        "UPDATE title SET production_year = 1999.7 WHERE id = 1",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.LITERAL_TYPE_COERCION,
    ),
    Case(
        "update.negative_literal_converted_by_sql",
        "UPDATE title SET production_year = -2.5 WHERE id = 1",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.LITERAL_TYPE_COERCION,
    ),
    Case(
        "update.boolean_into_text",
        "UPDATE kind_type SET kind = TRUE WHERE id = 1",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "update.string_into_date",
        "UPDATE orders SET o_orderdate = '1995-01-01' WHERE o_orderkey = 1",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
        dataset="tpch",
    ),
    Case(
        "update.float_into_decimal",
        "UPDATE orders SET o_totalprice = 1.234 WHERE o_orderkey = 1",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.LITERAL_TYPE_COERCION,
        dataset="tpch",
    ),
    Case(
        "update.derived_table_in_subquery",
        "UPDATE aka_title SET note = 'x' WHERE id IN (SELECT x.id "
        "FROM (SELECT at.id FROM aka_title at) x)",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.DERIVED_TABLE_IN_WRITE,
    ),
    Case(
        "update.between_in_case",
        "UPDATE keyword SET phonetic_code = CASE WHEN id BETWEEN 2 "
        "AND 3 THEN 'A' ELSE 'B' END WHERE id <= 4; "
        "SELECT k.id, k.phonetic_code FROM keyword k WHERE k.id <= 4",
        expected_fql="for value, new in [(value, ['A' if 'id' in value and 2 <= value.id <= 3 else 'B']) for value in filter_values(dbf.keyword, Lte('id', 4)).result.values()]:\n    [value.phonetic_code] = new\nproject(filter_values(dbf.keyword, Lte('id', 4)), 'id', 'phonetic_code').result",
    ),
    Case(
        "update.literal_left_of_less_than",
        "UPDATE keyword SET keyword = 'x' WHERE 9 < id; "
        "SELECT k.id, k.keyword FROM keyword k",
        expected_fql="for value, new in [(value, ['x']) for value in filter_values(dbf.keyword, Gt('id', 9)).result.values()]:\n    [value.keyword] = new\nproject(dbf.keyword, 'id', 'keyword').result",
    ),
    Case(
        "update.scalar_subquery_correlated",
        "UPDATE title SET production_year = (SELECT MAX(t2.production_year) "
        "FROM title AS t2 WHERE t2.kind_id = title.kind_id); "
        "SELECT t.id, t.production_year FROM title t",
        expected_fql="for value, new in [(value, [aggregate(filter_values(dbf.title, lambda tf1: 'kind_id' in tf1 and 'kind_id' in value and (tf1.kind_id is value.kind_id)), _col_0=Max('production_year')).result._col_0]) for value in dbf.title.values()]:\n    [value.production_year] = new\nproject(dbf.title, 'id', 'production_year').result",
    ),
    Case(
        "update.matches_no_row",
        "UPDATE keyword SET keyword = 'noir' WHERE id = 999; "
        "SELECT k.id, k.keyword FROM keyword k WHERE k.id <= 2",
        expected_fql="for value, new in [(value, ['noir']) for value in filter_values(dbf.keyword, Eq('id', 999)).result.values()]:\n    [value.keyword] = new\nproject(filter_values(dbf.keyword, Lte('id', 2)), 'id', 'keyword').result",
    ),
    Case(
        "update.two_columns",
        "UPDATE company_name SET name = 'Syncopy Films', country_code = '[us]' "
        "WHERE id = 4; SELECT cn.id, cn.name, cn.country_code "
        "FROM company_name cn WHERE cn.id >= 4",
        expected_fql="for value, new in [(value, ['Syncopy Films', '[us]']) for value in filter_values(dbf.company_name, Eq('id', 4)).result.values()]:\n    [value.name, value.country_code] = new\nproject(filter_values(dbf.company_name, Gte('id', 4)), 'id', 'name', 'country_code').result",
    ),
    # ------------------------------------------------------------------ #
    # CREATE / DROP / ALTER
    # ------------------------------------------------------------------ #
    Case(
        "create.table",
        "CREATE TABLE genre (id INT PRIMARY KEY, label VARCHAR); "
        "INSERT INTO genre (id, label) VALUES (1, 'noir'); "
        "SELECT g.label FROM genre g",
        expected_fql="dbf.genre = RF({}, frozen=False)\ndbf.genre[1] = TF({'id': 1, 'label': 'noir'}, frozen=False)\nproject(dbf.genre, 'label').result",
    ),
    Case(
        "create.composite_key",
        "CREATE TABLE rating (movie_id INT, source VARCHAR, score INT, PRIMARY KEY "
        "(movie_id, source)); INSERT INTO rating (movie_id, source, score) "
        "VALUES (1, 'imdb', 8); SELECT r.score FROM rating r",
        expected_fql="dbf.rating = RF({}, frozen=False)\ndbf.rating[1, 'imdb'] = TF({'movie_id': 1, 'source': 'imdb', 'score': 8}, frozen=False)\nproject(dbf.rating, 'score').result",
    ),
    Case(
        "create.not_null_key",
        "CREATE TABLE genre (id INT NOT NULL PRIMARY KEY, label VARCHAR); "
        "INSERT INTO genre (id, label) VALUES (1, 'noir'); SELECT g.label FROM genre g",
        expected_fql="dbf.genre = RF({}, frozen=False)\ndbf.genre[1] = TF({'id': 1, 'label': 'noir'}, frozen=False)\nproject(dbf.genre, 'label').result",
    ),
    Case(
        "create.named_primary_key",
        "CREATE TABLE genre (id INT, label VARCHAR, CONSTRAINT pk PRIMARY KEY (id)); "
        "INSERT INTO genre (id, label) VALUES (1, 'noir'); SELECT g.label FROM genre g",
        expected_fql="dbf.genre = RF({}, frozen=False)\ndbf.genre[1] = TF({'id': 1, 'label': 'noir'}, frozen=False)\nproject(dbf.genre, 'label').result",
    ),
    Case(
        "create.without_primary_key",
        "CREATE TABLE genre (id INT, label VARCHAR)",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.TABLE_WITHOUT_PRIMARY_KEY,
        dataset="no_tables",
    ),
    Case(
        "create.view",
        "CREATE VIEW noir AS SELECT k.id FROM keyword k",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.NON_TABLE_OBJECT,
        dataset="no_tables",
    ),
    Case(
        "create.if_not_exists",
        "CREATE TABLE IF NOT EXISTS keyword (id INT PRIMARY KEY, keyword VARCHAR); "
        "SELECT COUNT(*) AS c FROM keyword",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "create.column_default",
        "CREATE TABLE g (id INT PRIMARY KEY, n INT DEFAULT 7); "
        "INSERT INTO g (id) VALUES (1); "
        "SELECT g.id, g.n FROM g",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.UNENFORCED_CONSTRAINT,
    ),
    Case(
        "create.column_default_null",
        "CREATE TABLE g (id INT PRIMARY KEY, a INT DEFAULT NULL, b INT DEFAULT "
        "(NULL)); INSERT INTO g (id) VALUES (1); SELECT g.id, g.a, g.b FROM g",
        expected_fql="dbf.g = RF({}, frozen=False)\ndbf.g[1] = TF({'id': 1}, frozen=False)\nproject(dbf.g, 'id', 'a', 'b').result",
    ),
    Case(
        "create.temporary",
        "CREATE TEMPORARY TABLE genre (id INT PRIMARY KEY, label VARCHAR)",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "create.global_temporary",
        "CREATE GLOBAL TEMPORARY TABLE g (id INT PRIMARY KEY)",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.DML_MODIFIER,
    ),
    Case(
        "create.as_select",
        "CREATE TABLE genre (id INT PRIMARY KEY) AS SELECT 1 AS id",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "create.check_constraint",
        "CREATE TABLE g (id INT PRIMARY KEY, v INT CHECK (v > 0))",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.UNENFORCED_CONSTRAINT,
    ),
    Case(
        "create.unique_constraint",
        "CREATE TABLE g (id INT PRIMARY KEY, a INT UNIQUE)",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.UNENFORCED_CONSTRAINT,
    ),
    Case(
        "create.not_null_constraint",
        "CREATE TABLE g (id INT PRIMARY KEY, v INT NOT NULL)",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.UNENFORCED_CONSTRAINT,
    ),
    Case(
        "create.foreign_key_constraint",
        "CREATE TABLE g (id INT PRIMARY KEY, k INT, "
        "FOREIGN KEY (k) REFERENCES keyword (id))",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.UNENFORCED_CONSTRAINT,
    ),
    Case(
        "drop.table",
        # the SELECT runs before the DROP: DDL alone gives no rows to compare, so the
        # DROP is not checked
        "CREATE TABLE genre (id INT PRIMARY KEY, label VARCHAR); "
        "INSERT INTO genre (id, label) VALUES (1, 'noir'); "
        "SELECT g.id, g.label FROM genre g; DROP TABLE genre",
        expected_fql="dbf.genre = RF({}, frozen=False)\ndbf.genre[1] = TF({'id': 1, 'label': 'noir'}, frozen=False)\nproject(dbf.genre, 'id', 'label').result\ndel dbf.genre",
    ),
    Case(
        "drop.if_exists",
        "DROP TABLE IF EXISTS keyword",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "drop.cascade",
        "DROP TABLE keyword CASCADE",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.DML_MODIFIER,
    ),
    Case(
        "alter.table",
        "ALTER TABLE keyword ADD COLUMN weight INT",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.UNSUPPORTED_STATEMENT,
        dataset="no_tables",
    ),
    Case(
        "drop.two_tables",
        "DROP TABLE movie_link, link_type",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    Case(
        "drop.view",
        "DROP VIEW noir",
        reaches=Stage.OPTIMIZE,
        expected_limitation=Limitation.NON_TABLE_OBJECT,
    ),
    # ------------------------------------------------------------------ #
    # Special table / column names
    # ------------------------------------------------------------------ #
    Case(
        "names.table",
        'SELECT id FROM "order details"',
        expected_fql="project(dbf['order details'], 'id').result",
        dataset="special_names",
    ),
    Case(
        "names.column",
        'SELECT "first name" FROM "order details" WHERE "first name" = \'Ada\'',
        expected_fql="project(filter_values(dbf['order details'], Eq('first name', 'Ada')), 'first name').result",
        dataset="special_names",
    ),
    Case(
        "names.python_keyword_column",
        'SELECT id FROM "order details" WHERE "class" = 2',
        expected_fql="project(filter_values(dbf['order details'], Eq('class', 2)), 'id').result",
        dataset="special_names",
    ),
    Case(
        "names.column_shadowing_an_attribute_function_member",
        "SELECT id FROM \"order details\" WHERE project = 'Apollo'",
        expected_fql="project(filter_values(dbf['order details'], lambda tf: 'project' in tf and tf['project'] == 'Apollo'), 'id').result",
        dataset="special_names",
    ),
    Case(
        "names.aggregate_alias",
        'SELECT COUNT(*) AS "total count" FROM "order details"',
        expected_fql="aggregate(dbf['order details'], **{'total count': Count()}).result",
        dataset="special_names",
    ),
    Case(
        "names.aggregate_alias_with_quote",
        'SELECT t.production_year, COUNT(*) AS "it\'s" FROM title AS t '
        "GROUP BY t.production_year",
        expected_fql="project(key_to_value(group_by_aggregate(dbf.title, 'production_year', **{\"it's\": Count()}), 'production_year'), 'production_year', \"it's\").result",
    ),
    Case(
        "names.aggregate_alias_python_normalizes",
        'SELECT COUNT(*) AS "𝜞" FROM title',
        expected_fql="aggregate(dbf.title, **{'𝜞': Count()}).result",
    ),
    Case(
        "names.rename_source",
        'SELECT "first name" AS name FROM "order details"',
        expected_fql="project(dbf['order details'], name='first name').result",
        dataset="special_names",
    ),
    Case(
        "names.update_target",
        'UPDATE "order details" SET "first name" = \'Bea\' WHERE id = 1; '
        'SELECT id, "first name" FROM "order details" WHERE id <= 2',
        expected_fql="for value, new in [(value, ['Bea']) for value in filter_values(dbf['order details'], Eq('id', 1)).result.values()]:\n    [value['first name']] = new\nproject(filter_values(dbf['order details'], Lte('id', 2)), 'id', 'first name').result",
        dataset="special_names",
    ),
    Case(
        "names.create_and_drop_table",
        # the SELECT runs before the DROP: DDL alone gives no rows to compare, so the
        # DROP is not checked
        'CREATE TABLE "new details" (id INTEGER PRIMARY KEY); '
        'INSERT INTO "new details" (id) VALUES (7); '
        'SELECT n.id FROM "new details" n; DROP TABLE "new details"',
        expected_fql="dbf['new details'] = RF({}, frozen=False)\ndbf['new details'][7] = TF({'id': 7}, frozen=False)\nproject(dbf['new details'], 'id').result\ndel dbf['new details']",
        dataset="special_names",
    ),
    Case(
        "names.keyword_between_mapped_outputs",
        'SELECT o.id AS "order id", o."first name" AS given, o.class AS "the class" '
        'FROM "order details" AS o',
        expected_fql="project(dbf['order details'], **{'order id': 'id'}, given='first name', **{'the class': 'class'}).result",
        dataset="special_names",
    ),
    Case(
        "names.keyword_between_mapped_aggregates",
        'SELECT COUNT(*) AS "total count", MIN(o.id) AS low, MAX(o.id) AS "top id" '
        'FROM "order details" AS o',
        expected_fql="aggregate(dbf['order details'], **{'total count': Count()}, low=Min('id'), **{'top id': Max('id')}).result",
        dataset="special_names",
    ),
    Case(
        "names.fdm_path_separator",
        "SELECT a__b FROM t",
        reaches=Stage.PARSE_IR,
        expected_limitation=Limitation.PATH_SEPARATOR_NAME,
        dataset="no_tables",
    ),
    Case(
        "names.fdm_projection_separator",
        'SELECT "a.b" FROM t',
        reaches=Stage.PARSE_IR,
        expected_limitation=Limitation.PATH_SEPARATOR_NAME,
        dataset="no_tables",
    ),
    Case(
        "names.rename_to_path_separator",
        "SELECT t.title AS a__b FROM title AS t",
        reaches=Stage.PARSE_IR,
        expected_limitation=Limitation.PATH_SEPARATOR_NAME,
    ),
    Case(
        "names.rename_grouped_key_to_path_separator",
        "SELECT t.production_year AS a__b, COUNT(*) AS c FROM title t "
        "GROUP BY t.production_year",
        reaches=Stage.PARSE_IR,
        expected_limitation=Limitation.PATH_SEPARATOR_NAME,
    ),
    Case(
        "names.rename_to_dotted_name",
        'SELECT t.title AS "a.b" FROM title t',
        reaches=Stage.PARSE_IR,
        expected_limitation=Limitation.PATH_SEPARATOR_NAME,
    ),
    Case(
        "names.copy_to_dotted_name",
        'SELECT o."first name", o."first name" AS "a.b" FROM "order details" AS o',
        reaches=Stage.PARSE_IR,
        expected_limitation=Limitation.PATH_SEPARATOR_NAME,
        dataset="special_names",
    ),
    # valid SQL-92: the baseline refuses a name that sqlglot reads as a keyword
    Case(
        "names.unquoted_sqlglot_keyword",
        "SELECT t.title AS comment FROM title t",
        reaches=Stage.PARSE_SQL,
        expected_limitation=Limitation.DIALECT_SPECIFIC,
    ),
    # ------------------------------------------------------------------ #
    # Rendering configuration
    # ------------------------------------------------------------------ #
    # DBF name
    Case(
        "config.dbf_name",
        "SELECT * FROM test_table",
        reaches=Stage.RENDER,
        expected_fql="database.test_table",
        dataset="no_tables",
        config=Config(dbf_name="database"),
    ),
    Case(
        "config.dbf_name_in_subqueries",
        "SELECT t.title FROM title t "
        "WHERE t.production_year IN (SELECT a.production_year FROM aka_title a) "
        "AND EXISTS (SELECT * FROM kind_type k) "
        "AND t.id = (SELECT MIN(t2.id) FROM title t2)",
        expected_fql="project(filter_values(filter_values(filter_values(database.title, lambda tf: 'id' in tf and tf.id == aggregate(database.title, _col_0=Min('id')).result._col_0), lambda tf: 'production_year' in tf and tf.production_year in [x.value.production_year for x in database.aka_title]), lambda tf: database.kind_type), 'title').result",
        config=Config(dbf_name="database"),
    ),
    # Attribute access: DOT, SUBSCRIPT, PATH
    Case(
        "config.attribute_access.showcase.dot",
        "SELECT mc.id, mc.note FROM movie_companies AS mc, movie_keyword AS mk "
        "WHERE mc.movie_id = mk.movie_id AND mc.id + mk.id > 5 ORDER BY mc.id",
        expected_fql="project(rank_by(filter_values(join(DBF({'mc': dbf.movie_companies, 'mk': dbf.movie_keyword, 'title_0': dbf.title})), lambda tf: 'id' in tf.mc and 'id' in tf.mk and (tf.mc.id + tf.mk.id > 5)), ranking_key=lambda i: i.value.mc.id), 'mc.id', 'mc.note').result",
    ),
    Case(
        "config.attribute_access.showcase.subscript",
        "SELECT mc.id, mc.note FROM movie_companies AS mc, movie_keyword AS mk "
        "WHERE mc.movie_id = mk.movie_id AND mc.id + mk.id > 5 ORDER BY mc.id",
        expected_fql="project(rank_by(filter_values(join(DBF({'mc': dbf['movie_companies'], 'mk': dbf['movie_keyword'], 'title_0': dbf['title']})), lambda tf: 'id' in tf['mc'] and 'id' in tf['mk'] and (tf['mc']['id'] + tf['mk']['id'] > 5)), ranking_key=lambda i: i.value['mc']['id']), 'mc.id', 'mc.note').result",
        config=Config(attribute_access=AttributeAccess.SUBSCRIPT),
    ),
    Case(
        "config.attribute_access.showcase.path",
        "SELECT mc.id, mc.note FROM movie_companies AS mc, movie_keyword AS mk "
        "WHERE mc.movie_id = mk.movie_id AND mc.id + mk.id > 5 ORDER BY mc.id",
        expected_fql="project(rank_by(filter_values(join(DBF({'mc': dbf['movie_companies'], 'mk': dbf['movie_keyword'], 'title_0': dbf['title']})), lambda tf: 'id' in tf['mc'] and 'id' in tf['mk'] and (tf['mc__id'] + tf['mk__id'] > 5)), ranking_key=lambda i: i.value['mc__id']), 'mc.id', 'mc.note').result",
        config=Config(attribute_access=AttributeAccess.PATH),
    ),
    Case(
        "config.attribute_access.subscript",
        "SELECT t.title FROM title t JOIN kind_type kt ON t.kind_id = kt.id "
        "WHERE kt.kind = 'tv series'",
        expected_fql="project(filter_values(dbf['title'], lambda tf: 'kind' in tf['kind_id'] and tf['kind_id']['kind'] == 'tv series'), 'title').result",
        config=Config(
            attribute_access=AttributeAccess.SUBSCRIPT,
            predicate_form=PredicateForm.LAMBDA,
        ),
    ),
    Case(
        "config.attribute_access.path",
        "SELECT t.title FROM title t JOIN kind_type kt ON t.kind_id = kt.id "
        "WHERE kt.kind = 'tv series'",
        expected_fql="project(filter_values(dbf['title'], lambda tf: 'kind' in tf['kind_id'] and tf['kind_id__kind'] == 'tv series'), 'title').result",
        config=Config(
            attribute_access=AttributeAccess.PATH, predicate_form=PredicateForm.LAMBDA
        ),
    ),
    # Predicate form: STRUCTURED, LAMBDA
    Case(
        "config.predicate_form.showcase.structured",
        "SELECT t.title FROM title t WHERE t.production_year > 2000 "
        "AND t.title LIKE 'The%'",
        expected_fql="project(filter_values(dbf.title, And(Gt('production_year', 2000), Like('title', 'The%'))), 'title').result",
    ),
    Case(
        "config.predicate_form.showcase.lambda",
        "SELECT t.title FROM title t WHERE t.production_year > 2000 "
        "AND t.title LIKE 'The%'",
        expected_fql="project(filter_values(dbf.title, lambda tf: ('production_year' in tf and tf.production_year > 2000) and ('title' in tf and tf.title.startswith('The'))), 'title').result",
        config=Config(predicate_form=PredicateForm.LAMBDA),
    ),
    Case(
        "config.predicate_form.lambda",
        "SELECT t.title FROM title t WHERE t.production_year = 1999",
        expected_fql="project(filter_values(dbf.title, lambda tf: 'production_year' in tf and tf.production_year == 1999), 'title').result",
        config=Config(predicate_form=PredicateForm.LAMBDA),
    ),
    Case(
        "config.predicate_form.lambda_like_exact",
        "SELECT t.title FROM title AS t WHERE t.title LIKE 'The Matrix'",
        expected_fql="project(filter_values(dbf.title, lambda tf: 'title' in tf and tf.title == 'The Matrix'), 'title').result",
        config=Config(predicate_form=PredicateForm.LAMBDA),
    ),
    Case(
        "config.predicate_form.structured",
        "SELECT t.title FROM title t WHERE t.production_year = 1999",
        expected_fql="project(filter_values(dbf.title, Eq('production_year', 1999)), 'title').result",
        config=Config(predicate_form=PredicateForm.STRUCTURED),
    ),
    Case(
        "config.predicate_form.structured_composition",
        "SELECT t.title FROM title t WHERE t.production_year != 1999 "
        "AND (t.title = 'The Matrix' OR t.title = 'Inception')",
        expected_fql="project(filter_values(dbf.title, And(Not(Eq('production_year', 1999)), Or(Eq('title', 'Inception'), Eq('title', 'The Matrix')))), 'title').result",
        config=Config(predicate_form=PredicateForm.STRUCTURED),
    ),
    Case(
        "config.predicate_form.structured_and_chain_in_or",
        "SELECT t.title FROM title t WHERE (t.production_year > 1980 "
        "AND t.production_year < 1985 AND t.title <> 'A1980' "
        "AND t.title <> 'B1980') OR (t.production_year > 1990 "
        "AND t.production_year < 1995 AND t.title <> 'A1990' "
        "AND t.title <> 'B1990') OR (t.production_year > 2000 "
        "AND t.production_year < 2005 AND t.title <> 'A2000' "
        "AND t.title <> 'B2000') OR (t.production_year > 2010 "
        "AND t.production_year < 2015 AND t.title <> 'A2010' AND t.title <> 'B2010')",
        expected_fql="project(filter_values(dbf.title, Or(Or(Or(And(Lt('production_year', 1985), Gt('production_year', 1980), Not(Eq('title', 'A1980')), Not(Eq('title', 'B1980'))), And(Lt('production_year', 1995), Gt('production_year', 1990), Not(Eq('title', 'A1990')), Not(Eq('title', 'B1990')))), And(Lt('production_year', 2005), Gt('production_year', 2000), Not(Eq('title', 'A2000')), Not(Eq('title', 'B2000')))), And(Lt('production_year', 2015), Gt('production_year', 2010), Not(Eq('title', 'A2010')), Not(Eq('title', 'B2010'))))), 'title').result",
        config=Config(predicate_form=PredicateForm.STRUCTURED),
    ),
    Case(
        "config.predicate_form.structured_traversal",
        "SELECT t.title FROM title t JOIN kind_type kt ON t.kind_id = kt.id "
        "WHERE kt.kind = 'tv series'",
        expected_fql="project(filter_values(dbf.title, Eq('kind_id__kind', 'tv series')), 'title').result",
        config=Config(predicate_form=PredicateForm.STRUCTURED),
    ),
    Case(
        "config.predicate_form.structured_reference",
        "SELECT l.l_comment FROM lineitem l WHERE l.l_linenumber = l.l_quantity",
        expected_fql="project(filter_values(dbf.lineitem, Eq('l_linenumber', Ref('l_quantity'))), 'l_comment').result",
        dataset="tpch",
        config=Config(predicate_form=PredicateForm.STRUCTURED),
    ),
    Case(
        "config.predicate_form.structured_neq_through_reference",
        "SELECT c.c_custkey FROM customer AS c JOIN nation AS n "
        "ON c.c_nationkey = n.n_nationkey WHERE n.n_name <> 'FRANCE'",
        expected_fql="project(filter_values(dbf.customer, And(Exists('c_nationkey'), Not(Eq('c_nationkey__n_name', 'FRANCE')))), 'c_custkey').result",
        dataset="tpch",
        config=Config(predicate_form=PredicateForm.STRUCTURED),
    ),
    Case(
        "config.predicate_form.structured_membership",
        "SELECT t.title FROM title t WHERE t.production_year IN (1999, 2003) "
        "AND t.imdb_index IS NULL",
        expected_fql="project(filter_values(dbf.title, And(Missing('imdb_index'), In('production_year', [1999, 2003]))), 'title').result",
        config=Config(predicate_form=PredicateForm.STRUCTURED),
    ),
    Case(
        "config.predicate_form.structured_definedness",
        "SELECT mc.id FROM movie_companies AS mc WHERE mc.note IS NULL AND "
        "mc.id IS NOT NULL",
        expected_fql="project(filter_values(dbf.movie_companies, And(Missing('note'), Exists('id'))), 'id').result",
        config=Config(predicate_form=PredicateForm.STRUCTURED),
    ),
    Case(
        "config.predicate_form.structured_is_null_through_reference",
        "SELECT t.id FROM title AS t JOIN title AS t2 ON t.episode_of_id = t2.id "
        "WHERE t2.series_years IS NULL",
        expected_fql="project(filter_values(dbf.title, And(Exists('episode_of_id'), Missing('episode_of_id__series_years'))), 'id').result",
        config=Config(predicate_form=PredicateForm.STRUCTURED),
    ),
    Case(
        "config.predicate_form.structured_neq_nullable",
        "SELECT mc.id FROM movie_companies AS mc WHERE mc.note <> '(presents)'",
        reaches=Stage.EXECUTE,
        expected_fql="project(filter_values(dbf.movie_companies, Not(Eq('note', '(presents)'))), 'id').result",
        expected_limitation=Limitation.NULL_IN_PREDICATE,
        config=Config(predicate_form=PredicateForm.STRUCTURED),
    ),
    Case(
        "config.predicate_form.structured_like",
        "SELECT t.title FROM title t WHERE t.title LIKE 'The Matrix%'",
        expected_fql="project(filter_values(dbf.title, Like('title', 'The Matrix%')), 'title').result",
        config=Config(predicate_form=PredicateForm.STRUCTURED),
    ),
    Case(
        "config.predicate_form.structured_like_unsupported_pattern",
        "SELECT c.c_name FROM customer c WHERE c.c_name LIKE 'Customer#00000000_'",
        expected_fql="project(filter_values(dbf.customer, lambda tf: 'c_name' in tf and re.fullmatch('(?s)Customer\\\\#00000000.', tf.c_name) is not None), 'c_name').result",
        dataset="tpch",
        config=Config(predicate_form=PredicateForm.STRUCTURED),
    ),
    Case(
        "config.predicate_form.structured_like_nullable",
        "SELECT mc.id FROM movie_companies mc WHERE mc.note LIKE '%on%'",
        expected_fql="project(filter_values(dbf.movie_companies, Like('note', '%on%')), 'id').result",
        config=Config(predicate_form=PredicateForm.STRUCTURED),
    ),
    Case(
        "config.predicate_form.structured_falls_back_per_conjunct",
        "SELECT t.title FROM title t WHERE t.title = 'The Matrix' "
        "AND t.production_year * 2 > 3000",
        expected_fql="project(filter_values(filter_values(dbf.title, lambda tf: 'production_year' in tf and tf.production_year * 2 > 3000), Eq('title', 'The Matrix')), 'title').result",
        config=Config(predicate_form=PredicateForm.STRUCTURED),
    ),
    Case(
        "config.predicate_form.structured_tuple_identity",
        "SELECT t.title FROM title AS t WHERE t.episode_of_id = t.id",
        expected_fql="project(filter_values(dbf.title, lambda tf: tf.episode_of_id is tf), 'title').result",
        config=Config(predicate_form=PredicateForm.STRUCTURED),
    ),
    Case(
        "config.predicate_form.structured_having",
        "SELECT t.production_year, COUNT(t.id) AS c FROM title t "
        "GROUP BY t.production_year HAVING COUNT(t.id) > 1",
        expected_fql="project(filter_values(key_to_value(group_by_aggregate(dbf.title, 'production_year', c=Count('id')), 'production_year'), Gt('c', 1)), 'production_year', 'c').result",
        config=Config(predicate_form=PredicateForm.STRUCTURED),
    ),
    Case(
        "config.predicate_form.structured_having_on_joined_key",
        "SELECT kt.kind, COUNT(t.id) AS c FROM title t JOIN kind_type kt "
        "ON t.kind_id = kt.id GROUP BY kt.kind HAVING kt.kind > 'f'",
        expected_fql="project(filter_values(key_to_value(group_by_aggregate(filter_values(dbf.title, Exists('kind_id')), 'kind_id__kind', c=Count('id')), 'kind_id_kind'), Gt('kind_id_kind', 'f')), kind='kind_id_kind', c='c').result",
        config=Config(predicate_form=PredicateForm.STRUCTURED),
    ),
    # Call chaining: OPERATOR, METHOD
    Case(
        "config.call_chaining.showcase.operator",
        "SELECT t.production_year, COUNT(*) AS c FROM title t "
        "WHERE t.production_year > 2000 GROUP BY t.production_year HAVING COUNT(*) > 1",
        expected_fql="project(filter_values(key_to_value(group_by_aggregate(filter_values(dbf.title, Gt('production_year', 2000)), 'production_year', c=Count()), 'production_year'), Gt('c', 1)), 'production_year', 'c').result",
    ),
    Case(
        "config.call_chaining.showcase.method",
        "SELECT t.production_year, COUNT(*) AS c FROM title t "
        "WHERE t.production_year > 2000 GROUP BY t.production_year HAVING COUNT(*) > 1",
        expected_fql="key_to_value(group_by_aggregate(dbf.title.where(Gt('production_year', 2000)), 'production_year', c=Count()), 'production_year').result.where(Gt('c', 1)).project('production_year', 'c')",
        config=Config(call_chaining=CallChaining.METHOD),
    ),
    Case(
        "config.call_chaining.method",
        "SELECT t.title FROM title t WHERE t.production_year > 2010",
        expected_fql="dbf.title.where(Gt('production_year', 2010)).project('title')",
        config=Config(call_chaining=CallChaining.METHOD),
    ),
    Case(
        "config.call_chaining.method_correlated",
        "SELECT t.title FROM title t WHERE EXISTS "
        "(SELECT * FROM aka_title at WHERE at.production_year = t.production_year)",
        expected_fql="dbf.title.where(lambda i: dbf.aka_title.where(lambda i1: 'production_year' in i1.value and 'production_year' in i.value and (i1.value.production_year == i.value.production_year))).project('title')",
        config=Config(call_chaining=CallChaining.METHOD),
    ),
    Case(
        "config.call_chaining.operator",
        "SELECT t.title FROM title t WHERE t.production_year > 2010",
        expected_fql="project(filter_values(dbf.title, Gt('production_year', 2010)), 'title').result",
        config=Config(call_chaining=CallChaining.OPERATOR),
    ),
    Case(
        "config.call_chaining.operator_without_an_operator_form",
        "SELECT t.title AS movie FROM title t",
        expected_fql="project(dbf.title, movie='title').result",
        config=Config(call_chaining=CallChaining.OPERATOR),
    ),
    Case(
        "config.call_chaining.operator_correlated",
        "SELECT t.title FROM title t WHERE EXISTS "
        "(SELECT * FROM aka_title at WHERE at.production_year = t.production_year)",
        expected_fql="project(filter_values(dbf.title, lambda tf: filter_values(dbf.aka_title, lambda tf1: 'production_year' in tf1 and 'production_year' in tf and (tf1.production_year == tf.production_year)).result), 'title').result",
        config=Config(call_chaining=CallChaining.OPERATOR),
    ),
    Case(
        "config.call_chaining.operator_correlated_in_computed_column",
        "SELECT SUM(CASE WHEN EXISTS (SELECT * FROM aka_title AS at "
        "WHERE at.production_year = t.production_year) THEN 1 ELSE 0 END) AS s "
        "FROM title AS t",
        expected_fql="aggregate(dbf.title.add_computed_per_value('_computed_0', lambda tf: 1 if filter_values(dbf.aka_title, lambda tf1: 'production_year' in tf1 and 'production_year' in tf and (tf1.production_year == tf.production_year)).result else 0), s=Sum('_computed_0')).result",
        config=Config(call_chaining=CallChaining.OPERATOR),
    ),
    Case(
        "config.call_chaining.operator_filter_over_missing_reference",
        "SELECT t.id FROM title AS t JOIN title AS t2 "
        "ON t.episode_of_id = t2.id WHERE t2.series_years IS NULL",
        expected_fql="project(filter_values(dbf.title, And(Exists('episode_of_id'), Missing('episode_of_id__series_years'))), 'id').result",
        config=Config(call_chaining=CallChaining.OPERATOR),
    ),
    # Operator naming: WORDS, SYMBOLS (shown with METHOD chaining)
    Case(
        "config.operator_naming.showcase.words",
        "SELECT t.title AS movie FROM title t "
        "WHERE t.production_year > (SELECT AVG(a.production_year) FROM title a)",
        expected_fql="dbf.title.where(lambda i: 'production_year' in i.value and i.value.production_year > aggregate(dbf.title, _col_0=Avg('production_year')).result._col_0).project(movie='title')",
        config=Config(call_chaining=CallChaining.METHOD),
    ),
    Case(
        "config.operator_naming.showcase.symbols",
        "SELECT t.title AS movie FROM title t "
        "WHERE t.production_year > (SELECT AVG(a.production_year) FROM title a)",
        expected_fql="dbf.title.σ(lambda i: 'production_year' in i.value and i.value.production_year > Γ(dbf.title, _col_0=Avg('production_year')).result._col_0).π(movie='title')",
        config=Config(
            call_chaining=CallChaining.METHOD, operator_naming=OperatorNaming.SYMBOLS
        ),
    ),
    Case(
        "config.operator_naming.symbols",
        "SELECT t.title AS movie FROM title t WHERE t.production_year > 2010",
        expected_fql="dbf.title.σ(Gt('production_year', 2010)).π(movie='title')",
        config=Config(
            operator_naming=OperatorNaming.SYMBOLS, call_chaining=CallChaining.METHOD
        ),
    ),
    Case(
        "config.operator_naming.symbols_aggregate",
        "SELECT COUNT(*) AS c FROM title",
        expected_fql="Γ(dbf.title, c=Count()).result",
        config=Config(operator_naming=OperatorNaming.SYMBOLS),
    ),
    # Operator result: PROPERTY, CALL
    Case(
        "config.operator_result.showcase.property",
        "SELECT t.title FROM title t WHERE t.id = (SELECT MIN(a.id) FROM title a) "
        "AND EXISTS (SELECT * FROM aka_title at WHERE at.movie_id = t.id)",
        expected_fql="project(filter_values(filter_values(dbf.title, lambda tf: 'id' in tf and tf.id == aggregate(dbf.title, _col_0=Min('id')).result._col_0), lambda tf: filter_values(dbf.aka_title, lambda tf1: tf1.movie_id is tf).result), 'title').result",
    ),
    Case(
        "config.operator_result.showcase.call",
        "SELECT t.title FROM title t WHERE t.id = (SELECT MIN(a.id) FROM title a) "
        "AND EXISTS (SELECT * FROM aka_title at WHERE at.movie_id = t.id)",
        expected_fql="project(filter_values(filter_values(dbf.title, lambda tf: 'id' in tf and tf.id == aggregate(dbf.title, _col_0=Min('id'))()._col_0), lambda tf: filter_values(dbf.aka_title, lambda tf1: tf1.movie_id is tf)()), 'title')()",
        config=Config(operator_result=OperatorResult.CALL),
    ),
    Case(
        "config.operator_result.call",
        "SELECT t.production_year, COUNT(t.id) AS c FROM title t "
        "GROUP BY t.production_year",
        expected_fql="project(key_to_value(group_by_aggregate(dbf.title, 'production_year', c=Count('id')), 'production_year'), 'production_year', 'c')()",
        config=Config(operator_result=OperatorResult.CALL),
    ),
    Case(
        "config.operator_result.call_in_ranking",
        "SELECT t.title, t.production_year FROM title t "
        "ORDER BY t.production_year DESC LIMIT 2",
        expected_fql="project(subset(dbf.title, ranking_key=lambda i: i.value.production_year, reverse=True, k=2), 'title', 'production_year')()",
        config=Config(operator_result=OperatorResult.CALL),
    ),
]
