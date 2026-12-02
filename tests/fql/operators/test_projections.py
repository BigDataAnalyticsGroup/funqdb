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
import re
from typing import Any

import pytest

from fdm.attribute_functions import DBF, RF, TF, projection_sources
from fql.operators.filters import filter_keys
from fql.operators.projections import project
from tests.lib import _create_testdata


def test_project():
    db: DBF = _create_testdata(frozen=False)
    customers: RF = db.customers

    customers_projected: RF = project(customers, "name").result

    # lens should match, in contrast to relational algebra, duplicate elimination and hence a smaller len of the output
    # cannot happen
    assert len(customers_projected) == len(customers)
    assert type(customers_projected) == RF

    # output must be a copy of the input, not the same object:
    assert customers._uuid != customers_projected._uuid

    # check for different uuids of tuples:
    for i in range(1, len(customers) + 1):
        assert customers[i]._uuid != customers_projected[i]._uuid

    assert "company" in customers[1]
    assert "company" not in customers_projected[1]

    assert "name" in customers_projected[1]


def test_project_path():
    """project(users, 'department.name') should traverse the path and yield a TF
    with only the last-segment key 'name' carrying the nested value.
    """
    # Set up test data — user 1 (Horst) is in department d1 ('Dev'), user 3 (John) in d2 ('Consulting')
    db: DBF = _create_testdata(frozen=False)
    # users RF: each TF has 'name', 'yob', and a nested 'department' TF
    users: RF = db.users

    # Project onto the nested path 'department.name'
    users_projected: RF = project(users, "department.name").result

    # Number of entries must be preserved
    assert len(users_projected) == len(users)
    # Result must still be an RF
    assert type(users_projected) == RF

    # Only the last path segment 'name' should appear in each projected TF
    assert "name" in users_projected[1]
    assert "department" not in users_projected[1]
    assert "yob" not in users_projected[1]

    # Values must come from the nested TF, not from the top-level 'name' attribute
    assert users_projected[1].name == "Dev"
    assert users_projected[3].name == "Consulting"


def test_project_multiple_flat_keys():
    """project onto multiple flat keys keeps all named attributes and drops the rest."""
    # Create test data with customers having 'name' and 'company'
    db: DBF = _create_testdata(frozen=False)
    # customers RF has flat attributes 'name' and 'company'
    customers: RF = db.customers

    # Project onto both flat keys simultaneously
    customers_projected: RF = project(customers, "name", "company").result

    # Entry count must be preserved
    assert len(customers_projected) == len(customers)
    # Both projected keys must be present in each result TF
    assert "name" in customers_projected[1]
    assert "company" in customers_projected[1]
    # Values must match the originals
    assert customers_projected[1].name == customers[1].name
    assert customers_projected[1].company == customers[1].company


def test_project_multiple_path_keys():
    """project onto multiple path keys extracts each nested value under its last-segment name."""
    # Create test data — department TF has 'name' and 'budget'
    db: DBF = _create_testdata(frozen=False)
    # users RF: each TF has a nested 'department' TF with 'name' and 'budget'
    users: RF = db.users

    # Project onto two paths that share the same intermediate segment
    users_projected: RF = project(users, "department.name", "department.budget").result

    # Entry count must be preserved
    assert len(users_projected) == len(users)
    # Both last-segment keys must appear in the result TF
    assert "name" in users_projected[1]
    assert "budget" in users_projected[1]
    # Top-level attributes must be absent
    assert "department" not in users_projected[1]
    assert "yob" not in users_projected[1]
    # Values must come from the nested department TF
    assert users_projected[1].name == "Dev"
    assert users_projected[1].budget == "11M"


def test_project_key_collision_raises_unless_aliased() -> None:
    """A flat key and a path key with the same last segment raise; an alias keeps both.
    Would fail if the path key silently overwrote the flat key ("path key wins")."""
    db: DBF = _create_testdata(frozen=False)  # user 1 is Horst, in department 'Dev'
    users: RF = db.users  # 'name' is the user's, 'department.name' the department's

    message: str = "would both be stored as 'name'"  # the part of the error we expect
    with pytest.raises(ValueError, match=message):  # refused: one value would be lost
        project(users, "name", "department.name")  # both end in 'name'

    projected: RF = project(users, "name", dept="department.name").result  # no clash

    assert projected[1].name == "Horst"  # the user's own name is kept
    assert projected[1].dept == "Dev"  # the department's, under the alias


def test_project_path_name_collision_raises() -> None:
    """Two paths that end in the same segment raise instead of keeping only one value.

        pairs[1]
          ├─ a ──▶ TF(id=1)
          └─ b ──▶ TF(id=2)

    Would fail if 'b.id' silently overwrote 'a.id' under the shared name 'id'."""
    pair: TF = TF({"a": TF({"id": 1}), "b": TF({"id": 2})})  # a and b both hold an 'id'
    pairs: RF = RF({1: pair})  # one-entry RF, as project() works on the values of an RF

    message: str = "would both be stored as 'id'"  # the part of the error we expect
    with pytest.raises(ValueError, match=message):  # refused: one value would be lost
        pairs.project("a.id", "b.id")  # the method form; both paths end in 'id'


def test_project_aliases_keep_both_path_values() -> None:
    """Two paths that end in the same segment keep both values when named with aliases.

        pairs[1]
          ├─ a ──▶ TF(id=1)
          └─ b ──▶ TF(id=2)

    Would fail if aliases were ignored for path keys and both competed for 'id'."""
    pair: TF = TF({"a": TF({"id": 1}), "b": TF({"id": 2})})  # a and b both hold an 'id'
    pairs: RF = RF({1: pair})  # one-entry RF, as project() works on the values of an RF

    projected: RF = project(pairs, a_id="a.id", b_id="b.id").result  # name each path

    assert len(projected[1]) == 2  # both values survive, nothing else is stored
    assert projected[1].a_id == 1  # the value from a, under its alias
    assert projected[1].b_id == 2  # the value from b, under its alias


def test_project_alias_renames_flat_key() -> None:
    """An alias of a flat key works like a rename inside the projection.
    Would fail if the value were stored under its original name, not the alias."""
    db: DBF = _create_testdata(frozen=False)  # users Horst (1), Tom (2), John (3)
    users: RF = db.users  # each user TF has name, yob and a nested department TF

    users_projected: RF = project(users, n="name").result  # store 'name' as 'n'

    assert len(users_projected) == len(users)  # one result TF per user, as always
    assert len(users_projected[1]) == 1  # only the aliased attribute is kept
    assert users_projected[1].n == "Horst"  # the user name, under the alias
    assert users_projected[3].n == "John"  # same for every user
    assert "name" not in users_projected[1]  # the original name is not stored as well


def test_project_positional_and_aliased_keys_mixed() -> None:
    """Positional keys and keyword aliases can be mixed in one projection.
    Would fail if the aliases replaced the positional keys instead of adding to them."""
    db: DBF = _create_testdata(frozen=False)  # user 1 is Horst, born 1972, in 'Dev'
    users: RF = db.users  # each user TF has name, yob and a nested department TF

    projected: RF = project(users, "name", "yob", dept="department.name").result  # mix

    assert len(projected[1]) == 3  # exactly the three requested attributes
    assert projected[1].name == "Horst"  # a positional key keeps its own name
    assert projected[1].yob == 1972  # so does the second positional key
    assert projected[1].dept == "Dev"  # the path value is stored under its alias
    assert "department" not in projected[1]  # the nested TF itself is not kept


def test_project_convenience_methods_accept_aliases() -> None:
    """``users.project(...)`` and ``users.π(...)`` take aliases just like the operator.
    Would fail if either method dropped the keywords instead of forwarding them."""
    db: DBF = _create_testdata(frozen=False)  # user 1 is Horst, in department 'Dev'
    users: RF = db.users  # each user TF has name, yob and a nested department TF

    via_project: RF = users.project("name", dept="department.name")  # method form
    via_pi: RF = users.π("name", dept="department.name")  # the relational-algebra name

    assert via_project[1].name == "Horst"  # positional key, via project()
    assert via_project[1].dept == "Dev"  # aliased path, via project()
    assert via_pi[1].name == "Horst"  # positional key, via π()
    assert via_pi[1].dept == "Dev"  # aliased path, via π(): the alias was forwarded


def test_project_same_key_twice_is_no_collision() -> None:
    """Naming the same key twice is not a collision: its value is stored once.
    Would fail if the collision check compared only names, not the keys behind them."""
    db: DBF = _create_testdata(frozen=False)  # user 1 is in department 'Dev'
    users: RF = db.users  # each user TF has a nested department TF

    path: str = "department.name"  # one path
    projected: RF = project(users, path, path).result  # the same path, named twice

    assert len(projected[1]) == 1  # one attribute, not two
    assert projected[1].name == "Dev"  # stored under the last segment, as usual


@pytest.mark.parametrize(
    "positional_key",
    [
        pytest.param("name", id="flat-key"),
        pytest.param("department.name", id="path"),
    ],
)
def test_project_alias_colliding_with_positional_key_raises(
    positional_key: str,
) -> None:
    """An alias named like a positional key's name raises when it reads a different key.
    Would fail if aliases were only checked against each other, so that the alias
    silently overwrote the value of the flat key or path stored as 'name'."""
    db: DBF = _create_testdata(frozen=False)  # user 1 is Horst, born 1972, in 'Dev'
    users: RF = db.users  # each user TF has name, yob and a nested department TF

    message: str = "would both be stored as 'name'"  # the part of the error we expect
    with pytest.raises(ValueError, match=message):  # refused: one value would be lost
        project(users, positional_key, name="yob")  # alias 'name' reads yob instead


def test_project_alias_repeating_positional_key_is_no_collision() -> None:
    """An alias that gives a positional key its own name again is stored once.
    Would fail if the collision check compared only names, not the keys behind them."""
    db: DBF = _create_testdata(frozen=False)  # user 1 is Horst
    users: RF = db.users  # each user TF has name, yob and a nested department TF

    projected: RF = project(users, "name", name="name").result  # same key, same name

    assert len(projected[1]) == 1  # one attribute, not two
    assert projected[1].name == "Horst"  # the user's name, under its own name


def test_project_one_key_under_two_names() -> None:
    """One key can be stored under several names: its own and an alias.
    Would fail if each key kept only one name, so that 'n' replaced 'name'."""
    db: DBF = _create_testdata(frozen=False)  # user 1 is Horst, user 3 John
    users: RF = db.users  # each user TF has name, yob and a nested department TF

    users_projected: RF = project(users, "name", n="name").result  # 'name' as 'n' too

    assert len(users_projected[1]) == 2  # two names, nothing else
    assert users_projected[1].name == "Horst"  # the value under the key's own name
    assert users_projected[1].n == "Horst"  # the same value under the alias
    assert users_projected[3].n == "John"  # same for every user


def test_project_alias_may_be_named_like_the_first_parameter() -> None:
    """An alias may be named ``input_function`` (operator) or ``self`` (method).
    Would fail if the first parameter were not positional-only: Python would bind the
    keyword to it and raise TypeError for getting that argument twice."""
    db: DBF = _create_testdata(frozen=False)  # user 1 is Horst
    users: RF = db.users  # each user TF has name, yob and a nested department TF

    via_operator: RF = project(users, input_function="name").result  # operator form
    via_method: RF = users.project(self="name")  # method form
    via_pi: RF = users.π(self="name")  # relational algebra form

    assert via_operator[1].input_function == "Horst"  # stored under the alias
    assert via_method[1]["self"] == "Horst"  # stored under the alias as well
    assert via_pi[1]["self"] == "Horst"  # π takes it as a keyword too


def test_project_without_keys_raises() -> None:
    """A projection without any key raises, for the operator and the method alike.
    Would fail if an empty projection silently returned empty TFs instead."""
    db: DBF = _create_testdata(frozen=False)  # three users
    users: RF = db.users  # each user TF has name, yob and a nested department TF

    message: str = "At least one key must be provided"  # the error we expect
    with pytest.raises(ValueError, match=message):  # refused: nothing to project to
        project(users)  # the operator, without keys
    with pytest.raises(ValueError, match=message):  # refused here as well
        users.project()  # the method, without keys


def test_project_operator_raises_when_built() -> None:
    """A projection that can never run fails when built, not on ``.result``.

        pairs[1]
          ├─ a ──▶ TF(id=1)
          └─ b ──▶ TF(id=2)

    Would fail if the operator checked the names only when it runs, on ``.result``."""
    pair: TF = TF({"a": TF({"id": 1}), "b": TF({"id": 2})})  # a and b both hold an 'id'
    pairs: RF = RF({1: pair})  # one-entry RF, as project() works on the values of an RF

    message: str = "would both be stored as 'id'"  # the part of the error we expect
    with pytest.raises(ValueError, match=message):  # refused at construction
        project(pairs, "a.id", "b.id")  # built only, .result is never read


@pytest.mark.parametrize(
    "alias_name",
    [
        pytest.param("dept.name", id="dot"),
        pytest.param("dept__name", id="double-underscore"),
    ],
)
def test_project_alias_name_read_as_path_raises(alias_name: str) -> None:
    """An alias name with '.' or '__' raises, for the operator and the method alike.
    Would fail if such a name were accepted: a later project() reads 'dept.name' as a
    path, and ``__getitem__`` splits 'dept__name' at '__'; neither finds the value."""
    db: DBF = _create_testdata(frozen=False)  # user 1 is in department 'Dev'
    users: RF = db.users  # each user TF has a nested department TF
    aliases: dict[str, str] = {alias_name: "department.name"}  # name -> path

    refusal: str = f"the name {alias_name!r} contains '.' or '__'"  # the error text
    message: str = re.escape(refusal)  # '.' is a regex wildcard
    with pytest.raises(ValueError, match=message):  # refused: the name reads as a path
        project(users, **aliases)  # the operator
    with pytest.raises(ValueError, match=message):  # refused here as well
        users.project(**aliases)  # the method


def test_project_reads_double_underscore_as_one_key_not_as_a_path() -> None:
    """``project`` reads only '.' as a path: 'a__b' is looked up as one key.

        both[1]                  nested[1]
          ├─ a__b ──▶ 1            └─ a ──▶ TF(b=2)
          └─ a ──▶ TF(b=2)

    Would fail if ``project`` read '__' as a path, as ``[]`` and ``where`` do: it would
    then return 2 (the path a -> b) instead of 1, and find a value in ``nested``."""
    both: RF = RF({1: TF({"a__b": 1, "a": TF({"b": 2})})})  # a flat key and a path
    nested: RF = RF({1: TF({"a": TF({"b": 2})})})  # only the path a -> b

    kept: TF = project(both, "a__b").result[1]  # the projected value of entry 1
    # read with items, not with [], as [] reads '__' as a path:
    assert [(i.key, i.value) for i in kept] == [("a__b", 1)]  # the flat key's value
    assert len(project(nested, "a__b").result[1]) == 0  # no key 'a__b': left out


def test_project_collision_message_suggests_names_from_the_keys() -> None:
    """The collision error suggests keyword names built from the colliding keys; a key
    given twice counts once.
    Would fail if the suggestion were a fixed example unrelated to the call, or if 'a.id'
    given twice counted as a third key that still holds the name 'id'."""
    db: DBF = _create_testdata(frozen=False)  # three users
    users: RF = db.users  # 'name' is the user's, 'department.name' the department's

    names: str = "name='name', department_name='department.name'"  # dots become '_'
    suggestion: str = f"project({names})"  # the whole hint
    with pytest.raises(ValueError, match=re.escape(suggestion)):  # the hint is in there
        project(users, "name", "department.name")  # both would be stored as 'name'

    suggestion = "project(id='id', a_id='a.id')"  # 'id' stays usable for the key 'id'
    with pytest.raises(ValueError, match=re.escape(suggestion)):  # the hint is in there
        project(users, "id", "a.id", "a.id")  # 'a.id' twice is one key, not a third


@pytest.mark.parametrize(
    "first, second",
    [
        pytest.param("user._id", "order._id", id="double-underscore"),
        pytest.param("a.class", "class", id="python-keyword"),
        pytest.param("a.b.id", "a_b.id", id="same-suggestion"),
        pytest.param("a-b.id", "id", id="not-an-identifier"),
    ],
)
def test_project_collision_message_suggests_no_name_it_would_refuse(
    first: str, second: str
) -> None:
    """The collision error suggests no keyword names when one of them is not usable.
    Would fail if it suggested 'user__id' (refused for its '__'), 'class' (a Python
    keyword cannot be passed as a keyword) or 'a_b_id' for two different keys."""
    db: DBF = _create_testdata(frozen=False)  # any RF will do: the check needs no data
    users: RF = db.users  # the input of the projection

    with pytest.raises(ValueError) as refused:  # the two keys share their last segment
        project(users, first, second)  # refused when built
    message: str = str(refused.value)  # the error text
    assert "choose different names with keywords." in message  # the generic hint
    assert "e.g." not in message  # and no suggested names


@pytest.mark.parametrize(
    "keys, aliases",
    [
        pytest.param(("a.x",), {"x": 1}, id="non-text-alias-value"),
        pytest.param(("a.id", "b.id", "a_id"), {}, id="first-suggestion-taken"),
        pytest.param(("a.id", "b.id", "b_id"), {}, id="second-suggestion-taken"),
        pytest.param(("a.id", "b.id"), {"b_id": "a.id"}, id="taken-by-a-colliding-key"),
        pytest.param(("id", "a.id", "b.id"), {}, id="third-key-keeps-the-shared-name"),
    ],
)
def test_project_collision_message_suggests_no_name_for_other_reasons(
    keys: tuple[str, ...], aliases: dict[str, Any]
) -> None:
    """The collision error suggests no names for a key that is not text, or when another
    key of the call would still be stored under a suggested name.
    Would fail if a key that is not text broke the hint or got a suggested name, or if
    the hint suggested 'a_id' while the key 'a_id' is projected as well."""
    db: DBF = _create_testdata(frozen=False)  # any RF will do: the check needs no data
    users: RF = db.users  # the input of the projection

    with pytest.raises(ValueError) as refused:  # two different keys share one name
        project(users, *keys, **aliases)  # refused when built
    message: str = str(refused.value)  # the error text
    assert "choose different names with keywords." in message  # the generic hint
    assert "e.g." not in message  # and no suggested names


def test_project_collision_message_still_suggests_a_name_the_key_already_has() -> None:
    """The hint stays when a colliding key is also named by keyword as suggested.
    Would fail if a suggested name counted as taken by the very key it is suggested for.
    """
    db: DBF = _create_testdata(frozen=False)  # any RF will do: the check needs no data
    users: RF = db.users  # the input of the projection

    suggestion: str = "project(a_id='a.id', b_id='b.id')"  # names built from the keys
    with pytest.raises(ValueError, match=re.escape(suggestion)):  # the hint is there
        project(users, "a.id", "b.id", a_id="a.id")  # a_id already names 'a.id'


def test_project_path_under_two_names() -> None:
    """One path can be stored under its last segment and under an alias.
    Would fail if each path kept only one name, so that 'dept' replaced 'name'."""
    db: DBF = _create_testdata(frozen=False)  # user 1 is in department 'Dev'
    users: RF = db.users  # each user TF has a nested department TF
    path: str = "department.name"  # the department's name

    projected: RF = project(users, path, dept=path).result  # the path, named twice

    assert len(projected[1]) == 2  # two attributes, one value
    assert projected[1].name == "Dev"  # under the path's last segment
    assert projected[1].dept == "Dev"  # and under the alias


def test_project_non_text_key_is_not_a_path() -> None:
    """A key that is not text, such as the float 1.5, is a flat key, not a path.

        rf[1]
          ├─ 1.5 = "one and a half"
          └─ "a" = 1

    Would fail if ``str(key)`` decided what is a path: 1.5 would be split at its dot."""
    tf: TF = TF({1.5: "one and a half", "a": 1})  # a float key next to a text key
    rf: RF = RF({1: tf})  # one-entry RF, as project() works on the values of an RF

    projected: RF = project(rf, 1.5).result  # project to the float key

    assert len(projected[1]) == 1  # only the float key is kept
    assert projected[1][1.5] == "one and a half"  # under the float key itself


@pytest.mark.parametrize(
    "keys, aliases, expected",
    [
        pytest.param(
            ("name", "department.budget"),
            {"dept": "department.name"},
            {"name": "name", "budget": "department.budget", "dept": "department.name"},
            id="flat-path-alias",
        ),
        pytest.param(
            ("contact.address.city",),
            {},
            {"city": "contact.address.city"},
            id="deep-path",
        ),
        pytest.param(
            (),
            {"n": "name"},
            {"n": "name"},
            id="alias-only",
        ),
    ],
)
def test_projection_sources_maps_names_to_sources(
    keys: tuple[Any, ...], aliases: dict[str, Any], expected: dict[Any, Any]
) -> None:
    """``projection_sources`` maps each stored name to the key or path it reads, in order.
    Would fail if a path were not named by its last segment, an alias not by its
    keyword, or the positional keys did not come first, as in the call."""
    sources: dict[Any, Any] = projection_sources(keys, aliases)  # names, no data

    assert list(sources.items()) == list(expected.items())  # same pairs, same order


def test_project_nonexistent_flat_key():
    """Projecting onto a key that does not exist silently produces an empty result TF."""
    # Create test data — customers have 'name' and 'company', no 'ghost'
    db: DBF = _create_testdata(frozen=False)
    # customers RF: attributes are 'name' and 'company' only
    customers: RF = db.customers

    # Project onto a key that is not present in any TF
    customers_projected: RF = project(customers, "ghost").result

    # The outer RF must still contain one entry per customer
    assert len(customers_projected) == len(customers)
    # Each result TF must be empty — missing attributes are simply absent in FDM
    assert len(customers_projected[1]) == 0


def test_project_nonexistent_path():
    """Projecting onto a path where any segment is missing silently skips it."""
    # Create test data — department TF has 'name' and 'budget', no 'ghost'
    db: DBF = _create_testdata(frozen=False)
    # users RF: nested 'department' exists, but 'department.ghost' does not
    users: RF = db.users

    # Non-existent final segment: 'department' exists but 'ghost' is not in it
    projected_bad_leaf: RF = project(users, "department.ghost").result
    # Non-existent root segment: 'ghost' is not a key in the user TF at all
    projected_bad_root: RF = project(users, "ghost.name").result

    # Both cases must preserve the outer RF entry count
    assert len(projected_bad_leaf) == len(users)
    assert len(projected_bad_root) == len(users)
    # Both cases must yield empty TFs — missing path segments are silently skipped
    assert len(projected_bad_leaf[1]) == 0
    assert len(projected_bad_root[1]) == 0


def test_project_deep_path():
    """project resolves paths of depth > 2 (a.b.c) by traversing all intermediate segments."""
    # Build three levels of nesting: RF → TF(contact → TF(address → TF(city)))
    inner: TF = TF({"city": "Berlin"})
    # middle TF contains the innermost TF under 'address'
    middle: TF = TF({"address": inner, "zip": "10115"})
    # persons RF maps key 1 to a TF with nested 'contact'
    persons: RF = RF({1: TF({"contact": middle, "name": "Alice"})})

    # Project onto a three-segment path
    persons_projected: RF = project(persons, "contact.address.city").result

    # Entry count must be preserved
    assert len(persons_projected) == len(persons)
    # 'city' (last segment) must appear in the result TF
    assert "city" in persons_projected[1]
    # Intermediate and sibling keys must be absent
    assert "contact" not in persons_projected[1]
    assert "name" not in persons_projected[1]
    # Value must be the deeply nested city string
    assert persons_projected[1].city == "Berlin"


def test_project_computed_with_dependency():
    """Projecting onto a computed key together with its dependency keeps the lambda live."""
    # Build an RF with a TF that has a computed 'salary' depending on stored 'age'
    tf: TF = TF({"name": "Alice", "age": 30})
    # Add a computed attribute that multiplies age by 1000
    tf.add_computed("salary", lambda t: t["age"] * 1000)
    # Wrap in an RF
    rf: RF = RF({1: tf})

    # Project onto 'salary' and its dependency 'age'
    result: RF = project(rf, "salary", "age").result

    # 'salary' must be present as a computed key in the result TF
    assert "salary" in result[1]
    # 'age' must be present as the stored dependency
    assert "age" in result[1]
    # 'name' was not projected, must be absent
    assert "name" not in result[1]
    # The lambda must still evaluate correctly because 'age' is available
    assert result[1].salary == 30000


def test_project_computed_missing_dependency():
    """Projecting onto a computed key without its dependency preserves the lambda
    but raises AttributeError when the computed value is accessed."""
    # Build a TF with computed 'salary' depending on stored 'age'
    tf: TF = TF({"name": "Alice", "age": 30})
    # Computed attribute references 'age', which will not be in the projection
    tf.add_computed("salary", lambda t: t["age"] * 1000)
    # Wrap in an RF
    rf: RF = RF({1: tf})

    # Project onto 'salary' only — 'age' is deliberately excluded
    result: RF = project(rf, "salary").result

    # 'salary' must still be present (the lambda is preserved, not its value)
    assert "salary" in result[1]
    # 'age' must be absent — it was not in the projection
    assert "age" not in result[1]
    # Accessing 'salary' must fail because its dependency 'age' was projected away
    with pytest.raises(AttributeError):
        _ = result[1].salary


def test_project_computed_not_requested():
    """A computed key that is not listed in the projection is absent from the result."""
    # Build a TF with a stored 'name' and a computed 'salary'
    tf: TF = TF({"name": "Alice", "age": 30})
    # Computed attribute that is not included in the projection
    tf.add_computed("salary", lambda t: t["age"] * 1000)
    # Wrap in an RF
    rf: RF = RF({1: tf})

    # Project onto 'name' only — neither 'salary' nor 'age' is requested
    result: RF = project(rf, "name").result

    # 'name' must be present
    assert "name" in result[1]
    # Computed 'salary' must be absent — it was not listed in the projection
    assert "salary" not in result[1]
    # Stored 'age' must also be absent
    assert "age" not in result[1]


def test_project_computed_under_alias_stays_computed() -> None:
    """A computed attribute projected under an alias keeps its live lambda.

        rf[1]
          ├─ name   = "Alice"
          ├─ age    = 30
          └─ salary = λ t: t.age * 1000   (computed)

    Would fail if the alias stored the current value once instead of the live lambda."""
    tf: TF = TF({"name": "Alice", "age": 30})  # stored name and age
    tf.add_computed("salary", lambda t: t["age"] * 1000)  # salary is derived from age
    rf: RF = RF({1: tf})  # one-entry RF, as project() works on the values of an RF

    result: RF = project(rf, "age", pay="salary").result  # salary is stored as 'pay'

    assert "salary" not in result[1]  # the original name is not stored as well
    assert result[1].pay == 30000  # the lambda evaluates against the projected 'age'
    result[1].age = 40  # change the dependency in the projected TF
    assert result[1].pay == 40000  # pay follows: the computation stayed live


def test_project_on_tf_projects_each_value() -> None:
    """On a TF, ``project`` keeps the given keys in each value, which must be an AF.

        people (TF)
          ├─ "alice" ──▶ TF {name: "Alice", yob: 1990}
          └─ "bob"   ──▶ TF {name: "Bob",   yob: 1985}

    Mirrors the TF → TF example of the project tutorial. Would fail if ``project``
    picked keys of the TF itself instead of keys inside each of its values."""
    alice: TF = TF({"name": "Alice", "yob": 1990})  # first inner tuple
    bob: TF = TF({"name": "Bob", "yob": 1985})  # second inner tuple
    people: TF = TF({"alice": alice, "bob": bob})  # a TF whose values are TFs

    result: TF = people.project("name", born="yob")  # keep name, store yob as 'born'

    assert set(result.keys()) == {"alice", "bob"}  # the outer keys are all kept
    assert result["alice"].name == "Alice"  # name kept inside the first value
    assert result["alice"].born == 1990  # yob stored under its keyword name
    assert "yob" not in result["alice"]  # the source name is not stored as well
    assert result["bob"].name == "Bob"  # the same projection for the second value
    assert result["bob"].born == 1985  # including the keyword name


def test_project_on_tf_of_scalars_raises() -> None:
    """On a TF of scalars, ``project`` raises, as each value must be an AF;
    ``filter_keys`` keeps some attributes of a single tuple instead.

        tf (TF)
          ├─ name = "Alice"
          └─ yob  = 1990

    Mirrors the TF → TF note of the project tutorial. Would fail if ``project``
    silently returned an empty TF for scalar values."""
    tf: TF = TF({"name": "Alice", "yob": 1990})  # a single tuple of scalars

    with pytest.raises(TypeError, match="requires each value"):  # project's message
        tf.project("name")  # project looks inside each value, and a str has no keys

    kept: TF = filter_keys(tf, lambda key: key in {"name"}).result  # as in the tutorial
    assert set(kept.keys()) == {"name"}  # only name is kept
    assert kept.name == "Alice"  # with its value


def test_project_on_dbf_keeps_tuples_by_key() -> None:
    """On a DBF, each value is a relation, so ``project`` keeps tuples by key.

        db (DBF)
          ├─ "users"  ──▶ RF
          │                ├─ 1 ──▶ TF {name: "n", yob: 1}
          │                └─ 2 ──▶ TF {name: "m", yob: 2}
          ├─ "orders" ──▶ RF
          │                └─ 2 ──▶ TF {name: "m", yob: 2}   (no key 1)
          └─ "named"  ──▶ RF
                           └─ "name" ──▶ TF {name: "n", yob: 1}   (tuple 1 again)

    Mirrors the DBF → DBF example of the project tutorial. Would fail if ``project``
    projected the attributes of each tuple instead of the keys of each relation."""
    one: TF = TF({"name": "n", "yob": 1})  # tuple 1
    two: TF = TF({"name": "m", "yob": 2})  # tuple 2
    users: RF = RF({1: one, 2: two})  # a relation with both tuples
    named: RF = RF({"name": one})  # a relation storing a tuple under the key 'name'
    orders: RF = RF({2: two})  # a relation without key 1
    db: DBF = DBF({"users": users, "orders": orders, "named": named})  # 3 relations

    by_key: DBF = db.project(1)  # keep the tuple under key 1 in each relation
    renamed: DBF = db.project(first=1)  # the same tuple, stored under the key 'first'
    by_attribute: DBF = db.project("name")  # 'name' is an attribute, not a tuple key

    assert list(by_key["users"].keys()) == [1]  # only tuple 1 is left
    assert by_key["users"][1] is one  # and it is the whole tuple, unchanged
    assert len(by_key["orders"]) == 0  # a relation without key 1 is left empty
    assert list(renamed["users"].keys()) == ["first"]  # tuple 1 under its keyword name
    assert renamed["users"]["first"] is one  # the same tuple under the new key
    assert len(by_attribute["users"]) == 0  # no tuple is stored under the key 'name'
    assert by_attribute["named"]["name"] is one  # but this relation keeps its tuple
