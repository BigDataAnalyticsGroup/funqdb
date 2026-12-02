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


import inspect
import keyword
import pickle
import random
import warnings
from copy import copy
from typing import Generator, Iterable, Callable, Any
from typing import Self

from fdm.API import AttributeFunction, logger, AttributeFunctionSentinel
from fdm.util import Observable, Observer
from fql.predicates.constraints import AttributeFunctionConstraint
from fql.predicates.predicates import Predicate, satisfies
from fql.util import (
    Item,
    ConstraintViolationErrorFromOutside,
    ConstraintViolationError,
    ReadOnlyError,
    KeyDeletedSentinel,
    ChangeEvent,
)
from store.store import Store


class CompositeForeignObject:
    """A composite foreign object represents a relationship between multiple AFs. This replaces the traditional
    composite key in a relational database."""

    def __init__(self, *foreign_objects: AttributeFunction):
        self.foreign_objects: tuple[AttributeFunction, ...] = foreign_objects

    def __hash__(self):
        """Hash based on the UUIDs of the constituent AFs, which are immutable and unique.
        This makes CompositeForeignObject instances usable as dictionary keys (and therefore
        as keys in RFs and RSFs)."""
        return hash(tuple(k.uuid for k in self.foreign_objects))

    def __eq__(self, other: object) -> bool:
        """Two CompositeForeignObject instances are equal if they reference the same AFs
        (compared by identity/UUID). This ensures the relationship is correctly identified
        regardless of whether the same instance or a new one with the same components is used.
        """
        if isinstance(other, CompositeForeignObject):
            return self.foreign_objects == other.foreign_objects
        return NotImplemented

    def __contains__(self, foreign_object: AttributeFunction):
        """Check if a given AttributeFunction is part of the CompositeForeignObject."""
        return foreign_object in self.foreign_objects

    def subkey(self, index: int) -> AttributeFunction:
        """Get the subkey at the given index."""
        return self.foreign_objects[index]

    def __len__(self) -> int:
        """Get the number of subkeys in the CompositeForeignObject."""
        return len(self.foreign_objects)


def projection_sources(
    keys: tuple[Any, ...], aliases: dict[str, Any]
) -> dict[Any, Any]:
    """Map each name that ``project(*keys, **aliases)`` stores a value under to the key
    or path it reads that value from. A key is stored under its last path segment, an
    alias under its keyword. The rule needs no data, so callers can check a projection
    before they run it.

    @param keys: the positional keys or dot-separated paths of the projection.
    @param aliases: name=key pairs; the value found at the key is stored under the name.
    @return: the source key or path of each stored name, in the order given.
    @raises ValueError: If there is no key, an alias name contains ``.`` or ``__``, or two
        different keys would be stored under the same name.
    """
    if len(keys) < 1 and len(aliases) < 1:
        raise ValueError("At least one key must be provided for projection.")

    for name in aliases:
        _check_alias_name(name)

    # every key of the call under each name; a collision message needs all of them
    keys_by_name: dict[Any, list[Any]] = {}
    for key in keys:
        keys_by_name.setdefault(_last_segment(key), []).append(key)
    for name, key in aliases.items():
        keys_by_name.setdefault(name, []).append(key)

    sources: dict[Any, Any] = {}
    for name, named_keys in keys_by_name.items():
        different: list[Any] = [k for k in dict.fromkeys(named_keys)]
        if len(different) > 1:
            raise ValueError(
                _collision_message(name, different[0], different[1], keys_by_name)
            )
        sources[name] = different[0]
    return sources


def is_projection_path(key: Any) -> bool:
    """Tell whether ``project`` reads ``key`` as a dot-separated path; only text can be one.

    @param key: a positional key or the value of an alias.
    @return: True for text that contains a ``.``, False otherwise.
    """
    return isinstance(key, str) and "." in key


def _last_segment(key: Any) -> Any:
    """Return the name ``project`` stores ``key`` under: a path's last segment, else ``key``.

    @param key: a positional key or path of a projection.
    @return: the name the value is stored under.
    """
    if not is_projection_path(key):
        return key
    return key.rsplit(".", 1)[-1]


def _check_alias_name(name: str) -> None:
    """Raise ``ValueError`` if FDM would read the alias ``name`` as a path.

    A ``.`` makes a later ``project`` read the name as a path, and ``__getitem__`` splits a
    key at ``__``, so a value stored under such a name could not be read back by that name.

    @param name: the keyword of an alias.
    @raises ValueError: If ``name`` contains ``.`` or ``__``.
    """
    if "." in name or "__" in name:
        raise ValueError(
            f"project(): the name {name!r} contains '.' or '__', which FDM reads as a "
            "path; choose a name without them."
        )


def _collision_message(
    name: Any, first: Any, second: Any, keys_by_name: dict[Any, list[Any]]
) -> str:
    """Return the error message for two different keys that would both be stored as
    ``name``. It suggests a keyword name for each key, built from the key, when
    ``project`` accepts both names and no other key of the call is stored under them.

    @param name: the name both keys would be stored under.
    @param first: the key given first.
    @param second: the other key.
    @param keys_by_name: every key of the call under each name it would be stored under.
    @return: the message, with suggested names where they would work.
    """
    message: str = (
        f"project(): {first!r} and {second!r} would both be stored as {name!r}; "
        "choose different names with keywords"
    )
    first_name: str | None = _suggested_name(first)
    second_name: str | None = _suggested_name(second)
    # Python refuses the same keyword twice
    if first_name is None or second_name is None or first_name == second_name:
        return f"{message}."
    for suggested, key in ((first_name, first), (second_name, second)):
        if _is_taken(suggested, key, name, keys_by_name):
            return f"{message}."
    return f"{message}, e.g. project({first_name}={first!r}, {second_name}={second!r})."


def _is_taken(
    suggested: str, key: Any, name: Any, keys_by_name: dict[Any, list[Any]]
) -> bool:
    """Tell whether a key other than ``key`` would still be stored under ``suggested``
    once both colliding keys are named as suggested.

    @param suggested: the name suggested for ``key``.
    @param key: one of the two colliding keys.
    @param name: the name both colliding keys would be stored under; they give it up.
    @param keys_by_name: every key of the call under each name it would be stored under.
    @return: True if another key of the call is stored under ``suggested``.
    """
    others: list[Any] = [k for k in keys_by_name.get(suggested, []) if k != key]
    if suggested == name:
        # the other colliding key gives this name up; a third key would still hold it
        return len(dict.fromkeys(others)) > 1
    return len(others) > 0


def _suggested_name(key: Any) -> str | None:
    """Return ``key`` with each ``.`` as ``_`` if that is a keyword name ``project``
    accepts, else ``None``.

    @param key: one of two colliding keys.
    @return: the suggested keyword name, or ``None``.
    """
    if not isinstance(key, str):
        return None
    name: str = key.replace(".", "_")
    # a name with "__" is refused by _check_alias_name; a Python keyword cannot be passed
    if not name.isidentifier() or keyword.iskeyword(name) or "__" in name:
        return None
    return name


class DictionaryAttributeFunction[Key, Value](
    AttributeFunction[Key, Value], Observable, Observer
):
    """An AttributeFunction that uses a dictionary to store its attributes."""

    def __init__(
        self,
        data=None,
        frozen=False,
        observe_items: bool = False,
        lineage: list[str] = None,
        store: Store = None,
        schema: dict | None = None,
        computed: dict[Any, Callable] | None = None,
        default: Callable[[Any], Any] | None = None,
        domain: Iterable | None = None,
    ):
        """Initialize a DictionaryAttributeFunction.
        @param data: A dictionary of stored key-value pairs.
        @param frozen: Whether the AF is read-only after construction.
        @param observe_items: Whether to register as observer at Observable values.
        @param lineage: Provenance information for this AF.
        @param store: A Store instance for lazy loading of AF references.
        @param schema: Optional schema dict — see _apply_schema() for details.
        @param computed: Optional dict mapping attribute names to callables.
            Each callable receives this AF as its argument and is evaluated on every
            access (not cached). Computed attributes are indistinguishable from stored
            attributes when accessed via [], ., (), in, len, or iteration.
            They are read-only (cannot be overwritten or deleted), ephemeral (stripped
            on pickling), and must not overlap with stored keys.
        @param default: Optional fallback callable(key) -> value for keys not found
            in data or computed. Enables computed attribute functions (paper
            Sec 2.6): an AF with a default can generate values on the fly.
            Without a domain, the default covers a potentially infinite domain and is
            not reflected in len(), iteration, keys(), or values().
            Ephemeral (stripped on pickling).
        @param domain: Optional finite iterable of keys the default function covers
            (paper Sec 2.4). Does NOT restrict stored or computed keys — only
            limits where the default is called. Enables enumeration:
            len/iteration/keys/values reflect data ∪ computed ∪ domain.
        """
        self.__dict__["data"] = data or dict()
        self.__dict__["frozen"] = False  # start unfrozen to allow schema setup
        self.__dict__["af_constraints"] = set()
        self.__dict__["values_constraints"] = set()
        self.__dict__["observe_items"] = observe_items
        self.__dict__["observers"] = list()
        # how this attribute function was derived:
        self.__dict__["lineage"] = [] if lineage is None else lineage
        self.__dict__["store"] = store
        # Computed attributes: key -> callable(self), evaluated lazily on every access.
        # Stored separately from data to avoid the Tensor bug pattern (metadata
        # contaminating the data dict and breaking iteration/arithmetic).
        self.__dict__["computed"] = computed or {}
        # Default fallback: callable(key) -> value for any unstored key.
        # Enables computed attribute functions with potentially infinite domains.
        self.__dict__["default"] = default
        # Active domain: defines which keys the default function covers (paper
        # Sec 2.4). Does NOT restrict stored or computed keys — only limits
        # where the default is called. Enables enumeration of default-backed keys.
        if isinstance(domain, str):
            raise TypeError(
                f"domain must be an iterable of keys, not a string. "
                f"Did you mean domain={{'{domain}'}}?"
            )
        self.__dict__["domain"] = set(domain) if domain is not None else None
        if self.__dict__["domain"] is not None and default is None:
            warnings.warn(
                "domain= without default= has no effect — domain keys are "
                "only resolvable when a default function is set.",
                stacklevel=2,
            )
        # A key must be either stored or computed, never both — reject overlaps
        # to prevent trapped-value states where a stored value becomes unmodifiable:
        overlap = set(self.__dict__["data"]) & set(self.__dict__["computed"])
        if overlap:
            raise ValueError(
                f"Keys {overlap} exist in both data and computed. "
                f"A key must be either stored or computed, not both."
            )

        if observe_items:
            # register self as observer at all Observable values:
            for value in self.__dict__["data"].values():
                if isinstance(value, Observable):
                    value.add_observer(self)

        super().__init__()

        if schema is not None:
            self._apply_schema(schema)

        # apply the requested frozen state after schema setup:
        self.__dict__["frozen"] = frozen

    def _apply_schema(self, schema: dict) -> None:
        """Apply a schema dict: type values become a Schema constraint,
        AF-instance values additionally set up foreign references via .references()."""
        from fdm.schema import Schema as SchemaConstraint

        schema_types: dict = {}
        for key, value in schema.items():
            if isinstance(value, AttributeFunction):
                schema_types[key] = AttributeFunction
                self.references(key, value)
            else:
                schema_types[key] = value
        self.add_values_constraint(SchemaConstraint(schema_types))

    def add_computed(self, key: Any, func: Callable[..., Any]) -> "Self":
        """Add a computed attribute that is evaluated on every access (not cached).

        The callable receives this AF instance as its sole argument at *access time*,
        not at definition time. This means the computed value reflects the current state
        of stored attributes, e.g.::

            t = TF({"age": 20})
            t.add_computed("salary", lambda tf: 1000 * tf["age"])
            t.salary        # → 20000
            t["age"] = 30
            t.salary        # → 30000  (recomputed)

        @param key: The attribute name. Must not collide with an existing stored key.
        @param func: A callable(self) -> value, evaluated on every access.
        @raises ReadOnlyError: If the AF is frozen.
        @raises ValueError: If key already exists as a stored attribute.
        """
        if self.__dict__["frozen"]:
            raise ReadOnlyError(
                f"Attempt to add computed attribute '{key}'. "
                f"This DictionaryAttributeFunction is read-only."
            )
        if key in self.__dict__["data"]:
            raise ValueError(
                f"Key '{key}' already exists as a stored attribute. "
                f"A key must be either stored or computed, not both."
            )
        self.__dict__["computed"][key] = func
        return self

    def add_computed_per_value(self, key: Any, func: Callable[..., Any]) -> "Self":
        """Convenience method to add a computed attribute to all values of the AF.

        @param key: The attribute name. Must not collide with an existing stored key.
        @param func: A callable(self) -> value, evaluated on every access.
        @raises ReadOnlyError: If any value of the AF is frozen.
        @raises TypeError: If any value in the AF is not a DictionaryAttributeFunction (i.e., cannot have a computed attribute added).
        @raises ValueError: If key already exists as a stored attribute.
        """

        # validation pass
        for value in self.__dict__["data"].values():
            if not isinstance(value, DictionaryAttributeFunction):
                raise TypeError(
                    f"AF.add_computed_per_value() requires DictionaryAttributeFunction values, "
                    f"but found {type(value).__name__}."
                )
            if key in value.__dict__["data"]:
                raise ValueError(
                    f"Key '{key}' already exists as a stored attribute. "
                    f"A key must be either stored or computed, not both."
                )
            if value.__dict__["frozen"]:
                raise ReadOnlyError(
                    f"Attempt to add computed attribute '{key}'. "
                    f"This DictionaryAttributeFunction is read-only."
                )

        # mutation pass
        for value in self.__dict__["data"].values():
            value.add_computed(key, func)

        return self

    def add_default(self, func: Callable[[Any], Any]) -> None:
        """Set a default fallback function for keys not in data or computed.

        The callable receives the requested key as its sole argument and returns
        the value. This enables computed attribute functions (paper Sec 2.6):
        an AF with a default can generate values on the fly for any key::

            users = RF({1: TF({"name": "Alice"})})
            users.add_default(lambda key: TF({"name": f"User-{key}"}))
            users[999]  # → TF({"name": "User-999"})

        The default covers a potentially infinite domain — it is not reflected
        in len(), iteration, keys(), or values().

        @param func: A callable(key) -> value.
        @raises ReadOnlyError: If the AF is frozen.
        """
        if self.__dict__["frozen"]:
            raise ReadOnlyError(
                f"Attempt to set default function. "
                f"This DictionaryAttributeFunction is read-only."
            )
        self.__dict__["default"] = func

    def set_domain(self, domain: Iterable) -> None:
        """Set the active domain — the finite set of keys the default covers.

        The domain does not restrict stored or computed keys. It defines which
        keys the default function is valid for and enables their enumeration
        in len/iteration/keys/values.

        @param domain: A finite iterable of valid default keys.
        @raises ReadOnlyError: If the AF is frozen.
        """
        if isinstance(domain, str):
            raise TypeError(
                f"domain must be an iterable of keys, not a string. "
                f"Did you mean domain={{'{domain}'}}?"
            )
        if self.__dict__["frozen"]:
            raise ReadOnlyError(
                f"Attempt to set domain. "
                f"This DictionaryAttributeFunction is read-only."
            )
        self.__dict__["domain"] = set(domain)
        if self.__dict__["default"] is None:
            warnings.warn(
                "domain= without default= has no effect — domain keys are "
                "only resolvable when a default function is set.",
                stacklevel=2,
            )

    def __copy__(self) -> "DictionaryAttributeFunction":
        """Shallow-copy that preserves ephemeral state (computed, default, domain).

        copy.copy() falls back to __getstate__/__setstate__ when __copy__ is
        absent, which strips computed/default/domain (they are non-picklable).
        This override keeps them intact so that .copy() returns a fully
        functional clone.
        """
        cls = type(self)
        new = cls.__new__(cls)
        state = self.__dict__.copy()
        # Shallow-copy mutable containers so mutations are independent:
        state["data"] = state["data"].copy()
        state["computed"] = state["computed"].copy()
        state["observers"] = state["observers"].copy()
        state["af_constraints"] = state["af_constraints"].copy()
        state["values_constraints"] = state["values_constraints"].copy()
        state["lineage"] = state["lineage"].copy()
        if state["domain"] is not None:
            state["domain"] = state["domain"].copy()
        new.__dict__.update(state)
        return new

    def copy(self) -> "DictionaryAttributeFunction":
        """Create a copy of this AttributeFunction with a new UUID, i.e. this functions as a copy constructor for
        creating a new AttributeFunction based on an existing one, but with a new identity.
        """
        new_copy: DictionaryAttributeFunction = copy(self)
        new_copy._assign_uuid()
        return new_copy

    def add_attribute_function_constraint(
        self, constraint: AttributeFunctionConstraint
    ):
        """Add an attribute function-constraint to this AttributeFunction.
        @param constraint: A callable that takes a value and returns True if the value satisfies the constraint, False otherwise.
        """
        # check if frozen:
        if self.__dict__["frozen"]:
            raise ReadOnlyError(
                f"attempt to add a function constraint. This DictionaryAttributeFunction is read-only."
            )

        self.__dict__["af_constraints"].add(constraint)

    def remove_attribute_function_constraint(self, constraint):
        """Remove an attribute function-constraint from the AttributeFunction.
        @param constraint: The constraint to remove.
        """

        # check if frozen:
        if self.__dict__["frozen"]:
            raise ReadOnlyError(
                f"attempt to remove a function constraint. This DictionaryAttributeFunction is read-only."
            )

        self.__dict__["af_constraints"].remove(constraint)

    def add_values_constraint(self, constraint: AttributeFunctionConstraint):
        """Add a values-constraint to this AttributeFunction, i.e., this constraint must be fulfilled for all values.
        @param constraint: A callable that takes an attribute function and returns True if the attribute function
        satisfies the constraint, False otherwise.
        """
        # check if frozen:
        if self.__dict__["frozen"]:
            raise ReadOnlyError(
                f"attempt to add a values constraint. This DictionaryAttributeFunction is read-only."
            )

        self.__dict__["values_constraints"].add(constraint)

    def remove_values_constraint(self, constraint):
        """Remove a values-constraint from the AttributeFunction.
        @param constraint: The constraint to remove.
        """
        # check if frozen:
        if self.__dict__["frozen"]:
            raise ReadOnlyError(
                f"attempt to remove a values constraint. This DictionaryAttributeFunction is read-only."
            )

        self.__dict__["values_constraints"].remove(constraint)

    def references(self, key: Key, parent_attribute_function: AttributeFunction):
        """Convenience method to express a foreign value constraint, i.e., the value of the item with the given key
        mapped to by the given target attribute function. Adds constraints to both the target and the source attribute function.
        """
        from fdm.schema import ForeignValueConstraint

        self.add_values_constraint(
            ForeignValueConstraint(key, parent_attribute_function)
        )
        from fdm.schema import ReverseForeignObjectConstraint

        parent_attribute_function.add_values_constraint(
            ReverseForeignObjectConstraint(key, self)
        )
        return self

    def add_observer(self, observer: Observer):
        """Add an observer to the AttributeFunction.
        @param observer: The observer to add.
        """
        # check if frozen:
        if self.__dict__["frozen"]:
            raise ReadOnlyError(
                f"attempt to add an observer. This DictionaryAttributeFunction is read-only."
            )

        self.__dict__["observers"].append(observer)

    def notify_observers(self, item: Item, event: ChangeEvent):
        """Notify all observers of a change.
        @param item: The item that has changed.
        """
        for observer in self.__dict__["observers"]:
            observer.receive_notification(self, item, event)

    def remove_observer(self, observer):
        """Remove an observer from the AttributeFunction.
        @param observer: The observer to remove.
        """
        # check if frozen:
        if self.__dict__["frozen"]:
            raise ReadOnlyError(
                f"attempt to remove an observer. This DictionaryAttributeFunction is read-only."
            )

        self.__dict__["observers"].remove(observer)

    def freeze(self):
        """Make the AttributeFunction read-only."""
        self.__dict__["frozen"] = True

    def unfreeze(self):
        """Make the AttributeFunction writable."""
        self.__dict__["frozen"] = False

    def frozen(self) -> bool:
        """Check if the AttributeFunction is read-only.
        @return: True if the AttributeFunction is read-only, False otherwise.
        """
        return self.__dict__["frozen"]

    def __getitem__(self, key: Key) -> Any:
        """Customize item access. This must be used for non-str-type keys.
        TODO: discuss whether we really want to have this
        Supports __-syntax for accessing sub-items of values, e.g., if we have an item with key "department" and value
        being a TF with an item with key "name", we can access the name of the department with "department__name".

        @param key: The key of the item being accessed.
        @return: The value of the requested item.
        """
        key_suffix: str | None = None
        if type(key) is str:
            if "__" in key:
                key_suffix: str | None = key.split("__")[1:]
                key: str = key.split("__")[0]
        if key in self.__dict__["data"]:
            value: Value | AttributeFunctionSentinel = self.__dict__["data"][key]

            # if we have a reference to a store and the value is an AttributeFunctionSentinel, we load the actual
            # AttributeFunction instance from the store:
            if self.__dict__["store"] is not None and isinstance(
                value, AttributeFunctionSentinel
            ):
                # load the AttributeFunction from the store:
                value: AttributeFunction = self.__dict__["store"].get(value.id)
                # update the data dict with the loaded AttributeFunction for future accesses:
                self.__dict__["data"][key] = value

            # if the suffix is not empty, we try to access the sub-item of the value with the suffix as key, otherwise
            # we return the value itself:
            return (
                value.__getitem__("__".join(key_suffix))
                if (key_suffix and len(key_suffix) > 0)
                else value
            )
        elif key in self.__dict__["computed"]:
            # Computed attribute: call the stored function with self as argument.
            # The value is recomputed on every access (no caching), so it always
            # reflects the current state of stored attributes.
            value = self.__dict__["computed"][key](self)
            return (
                value.__getitem__("__".join(key_suffix))
                if (key_suffix and len(key_suffix) > 0)
                else value
            )
        elif self.__dict__["default"] is not None and (
            self.__dict__["domain"] is None or key in self.__dict__["domain"]
        ):
            # Default fallback: generate a value for keys in the domain (or any
            # key if no domain is set). The domain scopes where the default applies
            # — it does NOT restrict stored or computed keys. The callable receives
            # the key as argument (not self), enabling computed AFs (Sec 2.6).
            value = self.__dict__["default"](key)
            return (
                value.__getitem__("__".join(key_suffix))
                if (key_suffix and len(key_suffix) > 0)
                else value
            )
        else:
            raise AttributeError

    def _check_value_constraints(
        self, value: Value, event: ChangeEvent, triggered_by_notification: bool = False
    ):
        """Check all constraints on a given item.
        @param item: The item to check.
        @param triggered_by_notification: Whether the check was triggered by a notification from an observed value.
        """
        for constraint in self.__dict__["values_constraints"]:
            if not constraint(value, event):
                message: str = (
                    f"Value '{value}' does not satisfy constraint:\n'{inspect.getsource(constraint.__call__)}'.\n "
                )
                if triggered_by_notification:
                    raise ConstraintViolationErrorFromOutside(message)
                raise ConstraintViolationError(message)

    def _check_attribute_function_constraints(
        self, event: ChangeEvent, triggered_by_notification: bool = False
    ):
        """Check all attribute function constraints on the current AttributeFunction."""
        for constraint in self.__dict__["af_constraints"]:
            if not constraint(self, event):
                message: str = (
                    f"AttributeFunction'{self}' does not satisfy constraint:\n'{inspect.getsource(constraint.__call__)}'."
                )
                if triggered_by_notification:
                    raise ConstraintViolationErrorFromOutside(message)
                raise ConstraintViolationError(message)

    def receive_notification(
        self, observable: "Observable", item_from_observable: Item, event: ChangeEvent
    ):
        """Notify the AttributeFunction of a change in an observed value.
        @param item: The item that has changed.
        """
        # when a value changes, we need to notify our observers about the change:
        # TODO: wrong: should call with the item that changed, not with the observable (the value in this case):
        # so we have to find all items pointing to that TP, which can mbe multiple ones!
        # brute force search:
        # TODO: maybe we should keep an inverted index for that?
        for item in self:
            if item.value == observable:
                self._check_value_constraints(
                    item.value, event, triggered_by_notification=True
                )
        # TODO: do we need to notify recursively here?
        # self.notify_observers(item)
        self._check_attribute_function_constraints(
            event, triggered_by_notification=True
        )

    def __setitem__(self, key: Key, value: Value):
        """Customize item assignment. This must be used for non-str-type keys.
        @param key: The key of the item being assigned.
        @param value: The value to assign to the item.
        """
        # check if frozen:
        if self.__dict__["frozen"]:
            raise ReadOnlyError(
                f"Write attempt to attribute '{key}'. This DictionaryAttributeFunction is read-only."
            )
        # Computed attributes are derived values — overwriting them with a stored
        # value would silently break the computation contract. Raise instead.
        if key in self.__dict__["computed"]:
            raise ReadOnlyError(
                f"Write attempt to computed attribute '{key}'. "
                f"Computed attributes cannot be overwritten."
            )

        # check constraints on the item and on self:
        item: Item = Item(key, value)

        # unroll logic:
        key_existed_before: bool = key in self.__dict__["data"]
        _old_value: Value = self.__dict__["data"][key] if key_existed_before else None

        self.__dict__["data"][key] = value

        try:
            self._check_value_constraints(item.value, ChangeEvent.UPDATE)
            self._check_attribute_function_constraints(ChangeEvent.UPDATE)
        except ConstraintViolationError as e:
            # rollback change:
            if key_existed_before:
                self.__dict__["data"][key] = _old_value
            else:
                del self.__dict__["data"][key]
            raise e

        # notify observers about the change:
        self.notify_observers(item, ChangeEvent.UPDATE)

    def __delitem__(self, key):
        """Customize item deletion. This must be used for non-str-type keys."""
        if self.__dict__["frozen"]:
            raise ReadOnlyError(
                f"Delete attempt to attribute '{key}'. This DictionaryAttributeFunction is read-only."
            )
        # Computed attributes are definitions, not stored data — deleting them
        # through the regular item API would be confusing. Raise instead.
        if key in self.__dict__["computed"]:
            raise ReadOnlyError(
                f"Delete attempt to computed attribute '{key}'. "
                f"Computed attributes cannot be deleted."
            )

        if key in self.__dict__["data"]:
            # unroll logic:
            # keep ref to old value:
            _old_value: Value = self.__dict__["data"][key]

            try:
                del self.__dict__["data"][key]
                self._check_attribute_function_constraints(ChangeEvent.DELETE)
                self._check_value_constraints(_old_value, ChangeEvent.DELETE)
            except ConstraintViolationError as e:
                # rollback change:
                self.__dict__["data"][key] = _old_value
                raise e
            # notify observers about the change:
            self.notify_observers(Item(key, KeyDeletedSentinel), ChangeEvent.DELETE)

        else:
            raise AttributeError

    def __contains__(self, item) -> bool:
        """Check if a key exists in this AF (data ∪ computed ∪ resolvable domain).
        Domain keys are only included when a default function is set."""
        if item in self.__dict__["data"] or item in self.__dict__["computed"]:
            return True
        return (
            self.__dict__["domain"] is not None
            and self.__dict__["default"] is not None
            and item in self.__dict__["domain"]
        )

    def __len__(self) -> int:
        """Return the total number of attributes (data ∪ computed ∪ resolvable domain).
        Domain keys are only counted when a default function is set."""
        all_keys = set(self.__dict__["data"]) | set(self.__dict__["computed"])
        if self.__dict__["domain"] is not None and self.__dict__["default"] is not None:
            all_keys |= self.__dict__["domain"]
        return len(all_keys)

    def __iter__(self):
        """Iterate over all items as Item(key, value) objects.
        Yields stored items, then computed items, then default-backed items
        for domain keys not already covered by data or computed."""

        def mapper(item):
            return Item(item[0], item[1])

        yield from map(mapper, self.__dict__["data"].items())
        for key, func in self.__dict__["computed"].items():
            yield Item(key, func(self))
        # Yield default-backed items for domain keys not in data or computed:
        if self.__dict__["domain"] is not None and self.__dict__["default"] is not None:
            covered = set(self.__dict__["data"]) | set(self.__dict__["computed"])
            for key in self.__dict__["domain"]:
                if key not in covered:
                    yield Item(key, self.__dict__["default"](key))

    def keys(self) -> Generator:
        """Get the keys of the AttributeFunction (data ∪ computed ∪ resolvable domain).
        Domain keys are only included when a default function is set.
        @return: An iterable of the keys.
        """
        yield from self.__dict__["data"].keys()
        yield from self.__dict__["computed"].keys()
        if self.__dict__["domain"] is not None and self.__dict__["default"] is not None:
            covered = set(self.__dict__["data"]) | set(self.__dict__["computed"])
            for key in self.__dict__["domain"]:
                if key not in covered:
                    yield key

    def values(self):
        """Get the values of the AttributeFunction (data ∪ computed ∪ resolvable domain).
        @return: An iterable of the values.
        """
        yield from self.__dict__["data"].values()
        for func in self.__dict__["computed"].values():
            yield func(self)
        if self.__dict__["domain"] is not None and self.__dict__["default"] is not None:
            covered = set(self.__dict__["data"]) | set(self.__dict__["computed"])
            for key in self.__dict__["domain"]:
                if key not in covered:
                    yield self.__dict__["default"](key)

    def __eq__(self, other: "DictionaryAttributeFunction") -> bool:
        """Check equality between two DictionaryAttributeFunction instances based on their items.
        @param other: The other DictionaryAttributeFunction instance to compare with.
        @return: True if both instances have the same items, False otherwise.
        """
        if not isinstance(other, DictionaryAttributeFunction):
            return False

        self_items: set[Item] = {item for item in self}
        other_items: set[Item] = {item for item in other}

        return self_items == other_items

    def update(self, other: "AttributeFunction[Key, Value]"):
        """Update the current AttributeFunction with the stored items of another one.
        Computed attributes of the source are skipped — they are not materialized.
        @param other: The AttributeFunction to update with.
        """
        # iterate only over stored items to avoid materializing computed attributes:
        for key, value in other.__dict__["data"].items():
            if key in self:
                logger.warning(f"key '{key}' already exists and will be overwritten.")
            self.__setitem__(key, value)

    def print(self, flat=False, recursion_depth: int = 0):
        """Print representation of the current AttributeFunction."""
        prefix: str = "    " * recursion_depth
        for item in self:
            if isinstance(item.value, AttributeFunction):
                if flat:
                    print(prefix + f"{item.key}: {item.value}")
                else:
                    print(prefix + f"{item.key}:")
                    item.value.print(flat=flat, recursion_depth=recursion_depth + 1)
            else:
                print(prefix + f"{item.key}: {item.value}")

    def my_str(self, flat=False, recursion_depth: int = 0):
        ret: str = ""
        prefix: str = "    " * recursion_depth
        for item in self:
            if isinstance(item.value, AttributeFunction):
                if flat:
                    ret += (
                        prefix
                        + f"{item.key}: {item.value.__repr__() if item.value else "NONE"}\n"
                    )
                else:
                    ret += prefix + f"{item.key}:\n"
                    ret += item.value.my_str(
                        flat=flat, recursion_depth=recursion_depth + 1
                    )
            else:
                ret += prefix + f"{item.key}: {item.value}\n"
        return ret

    def __str__(self):
        """String representation of the current AttributeFunction."""
        return self.my_str(flat=True)

    def __repr__(self):
        """String representation of the current AttributeFunction used fo dev purposes (including the debugger)."""
        return self.__class__

    def get_lineage(self) -> list[str]:
        """Get the lineage of this AttributeFunction.
        @return: A list representing the lineage.
        """
        return self.__dict__["lineage"]

    def add_lineage(self, entry: str):
        """Add an entry to the lineage of this AttributeFunction."""

        # check if frozen:
        if self.__dict__["frozen"]:
            raise ReadOnlyError(
                f"attempt to add lineage. This DictionaryAttributeFunction is read-only."
            )

        self.__dict__["lineage"].append(entry)

    def __getstate__(self):
        """This method defines what data gets saved when the object is pickled."""
        # handle values of type AttributeFunction, i.e. store their UUIDs instead

        # create a physical copy of the data dict, otherwise we would modify the original data dict when
        # replacing AttributeFunctions with their UUIDs:
        state_dict = self.__dict__.copy()
        state_dict["data"] = state_dict["data"].copy()
        state_dict["observers"] = state_dict["observers"].copy()

        # We also need to handle the store reference, otherwise we would try to pickle the whole store,
        #  which is not what we want, see Store class for that
        state_dict["store"] = None
        # Computed attributes contain lambdas/closures which cannot be pickled.
        # They are ephemeral by design — after deserialization, the caller must
        # re-attach computed definitions via add_computed() or the constructor.
        state_dict["computed"] = {}
        # Default fallback is also a lambda — strip it for the same reason:
        state_dict["default"] = None
        # Domain is stripped too: it may reference keys only resolvable via
        # default or computed (both stripped above). After deserialization the
        # caller must re-attach domain via set_domain() if needed.
        state_dict["domain"] = None
        # Constraint sets may hold arbitrary user-supplied callables (bare
        # lambdas, ad-hoc classes). On the read path, the default pickle
        # decoder happily executes whatever those objects' __reduce__
        # returns — a deserialization-gadget channel (see KNOWN_BUGS.md H3).
        # Keep only objects whose class genuinely inherits from
        # AttributeFunctionConstraint; the rest is ephemeral by design,
        # like computed/default/domain above. Callers reattach custom
        # constraints after deserialization.
        state_dict["af_constraints"] = {
            c
            for c in state_dict["af_constraints"]
            if isinstance(c, AttributeFunctionConstraint)
        }
        state_dict["values_constraints"] = {
            c
            for c in state_dict["values_constraints"]
            if isinstance(c, AttributeFunctionConstraint)
        }
        for key, value in state_dict["data"].items():
            if isinstance(value, AttributeFunction):
                # replace the AttributeFunction with a AttributeFunctionSentinel:
                state_dict["data"][key] = AttributeFunctionSentinel(value.uuid)

        # replace the AttributeFunction with a AttributeFunctionSentinel:
        state_dict["observers"] = [
            AttributeFunctionSentinel(f.uuid) for f in state_dict["observers"]
        ]

        return state_dict

    def __setstate__(self, state):
        """This method defines how to restore the object when unpickling.
        TODO: Custom unpickling logic to restore observers."""
        # Defense in depth: __getstate__ already filters the constraint sets,
        # but a hand-crafted pickle stream can still embed other types.
        # Refuse to materialise the AF if any constraint is not an
        # AttributeFunctionConstraint, so we never reinstall a gadget into a
        # live AF (see KNOWN_BUGS.md H3).
        for field in ("af_constraints", "values_constraints"):
            for c in tuple(state.get(field) or ()):
                if not isinstance(c, AttributeFunctionConstraint):
                    raise pickle.UnpicklingError(
                        f"refusing to deserialize {field} entry of type "
                        f"{type(c).__module__}.{type(c).__name__}"
                    )
        self.__dict__.update(state)

    # Django ORM-style lookup operators for use in where() kwargs.
    # If the last __-segment of a kwarg key matches a key in this dict,
    # it is treated as a lookup operator; otherwise the entire key is
    # treated as a field path with an implicit "exact" lookup.
    _LOOKUPS: dict[str, Callable] = {
        "exact": lambda attr, val: attr == val,
        "lt": lambda attr, val: attr < val,
        "lte": lambda attr, val: attr <= val,
        "gt": lambda attr, val: attr > val,
        "gte": lambda attr, val: attr >= val,
        "in": lambda attr, val: attr in val,
        "contains": lambda attr, val: val in attr,
        "icontains": lambda attr, val: val.lower() in attr.lower(),
        "startswith": lambda attr, val: attr.startswith(val),
        "endswith": lambda attr, val: attr.endswith(val),
        "isnull": lambda attr, val: (attr is None) == val,
        "range": lambda attr, val: val[0] <= attr <= val[1],
    }

    @staticmethod
    def _parse_lookup(key: str) -> tuple[str, str]:
        """Parse a kwarg key into (field_path, lookup_name).
        If the last __-segment is a known lookup, split it off;
        otherwise treat the whole key as a field path with implicit 'exact'.
        Examples:
            'name'              -> ('name', 'exact')
            'department__name'  -> ('department__name', 'exact')   # traversal only
            'salary__gte'       -> ('salary', 'gte')               # lookup
            'department__name__gte' -> ('department__name', 'gte') # traversal + lookup
        """
        if "__" in key:
            field_path, last_segment = key.rsplit("__", 1)
            if last_segment in DictionaryAttributeFunction._LOOKUPS:
                return field_path, last_segment
        return key, "exact"

    def where(
        self, predicate: Callable[..., Any] | Predicate = None, **kwargs
    ) -> "DictionaryAttributeFunction":
        """Filter the items of this DictionaryAttributeFunction based on the given conditions.
        @param predicate: A callable or structured ``Predicate``. Plain callables receive an
            ``Item`` and return True/False. Structured ``Predicate`` instances are automatically
            applied to ``item.value`` (the TF value), consistent with ``filter_values`` semantics.
        @param kwargs: Keyword arguments for filtering conditions, phrased directly against the value of this attribute
        function. Supports Django ORM-style lookups: field__lt, field__lte, field__gt, field__gte, field__in,
        field__contains, field__icontains, field__startswith, field__endswith, field__isnull, field__range.
        Plain field=value is equivalent to field__exact=value.

        @return: A new DictionaryAttributeFunction instance containing only the items that satisfy the filtering conditions.
            The result carries over this AF's outgoing ForeignValueConstraints (foreign keys) so that a filtered
            relation stays joinable. Unlike the ``filter_items`` operator, the result is returned unfrozen, so a
            later write to it is now checked against those foreign keys (a write whose reference value is absent from
            the target raises ``ConstraintViolationError``).
        """
        result: DictionaryAttributeFunction = type(
            self
        )()  # create result instance of the same type as self

        # TODO: shouldn't this be a copy constructor instead?
        # the following triggers errors in some unit tests,
        # result: DictionaryAttributeFunction = self.copy()
        # result.unfreeze()
        # NB: a copy constructor would also carry over the reverse-side
        # ReverseForeignObjectConstraint, which must NOT survive onto a filtered
        # subset — see the ForeignValueConstraint-only carry-over loop below.

        # TODO: delegate to FQL operator

        assert predicate is None or callable(predicate)
        assert kwargs is None or dict

        # Structured predicates operate on values (filter_values semantics),
        # while plain callables receive the full Item.
        is_structured: bool = isinstance(predicate, Predicate)

        item: Item
        # loop over entries of self:
        for item in self:
            # if predicate exists, evaluate it:
            if predicate is not None:
                subject: Any = item.value if is_structured else item
                if not satisfies(predicate, subject):
                    continue

            # if kwargs conditions exist, evaluate them (Django ORM-style conjunct):
            match: bool = True
            for key, value in kwargs.items():
                field_path, lookup_name = self._parse_lookup(key)
                lookup_fn = self._LOOKUPS[lookup_name]
                if not (
                    hasattr(item.value, field_path)
                    and lookup_fn(getattr(item.value, field_path), value)
                ):
                    match = False
                    break

            if match:
                result[item.key] = item.value

        # Carry over the outgoing foreign-key constraints so that a filtered relation
        # keeps its references (e.g. for a downstream semijoin/join). Only
        # ForeignValueConstraints are copied: the reverse-side ReverseForeignObjectConstraint
        # points back at the full, unfiltered source and would be wrong on a filtered subset.
        # Copied after the item loop so no per-write validation is triggered.
        # Local import: fdm.schema imports this module, so a top-level import would be circular.
        from fdm.schema import ForeignValueConstraint

        # Read the raw set (same access pattern as references()/_find_ref_direction).
        for constraint in self.__dict__["values_constraints"]:
            if isinstance(constraint, ForeignValueConstraint):
                result.add_values_constraint(constraint)

        return result

    # "/": a keyword may be named "self"
    def project(self, /, *keys: Any, **aliases: Any) -> "DictionaryAttributeFunction":
        """Project the values of this DictionaryAttributeFunction based on the given keys.

        Keys may be flat (e.g. ``"name"``) or dot-separated paths (e.g. ``"department.name"``).
        For a path key the intermediate segments are traversed and the value is stored under
        the last segment in the result TF.  Missing paths are silently skipped — consistent
        with FDM's convention that absent attributes are simply not present.

        A keyword chooses the name the value is stored under:
        ``project(dept_name="department.name")`` stores the value under ``dept_name``. Two
        different keys that would be stored under the same name, such as ``"a.id"`` and
        ``"b.id"``, raise ``ValueError``: name them with keywords instead (see
        ``projection_sources``).

        @param keys: the keys (or dot-separated paths) to project to.
        @param aliases: name=key pairs; the value found at the key (or path) is stored under
            the name. A name must not contain ``.`` or ``__``.
        @return: A new DictionaryAttributeFunction instance whose values hold only the
            projected attributes, each under its name.
        @raises ValueError: If no keys are provided, an alias name contains ``.`` or ``__``,
            or two different keys would get the same name.
        @raises TypeError: If any value in this AF is not a DictionaryAttributeFunction.
        """
        sources: dict[Any, Any] = projection_sources(keys, aliases)

        result: DictionaryAttributeFunction = type(
            self
        )()  # create result instance of the same type as self

        # flat keys are found while copying the stored items, so each maps to all its
        # names (e.g. "name" and n="name"); a path is walked once per name
        names_by_flat_key: dict[Any, list[Any]] = {}
        path_by_name: dict[Any, str] = {}
        for name, source in sources.items():
            if is_projection_path(source):
                path_by_name[name] = source
            else:
                names_by_flat_key.setdefault(source, []).append(name)

        # TODO: make operator, via new transform_values operator?
        # what about inserting multiple items into an AF?
        def _apply_to_tf(
            input_DAF: DictionaryAttributeFunction,
        ) -> DictionaryAttributeFunction:
            """Return ``input_DAF`` projected to the names of the enclosing call."""
            output_DAF: DictionaryAttributeFunction = type(input_DAF)()
            # Copy only stored items that are in the flat projection set:
            for key, value in input_DAF.__dict__["data"].items():
                for name in names_by_flat_key.get(key, ()):
                    output_DAF[name] = value
            # Carry over computed definitions for projected keys — the lambda
            # itself is preserved, not its current value, so the computation
            # stays live on the projected AF. Note: if the lambda references
            # a key that was excluded from the projection, or that is stored under
            # a keyword name, it will raise AttributeError on access (same as
            # dropping or renaming a dependency attribute). If a keyword or a path's
            # last segment stores another attribute under a name the lambda reads,
            # the lambda silently reads that attribute; if a keyword or a rename
            # stores the computed attribute itself under a name its lambda reads,
            # reading it recurses without end. See the `project` / `rename` entry
            # in TODO.md.
            for key, func in input_DAF.__dict__["computed"].items():
                for name in names_by_flat_key.get(key, ()):
                    output_DAF.add_computed(name, func)
            # Note: domain-backed keys (present only via default+domain) are
            # intentionally excluded from flat projection. They are derived from
            # the full attribute space of the source TF; projecting a subset
            # would silently change the semantics of the default function. Path
            # keys can still reach domain-backed intermediate segments because
            # the traversal uses __getitem__, which honours the default function.
            # Resolve dot-separated paths: use __contains__ and __getitem__ so that
            # computed and domain-backed keys are reachable at every level, then
            # store the final value under the path's name.
            for name, path in path_by_name.items():
                segments: list[str] = path.split(".")
                current: DictionaryAttributeFunction = input_DAF
                found: bool = True
                for segment in segments[:-1]:
                    if (
                        not isinstance(current, DictionaryAttributeFunction)
                        or segment not in current
                    ):
                        found = False
                        break
                    current = current[segment]
                if found and isinstance(current, DictionaryAttributeFunction):
                    last: str = segments[-1]
                    if last in current:
                        output_DAF[name] = current[last]
            return output_DAF

        # loop over entries of self:
        for outer_item in self:
            if not isinstance(outer_item.value, DictionaryAttributeFunction):
                raise TypeError(
                    f"project() requires each value to be a DictionaryAttributeFunction, "
                    f"but found {type(outer_item.value).__name__} at key '{outer_item.key}'."
                )
            # apply projection to each inner TF:
            result[outer_item.key] = _apply_to_tf(outer_item.value)

        return result

    def rename(self, **kwargs) -> "DictionaryAttributeFunction":
        """Rename keys in the values of this DictionaryAttributeFunction.
        Analogous to the rename operator ρ in relational algebra.

        The kwargs map old key names to new key names. Keys not mentioned in kwargs are kept as-is.
        Returns a new AF of the same type — the original is not modified.

        This operates one level deep: it renames keys inside each *value* of self, not the keys of
        self itself. For example, on an RF it renames attributes inside each TF, not the tuple keys.

        Example:
            users.rename(name="first_name", yob="birth_year")
            # Before: RF({1: TF({"name": "Alice", "yob": 1990}), ...})
            # After:  RF({1: TF({"first_name": "Alice", "birth_year": 1990}), ...})

        Note: domain-backed keys (present only via default+domain) are intentionally excluded
        from renaming — same rationale as in ``project()``.

        @param kwargs: old_key=new_key pairs, e.g. rename(name="first_name").
        @return: A new DictionaryAttributeFunction where each value has its keys renamed accordingly.
        @raises ValueError: If no rename mappings are provided, or if any key is a dot-separated path.
        @raises TypeError: If any value in this AF is not a DictionaryAttributeFunction.
        """
        if len(kwargs) < 1:
            raise ValueError("At least one rename mapping must be provided.")
        path_keys = [k for k in kwargs if "." in k]
        if path_keys:
            raise ValueError(
                f"rename() does not support path-based keys: {path_keys}. "
                f"rename() operates one level deep; use project() for nested access."
            )

        # create a new AF of the same type (e.g. RF → RF):
        result: DictionaryAttributeFunction = type(self)()

        outer_item: Item
        for outer_item in self:
            if not isinstance(outer_item.value, DictionaryAttributeFunction):
                raise TypeError(
                    f"rename() requires each value to be a DictionaryAttributeFunction, "
                    f"but found {type(outer_item.value).__name__} at key '{outer_item.key}'."
                )
            # create a new value AF of the same type as the original value (e.g. TF → TF):
            renamed: DictionaryAttributeFunction = type(outer_item.value)()
            # Copy stored items with potentially renamed keys:
            for key, value in outer_item.value.__dict__["data"].items():
                new_key = kwargs.get(key, key)
                renamed[new_key] = value
            # Carry over computed definitions under their (potentially renamed) keys.
            # The lambda itself is preserved — only the key changes, the computation
            # stays live. The lambda still references the original attribute names
            # internally (e.g. tf["age"]), so a rename that stores another attribute
            # under such a name changes what the lambda reads; see the `project` /
            # `rename` entry in TODO.md.
            for key, func in outer_item.value.__dict__["computed"].items():
                new_key = kwargs.get(key, key)
                renamed.add_computed(new_key, func)
            # preserve the outer key (e.g. the tuple ID in an RF):
            result[outer_item.key] = renamed

        return result

    def random_item(self) -> Any:
        """Get a random item from the AttributeFunction.
        @return: A random item.
        """
        assert (
            len(self) > 0
        ), "Cannot get a random item from an empty AttributeFunction."

        # TODO: could be more efficient
        return random.choice(list(self))


# --- AF Type Hierarchy ---
#
# The following classes form the core type hierarchy of the Functional Data Model (FDM).
# Each level nests the level below as its values, creating a uniform recursive structure:
#
#   SDBF  →  DBF  →  RF  →  TF  →  scalar values
#
# Every level is a DictionaryAttributeFunction, meaning the same operations (where, project,
# rename, filter, etc.) work uniformly at any level. This is a key difference to the relational
# model where tuples, relations, and databases are distinct concepts with different operations.
#
# In addition, RSF (Relationship Function) models N:M relationships using CompositeForeignObjects
# as keys, and Tensor extends DAF with multi-dimensional composite keys and element-wise arithmetic.


class TF[Key, Value](DictionaryAttributeFunction[Key, Value]):
    """A tuple function: maps attribute names to scalar values.
    Analogous to a single row/tuple in the relational model, but as a first-class function.
    Example: TF({"name": "Alice", "yob": 1990, "department": <another AF>})
    """

    ...


class RF[Key](DictionaryAttributeFunction[Key, TF]):
    """A relation function: maps keys (e.g. surrogate IDs) to TFs.
    Analogous to a table/relation in the relational model.
    Example: RF({1: TF({"name": "Alice", ...}), 2: TF({"name": "Bob", ...})})
    """

    ...


class DBF[Key](DictionaryAttributeFunction[Key, RF]):
    """A database function: maps relation names to RFs.
    Analogous to a database/schema in the relational model.
    Example: DBF({"users": RF({...}), "departments": RF({...})})
    """

    ...


class SDBF[Key](DictionaryAttributeFunction[Key, DBF]):
    """A set-of-databases function: maps database names to DBFs.
    Has no direct analogue in the relational model — enables cross-database queries
    that are not possible (or at least very awkward) in SQL.
    """

    ...


class RSF[Value](DictionaryAttributeFunction[CompositeForeignObject, Value]):
    """A relationship function: models N:M relationships between AFs.
    Uses CompositeForeignObject as keys to represent multi-way associations.
    Each key is a composite of references to the participating AFs,
    and the value holds the relationship's own attributes (e.g. a date).

    Example: meetings[CompositeForeignObject(user1, customer1)] = TF({"date": "2025-01-01"})
    """

    def related_values(
        self,
        match_index: int,
        subkey: AttributeFunction,
        return_index: int,
    ) -> Iterable[AttributeFunction]:
        """Get all related AFs at one subkey position that are paired with a specific AF at another position.
        @param match_index: Which position in the composite key to match against (0-based).
        @param subkey: The AF to match against at position match_index.
        @param return_index: Which position in the composite key to return (0-based).
        @return: An iterable of AFs from the matched composite keys at position return_index.

        Example: Given meetings[CompositeForeignObject(user, customer)] = ...,
                 meetings.related_values(0, user1, 1) returns all customers that have a meeting with user1.
        """

        return map(
            # extract the related subkey value at the return index from the composite key:
            lambda item: item.key.subkey(return_index),
            filter(
                # keep only items where the composite key matches the given subkey at the match index:
                lambda item: item.key.subkey(match_index) == subkey,
                self,
            ),
        )


class Tensor[Value](DictionaryAttributeFunction[CompositeForeignObject, Value]):
    """A tensor: a multi-dimensional AF with composite keys representing coordinates.
    Supports element-wise arithmetic (+, -, *) and is parameterized by its dimensions.

    Note: dimensions are stored via __setattr__ which places them in the data dict alongside
    actual tensor entries. This means keys() includes "dimensions" — a known limitation.
    """

    def __init__(self, dimensions: list[int]):
        """Initialize the Tensor with the given dimensions.
        @param dimensions: Shape of the tensor, e.g. [3, 4] for a 3x4 matrix.
        """
        super().__init__()
        assert len(dimensions) > 0, "Tensor must have at least one dimension."
        self.dimensions = dimensions

    def rank(self) -> int:
        """Get the rank (number of dimensions) of this tensor.
        A vector has rank 1, a matrix rank 2, etc.
        """
        return len(self.dimensions)

    def __add__(self, other: "Tensor") -> "Tensor":
        """Element-wise addition. Returns a new Tensor with the summed values."""
        assert (
            self.dimensions == other.dimensions
        ), "Cannot add tensors with different dimensions."
        result = Tensor(self.dimensions)
        for key in self.keys():
            result[key] = self[key] + other[key]
        return result

    def __sub__(self, other: "Tensor") -> "Tensor":
        """Element-wise subtraction. Returns a new Tensor with the differences."""
        assert (
            self.dimensions == other.dimensions
        ), "Cannot subtract tensors with different dimensions."
        result = Tensor(self.dimensions)
        for key in self.keys():
            result[key] = self[key] - other[key]
        return result

    def __mul__(self, other: "Tensor") -> "Tensor":
        """Element-wise multiplication (Hadamard product). Returns a new Tensor."""
        assert (
            self.dimensions == other.dimensions
        ), "Cannot multiply tensors with different dimensions."
        result = Tensor(self.dimensions)
        for key in self.keys():
            result[key] = self[key] * other[key]
        return result

    def __matmul__(self, other: "Tensor") -> "Tensor":
        """Matrix multiplication (not yet implemented)."""

        raise NotImplementedError
