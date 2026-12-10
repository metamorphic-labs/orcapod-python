"""Constant: a provisional source of one row that gives a function pod constant values.

ITL-2213; the design is ``docs/dev/specs/itl-2213-constant-source.md``.
"""

from __future__ import annotations

import math
import threading
import weakref
from collections.abc import Mapping
from typing import Any, ClassVar

from orcapod import contexts
from orcapod.core.constant_values import (
    ConstantValue,
    checked_constant_value,
    exact_saved_constant_value,
    saved_form,
)
from orcapod.core.sources.base import RootSource
from orcapod.core.sources.stream_builder import (
    SourceStreamBuilder,
    require_source_column_names,
)
from orcapod.utils import arrow_utils, schema_utils

from orcapod.semantic_types._schema_conversion import arrow_table_for_rows

_SharingKey = tuple[type, str, str | None, tuple[tuple[str, str, ConstantValue], ...]]
"""Data context key, given name (or ``None``) and the values with their type tokens."""


def _checked_values(
    mapping: Mapping[str, Any] | None, values: Mapping[str, Any]
) -> tuple[tuple[str, ConstantValue], ...]:
    """Check a ``Constant``'s values and return them in name order.

    Args:
        mapping: The values given as one mapping, or ``None``.
        values: The values given as keywords.

    Returns:
        The ``(name, value)`` pairs, in name order.

    Raises:
        TypeError: When both a mapping and keywords are given, the positional
            argument is not a mapping, a name is not a string, or a value's type is
            not accepted.
        ValueError: When no value is given, a name is empty, an ``int`` is outside
            the ``int64`` range, or a ``float`` is NaN, infinite or ``-0.0``.
        ReservedColumnNameError: When a name is reserved (the ``_`` prefix).
        InputValidationError: When a name holds the ``::`` separator.
    """
    if mapping is not None and values:
        raise TypeError(
            "Constant: give the values either as one mapping or as keywords, not "
            "both; the mapping form is for names a keyword cannot spell (such as "
            "'source_id')"
        )
    if mapping is not None and not isinstance(mapping, Mapping):
        raise TypeError(
            "Constant: the positional argument must be a mapping of column names to "
            f"values, got {type(mapping).__name__!r}"
        )
    given: Mapping[str, Any] = values if mapping is None else mapping
    if not given:
        raise ValueError("Constant: no value given")
    names = list(given)
    not_strings = [n for n in names if not isinstance(n, str)]
    if not_strings:
        raise TypeError(f"Constant: column names must be strings, got {not_strings!r}")
    if "" in given:
        raise ValueError("Constant: a column name must not be empty")
    require_source_column_names(names)
    schema_utils.require_names_without_separator(names)
    checked: list[tuple[str, ConstantValue]] = []
    for name in sorted(names):
        value = given[name]
        try:
            value = checked_constant_value(value)
        except TypeError as error:
            raise TypeError(
                f"Constant: value {name!r}: {error}; a Constant value must be a bool, "
                "int, float, str or bytes"
            ) from None
        except ValueError as error:
            rule = "; a Constant value must be finite" if type(value) is float else ""
            raise ValueError(f"Constant: value {name!r}: {error}{rule}") from None
        if type(value) is float and value == 0.0 and math.copysign(1.0, value) < 0:
            raise ValueError(
                f"Constant: value {name!r}: -0.0 is not accepted: Orcapod hashes it "
                "as 0.0, so it would have the source id and hashes of 0.0 while "
                "storing other bits; write 0.0"
            )
        checked.append((name, value))
    return tuple(checked)


def _immutable(attribute: str) -> TypeError:
    """The error for setting ``attribute`` on a Constant."""
    return TypeError(
        f"Constant: cannot set {attribute!r}: a Constant is shared by every equal "
        "construction and cannot be changed; build another Constant instead"
    )


class Constant(RootSource):
    """A source of one row holding constant values, to give a function pod a value.

    ``pod(images, Constant(threshold=0.5, mode="fast"))``: the source has one row, no
    tag column and one data column per value, so the pod's automatic join with
    ``images`` is a cross product and every row receives the values. The value enters
    each row's data hash, so stored results stay correct when it changes.

    Values are given as keywords or as one mapping, never both; the mapping form is for
    a name a keyword cannot spell (``Constant({"source_id": "abc"})``). The keyword
    ``source_id`` is always the source's name. A value's exact type is its column's
    type: ``bool``, ``int`` (Arrow ``int64``), ``float`` (``double``, finite, not
    ``-0.0``), ``str`` (``large_string``) or ``bytes`` (``large_binary``); every column
    is non-nullable. The columns are in name order, whatever order the values are given
    in, so the keyword order changes no hash and no source id. The row's record id is
    its position, ``row_0``.

    The default name is the hash of the one-row table (``constant_v1:arrow_v1:<hex>``),
    so the values enter the default source id; a given ``source_id`` is the name, and
    the source is a job slot of that name, which ``bind`` can give another value.

    Equal ``Constant`` s (the same values with the same types, and the same given name
    or none) are one object while one is alive, so one value written twice in one job
    is one source. The objects are kept in a weak map: one nothing refers to any more
    is not kept alive.

    Provisional (ITL-2213): its identity is not frozen with data context v1, and
    building one issues ``ProvisionalHashWarning`` once per process.

    Args:
        mapping: The values as one mapping of column names to values (positional only).
        source_id: The source's name.
        **values: The values, by column name.

    Raises:
        TypeError: When both a mapping and keywords are given, a name is not a string
            or a value's type is not accepted.
        ValueError: When no value is given, a name is empty or a value is out of range
            (an ``int`` outside ``int64``; a NaN, infinite or ``-0.0`` float).
        ReservedColumnNameError: When a name starts with ``_``.
        InputValidationError: When a name holds ``::``.
    """

    PROVISIONAL: ClassVar[bool] = True
    # The config type key; also the kind in the kind part of the source id.
    SOURCE_KIND: ClassVar[str] = "constant"
    # The version of this kind's implementation, in the kind part (ITL-1425).
    SOURCE_VERSION: ClassVar[int] = 1
    TABLE_IS_ROWS: ClassVar[bool] = True

    _shared: ClassVar[weakref.WeakValueDictionary[_SharingKey, Constant]] = (
        weakref.WeakValueDictionary()
    )
    _shared_lock: ClassVar[threading.RLock] = threading.RLock()

    def __new__(
        cls,
        mapping: Mapping[str, Any] | None = None,
        /,
        *,
        source_id: str | None = None,
        **values: Any,
    ) -> Constant:
        checked = _checked_values(mapping, values)
        key: _SharingKey = (
            cls,
            contexts.get_default_context_key(),
            source_id,
            tuple((name, type(value).__name__, value) for name, value in checked),
        )
        # The lock guards only the map: nothing under it calls the provisional-warning
        # helper or any other code that can run application code (a warning handler),
        # which could build a Constant on another thread while holding the helper's
        # own lock, the opposite order. The source is built outside the lock and
        # published under it; the first one published is the one object for the key.
        with cls._shared_lock:
            existing = cls._shared.get(key)
        if existing is None:
            # Building warns (once per process) and can run a warning handler, which
            # can build an equal Constant on this thread or another: whichever is
            # published first is the one object, and this one is dropped.
            source = super().__new__(cls)
            source._build(checked, source_id)  # pyright: ignore[reportPrivateUsage]  # its own construction
            with cls._shared_lock:
                existing = cls._shared.get(key)
                if existing is None:
                    cls._shared[key] = source
                    return source
        # A use, as a construction is: recorded every time; the warning stays once per
        # process. Recorded outside the lock, for the same reason.
        existing._note_provisional_identity_use()  # pyright: ignore[reportPrivateUsage]  # its own construction
        return existing

    def __copy__(self) -> Constant:
        """Return this Constant itself: it is immutable and shared."""
        return self

    def __deepcopy__(self, memo: dict[int, Any]) -> Constant:
        """Return this Constant itself: it is immutable and shared."""
        return self

    @property
    def label(self) -> str:
        """The label: the class name, ``Constant``; a Constant cannot be relabelled."""
        return super().label

    @label.setter
    def label(self, label: str | None) -> None:
        raise _immutable("label")

    @property
    def data_context(self) -> contexts.DataContext:
        """The data context the Constant was built in; it cannot be changed."""
        return self._data_context

    @data_context.setter
    def data_context(self, context: str | contexts.DataContext | None) -> None:
        raise _immutable("data_context")

    def __init__(  # pyright: ignore[reportMissingSuperCall]  # built once, in __new__
        self,
        mapping: Mapping[str, Any] | None = None,
        /,
        *,
        source_id: str | None = None,
        **values: Any,
    ) -> None:
        # Built once, in __new__: a second equal Constant returns the built object,
        # which Python passes to __init__ again; nothing is rebuilt or re-checked.
        pass

    def _build(
        self, checked: tuple[tuple[str, ConstantValue], ...], source_id: str | None
    ) -> None:
        """Build the source's one-row stream from its checked values.

        Args:
            checked: The values in name order, checked.
            source_id: The given name, or ``None`` for the default.
        """
        super().__init__(source_id=source_id)
        self._values: dict[str, ConstantValue] = dict(checked)
        table = arrow_table_for_rows(
            self.data_context.type_converter,
            [dict(checked)],
            python_schema={name: type(value) for name, value in checked},
        )
        # One value per column, never null: every column is non-nullable.
        table = table.cast(arrow_utils.infer_schema_nullable(table))
        self._key_columns: tuple[str, ...] = ()
        result = SourceStreamBuilder(self.data_context).build(
            table,
            tag_columns=(),
            data_tags=(),
            source_name=self._source_name,
            kind_part=self.kind_part(),
            record_id_columns=(),
        )
        self._stream = result.stream
        self._tag_columns: tuple[str, ...] = ()
        self._tag_only_columns: tuple[str, ...] = ()
        if self._source_name is None:
            self._source_name = result.source_name

    @property
    def values(self) -> Mapping[str, ConstantValue]:
        """The values, column names mapped to values, in name order; a copy."""
        return dict(self._values)

    def to_config(self, db_registry: Any = None) -> dict[str, Any]:
        """Serialize this Constant: its values, name and identity fields.

        Each value is saved with its type token; a ``bytes`` value as hex text.

        Returns:
            The saved config.
        """
        return {
            "source_type": self.SOURCE_KIND,
            "values": [
                {"name": name, "type": type(value).__name__, "value": saved_form(value)}
                for name, value in self._values.items()
            ],
            **self._source_id_config(),
            **self._identity_config(),
        }

    @classmethod
    def from_config(cls, config: dict[str, Any], db_registry: Any = None) -> Constant:
        """Rebuild a Constant from a saved config, as the live object when one exists.

        A given name is passed back as ``source_id``. A saved default name is not: the
        default is computed again from the values, so a loaded default-named Constant
        is the live object with those values, and it must equal the saved name.

        Args:
            config: Dict as returned by ``to_config()``.
            db_registry: Unused; every source accepts it.

        Returns:
            The Constant.

        Raises:
            ValueError: When a saved value names an unknown type, or the default name
                computed again differs from the saved one.
            TypeError: When a saved value is not exactly of the form its type token
                names (never converted).
        """
        cls.require_saved_name_fields(config)
        values: dict[str, ConstantValue] = {}
        for entry in config["values"]:
            try:
                values[entry["name"]] = exact_saved_constant_value(
                    entry["type"], entry["value"]
                )
            except (TypeError, ValueError) as error:
                raise type(error)(
                    f"Constant: saved value {entry['name']!r}: {error}"
                ) from None
        name = cls.saved_source_name(config)
        if config.get("source_name_given", True):
            return cls(values, source_id=name)
        source = cls(values)
        if name is not None and source.source_name != name:
            raise ValueError(
                f"the saved Constant's default name {name!r} differs from the name "
                f"its values give, {source.source_name!r}"
            )
        return source
