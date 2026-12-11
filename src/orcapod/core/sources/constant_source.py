"""Constant: a provisional source of one row that gives a function pod constant values.

ITL-2213; the design is ``docs/dev/specs/itl-2213-constant-source.md``.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, ClassVar

from orcapod.core.constant_values import (
    ConstantValue,
    checked_constant_value,
    exact_saved_constant_value,
    saved_form,
)
from orcapod.core.sources.base import RootSource
from orcapod.core.sources.source_ids import require_source_name
from orcapod.core.sources.stream_builder import (
    RECORD_ID_POLICY_ROW_VALUES,
    SourceStreamBuilder,
    require_source_column_names,
)
from orcapod.utils import arrow_utils, schema_utils

from orcapod.semantic_types._schema_conversion import arrow_table_for_rows


def _checked_name(name: object) -> str:
    """Check a ``Constant``'s name: a non-empty ``str`` that is a valid source name.

    Raises:
        TypeError: When the name is not a string.
        ValueError: When the name is not a valid source name.
    """
    if not isinstance(name, str):
        raise TypeError(
            "Constant: the first argument is the source's name, a str, got "
            f"{type(name).__name__!r}; write Constant('<name>', threshold=0.5)"
        )
    return require_source_name(name)


def _checked_values(
    mapping: Mapping[str, Any] | None, values: Mapping[str, Any]
) -> tuple[tuple[str, ConstantValue], ...]:
    """Check a ``Constant``'s values and return them in name order.

    Args:
        mapping: The values given as one mapping, or ``None``.
        values: The values given as keywords.

    Returns:
        The ``(name, value)`` pairs, in name order, as given.

    Raises:
        TypeError: When both a mapping and keywords are given, the positional
            argument is not a mapping, a name is not a string, or a value's type is
            not accepted.
        ValueError: When no value is given, a name is empty, or an ``int`` is
            outside the ``int64`` range.
        ReservedColumnNameError: When a name is reserved (the ``_`` prefix).
        InputValidationError: When a name holds the ``::`` separator.
    """
    if mapping is not None and values:
        raise TypeError(
            "Constant: give the values either as one mapping or as keywords, not "
            "both; the mapping form is for names a keyword cannot spell"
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
            value = checked_constant_value(value, allow_non_finite=True)
        except TypeError as error:
            raise TypeError(
                f"Constant: value {name!r}: {error}; a Constant value must be a bool, "
                "int, float, str or bytes"
            ) from None
        except ValueError as error:
            raise ValueError(f"Constant: value {name!r}: {error}") from None
        checked.append((name, value))
    return tuple(checked)


class Constant(RootSource):
    """A named source of one row holding constant values, to give a pod a value.

    ``pod(images, Constant("params", threshold=0.5, mode="fast"))``: the source has one
    row, no tag column and one data column per value, so the pod's automatic join with
    ``images`` is a cross product and every row receives the values.

    The name is required, the first positional argument: the source id is
    ``constant_v1:<name>`` and the job slot is the name, so ``bind`` can give the slot
    another value. Values are given as keywords or as one mapping, never both; every
    keyword is a value (the mapping form is for a name a keyword cannot spell). A
    value's exact type is its column's type: ``bool``, ``int`` (Arrow ``int64``),
    ``float`` (``double``; ``-0.0``, NaN and infinities included, stored as given),
    ``str`` (``large_string``) or ``bytes`` (``large_binary``); every column is
    non-nullable. The columns are in name order, whatever order the values are given
    in.

    The row's record id is derived from the labelled hash of its values
    (``arrow_v1:<hex>`` over names, Arrow types and values), so ``True``, ``1`` and
    ``1.0`` give three record ids and another value gives other entries downstream;
    ``-0.0`` and ``0.0``, and NaNs of any payload, give one record id. The content hash
    is an address: the source id, the schema and the record-id policy, not the value.

    Build a Constant once and reuse the object: two Constants built separately with one
    name are two source objects for one source, which a job refuses
    (``InconsistentSourceError``), even when their values are equal.

    Provisional (ITL-2213): its identity is not frozen with data context v1, and
    building one issues ``ProvisionalHashWarning`` once per process.

    Args:
        name: The source's name (positional only).
        mapping: The values as one mapping of column names to values (positional only).
        **values: The values, by column name.

    Raises:
        TypeError: When the name is not a string, both a mapping and keywords are
            given, a column name is not a string or a value's type is not accepted.
        ValueError: When the name is not a valid source name, no value is given, a
            column name is empty or an ``int`` is outside ``int64``.
        ReservedColumnNameError: When a column name starts with ``_``.
        InputValidationError: When a column name holds ``::``.
    """

    PROVISIONAL: ClassVar[bool] = True
    # The config type key; also the kind in the kind part of the source id.
    SOURCE_KIND: ClassVar[str] = "constant"
    # The version of this kind's implementation, in the kind part (ITL-1425).
    SOURCE_VERSION: ClassVar[int] = 1
    TABLE_IS_ROWS: ClassVar[bool] = True

    def __init__(
        self,
        name: str,
        mapping: Mapping[str, Any] | None = None,
        /,
        **values: Any,
    ) -> None:
        name = _checked_name(name)
        checked = _checked_values(mapping, values)
        super().__init__(source_id=name)
        self._values: dict[str, ConstantValue] = dict(checked)
        table = arrow_table_for_rows(
            self.data_context.type_converter,
            [dict(checked)],
            python_schema={column: type(value) for column, value in checked},
        )
        # One value per column, never null: every column is non-nullable.
        table = table.cast(arrow_utils.infer_schema_nullable(table))
        self._key_columns: tuple[str, ...] = ()
        result = SourceStreamBuilder(self.data_context).build(
            table,
            tag_columns=(),
            data_tags=(),
            source_name=name,
            kind_part=self.kind_part(),
            record_id_columns=(),
            record_ids_from_values=True,
        )
        self._stream = result.stream
        self._tag_columns: tuple[str, ...] = ()
        self._tag_only_columns: tuple[str, ...] = ()

    def identity_structure(self) -> Any:
        """Return what the content hash is built from: an address, not the value.

        The root source rule (the source id, the Arrow schema identity and the key
        columns ``()``), then the record-id policy marker: the record ids are derived
        from the row's values (``RECORD_ID_POLICY_ROW_VALUES``), so a cache kept under
        the content hash never holds rows named by another policy.

        Returns:
            The identity structure.
        """
        return (
            *super().identity_structure(),
            ("record_id_policy", RECORD_ID_POLICY_ROW_VALUES),
        )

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
        """Rebuild a Constant from a saved config, through the constructor.

        The config holds the name and the values; the Constant is built again with
        them.

        Args:
            config: Dict as returned by ``to_config()``.
            db_registry: Unused; every source accepts it.

        Returns:
            The Constant.

        Raises:
            ValueError: When the config holds no name, or a saved value names an
                unknown type.
            TypeError: When a saved value is not exactly of the form its type token
                names (never converted).
        """
        name = cls.saved_source_name(config)
        if name is None:
            raise ValueError("Constant: the saved config holds no source name")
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
        return cls(name, values)
