"""A source refuses a stored dict that repeats a key (ITL-907).

A ``dict[K, V]`` column is stored as a bare list of key/value structs, as recognized by
the type converter's ``dict_entry_fields``. A table built outside Orcapod can hold a
cell with one key twice; read as a Python ``dict`` it would lose an entry. Source
streams scan only columns whose types contain a dict, including dicts nested
inside other values.

The scan compares scalar keys with matching Arrow and Python equality in Polars.
Other keys are decoded with the same converter used to read the dict, so distinct
stored values that read as one key are caught as well.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Any, cast

import numpy as np
import polars as pl
import pyarrow as pa
import pyarrow.compute as pc

from orcapod.core.operators import arrow_keys
from orcapod.errors import RepeatedDictKeyError
from orcapod.protocols.semantic_types_protocols import DictStorageConverterProtocol
from orcapod.semantic_types.universal_converter import UniversalTypeConverter

if TYPE_CHECKING:
    from orcapod.protocols.semantic_types_protocols import TypeConverterProtocol


def holds_dict_type(arrow_type: pa.DataType, converter: TypeConverterProtocol) -> bool:
    """Return whether a column's type is, or holds at any depth, a dict type.

    Decided from the type alone, following the declared children of native containers
    and user classes.

    Args:
        arrow_type: The Arrow type of a column, or of a part of one.
        converter: The type converter, which defines the dict type.

    Returns:
        True when a value of the type can hold a dict.
    """
    if _dict_entry_fields(arrow_type, converter) is not None:
        return True
    return any(
        holds_dict_type(field.type, converter)
        for field in _storage_fields(arrow_type, converter)
    )


def _dict_entry_fields(
    arrow_type: pa.DataType, converter: TypeConverterProtocol
) -> tuple[pa.Field[Any], pa.Field[Any]] | None:
    """Identify a bare Arrow dict using the converter's storage rules, if supplied."""
    if not arrow_keys.is_list_kind(arrow_type):
        return None
    if isinstance(converter, DictStorageConverterProtocol):
        return converter.dict_entry_fields(arrow_type)
    return UniversalTypeConverter.dict_entry_fields(arrow_type)


def _storage_fields(
    arrow_type: pa.DataType, converter: TypeConverterProtocol
) -> tuple[pa.Field[Any], ...]:
    """Return the fields read individually, preserving nested logical types."""
    if isinstance(arrow_type, pa.BaseExtensionType):
        if isinstance(converter, DictStorageConverterProtocol):
            return converter.logical_storage_fields(arrow_type)
        return ()
    if arrow_keys.is_list_kind(arrow_type):
        lists = cast("pa.LargeListType[Any]", arrow_type)
        return (lists.value_field,)
    if pa.types.is_struct(arrow_type):
        return tuple(cast("pa.StructType", arrow_type))
    return ()


def refuse_repeated_dict_keys(
    column: pa.ChunkedArray[Any], converter: TypeConverterProtocol
) -> None:
    """Refuse a column in which one cell's dict holds a key more than once.

    Called only for a column whose type ``holds_dict_type``. The caller knows the
    column's name and adds it (``RepeatedDictKeyError.in_column``).

    Args:
        column: The column, as the source was given it.
        converter: The type converter, which defines the dict type.

    Raises:
        RepeatedDictKeyError: If a dict, at any depth, repeats a key. It holds the key.
    """
    for chunk in column.chunks:
        _scan(chunk, column.type, converter)


def _scan(
    array: pa.Array[Any], arrow_type: pa.DataType, converter: TypeConverterProtocol
) -> None:
    """Check every dict in ``array``, at every depth, for a repeated key."""
    if len(array) == 0:
        return
    if _dict_entry_fields(arrow_type, converter) is not None:
        _check_dicts(cast("pa.LargeListArray[Any]", array), converter)
        return
    fields = _storage_fields(arrow_type, converter)
    if not any(holds_dict_type(field.type, converter) for field in fields):
        return
    if isinstance(array, pa.ExtensionArray):
        array = array.storage
    if arrow_keys.is_list_kind(array.type):
        # ``flatten`` leaves out what a null list or a slice does not hold.
        _scan(
            cast("pa.LargeListArray[Any]", array).flatten(), fields[0].type, converter
        )
        return
    # A struct: each child with the struct's own nulls, so a null struct holds nothing.
    for child, field in zip(
        cast("pa.StructArray", array).flatten(), fields, strict=True
    ):
        _scan(child, field.type, converter)


def _check_dicts(
    dicts: pa.LargeListArray[Any], converter: TypeConverterProtocol
) -> None:
    """Check one array of dicts: each cell's keys, then the dicts its entries hold."""
    fields = _dict_entry_fields(dicts.type, converter)
    assert fields is not None
    key_field, value_field = fields
    entries = cast("pa.StructArray", dicts.flatten())
    cells = _parent_indices(dicts)
    # A null entry is no key/value pair (the read refuses it on its own terms).
    if entries.null_count:
        valid = entries.is_valid()
        entries = cast("pa.StructArray", entries.filter(valid))
        cells = cells.filter(valid)
    flat = dict(zip((f.name for f in entries.type), entries.flatten(), strict=True))
    keys = flat[key_field.name]
    if len(keys) > 1:
        to_python = converter.get_arrow_to_python_converter(key_field.type)
        if _stored_equality_is_python_equality(key_field.type):
            found = _first_repeat(cells, keys)
            if found is not None:
                raise RepeatedDictKeyError(to_python(keys[found].as_py()))
        else:
            _refuse_repeat_in_python(cells, keys, to_python)
    _scan(keys, key_field.type, converter)
    _scan(flat[value_field.name], value_field.type, converter)


def _stored_equality_is_python_equality(key_type: pa.DataType) -> bool:
    """Return whether two stored keys are equal exactly when their Python values are.

    True only for the scalar types whose value reads back exactly, with ``0.0`` equal
    to ``-0.0`` and a NaN equal to nothing (``_first_repeat`` applies both). False for
    everything Python compares another way than its storage: a logical type (the
    class's own equality), a struct or a list (a tuple, an unhashable value, an empty
    value for a null), a ``date64`` (one ``date`` per day), a ``time64[ns]`` and every
    other nanosecond type (read to the microsecond), a timestamp in a zone other than
    UTC (two instants of one wall-clock time compare equal), a decimal of negative
    scale or of a width Polars may not read. Those are compared in Python.

    Args:
        key_type: The Arrow type of a dict's keys.

    Returns:
        True when the repeats can be found on the stored values.
    """
    types = pa.types
    if isinstance(key_type, pa.BaseExtensionType):
        return False
    if (
        types.is_integer(key_type)
        or types.is_boolean(key_type)
        or types.is_floating(key_type)
        or types.is_string(key_type)
        or types.is_large_string(key_type)
        or types.is_string_view(key_type)
        or types.is_binary(key_type)
        or types.is_large_binary(key_type)
        or types.is_binary_view(key_type)
        or types.is_fixed_size_binary(key_type)
        or types.is_date32(key_type)
        or types.is_time32(key_type)
    ):
        return True
    if types.is_decimal128(key_type) or types.is_decimal256(key_type):
        return 0 <= cast(int, key_type.scale) <= cast(int, key_type.precision)
    if types.is_time64(key_type) or types.is_duration(key_type):
        return key_type.unit != "ns"
    if types.is_timestamp(key_type):
        return key_type.unit != "ns" and key_type.tz in (None, "UTC")
    return False


def _parent_indices(lists: pa.Array[Any]) -> pa.Array[Any]:
    """Return, for each element ``lists.flatten()`` gives, the row of ``lists`` it is in."""
    if pa.types.is_fixed_size_list(lists.type):
        size = cast(int, lists.type.list_size)
        rows = np.repeat(np.arange(len(lists), dtype=np.int64), size)
        if lists.null_count:
            rows = rows[
                np.repeat(lists.is_valid().to_numpy(zero_copy_only=False), size)
            ]
        return pa.array(rows, pa.int64())
    counted = pc.list_value_length(lists)
    lengths = counted.fill_null(0).to_numpy(zero_copy_only=False)
    return pa.array(
        np.repeat(np.arange(len(lists), dtype=np.int64), lengths), pa.int64()
    )


def _first_repeat(cells: pa.Array[Any], keys: pa.Array[Any]) -> int | None:
    """Return the position of a key its cell holds more than once, or ``None``.

    For a key type whose stored equality is Python's
    (``_stored_equality_is_python_equality``).

    Args:
        cells: For each key, the cell (row of the dict array) it is in.
        keys: The keys of every cell, in cell order.

    Returns:
        The position in ``keys`` of the first key that repeats an earlier key of its
        cell, or ``None`` when no cell repeats a key.
    """
    # A NaN equals nothing in Python, so a NaN key is never a repeat; Polars would
    # match two NaN. Such keys are left out before Polars compares.
    positions = np.arange(len(keys), dtype=np.int64)
    if pa.types.is_floating(keys.type):
        floats = keys.cast(pa.float32()) if pa.types.is_float16(keys.type) else keys
        nan = cast("pa.BooleanArray", pc.is_nan(floats).fill_null(False))
        if pc.any(nan).as_py():
            kept = pc.invert(nan)
            positions = positions[kept.to_numpy(zero_copy_only=False)]
            cells, keys = cells.filter(kept), keys.filter(kept)
            if len(keys) < 2:
                return None
    frame = cast(
        "pl.DataFrame",
        pl.from_arrow(
            pa.Table.from_arrays(
                [cells, arrow_keys.polars_ready(keys)], names=["cell", "key"]
            )
        ),
    )
    # The first key that an earlier key of its cell equals: the one the read raises on.
    first = frame.select(pl.struct("cell", "key").is_first_distinct().alias("first"))[
        "first"
    ].to_numpy()
    hits = np.flatnonzero(~first)
    return int(positions[hits[0]]) if len(hits) else None


def _refuse_repeat_in_python(
    cells: pa.Array[Any], keys: pa.Array[Any], to_python: Callable[[Any], Any]
) -> None:
    """Refuse a cell that repeats a key, comparing the keys as the read does.

    Each key is converted as the read converts it and looked up in its cell's keys
    with Python's own equality, so a repeat is exactly a key the ``dict`` would lose.
    A cell whose read fails on a key for another reason (a key Python cannot hash, a
    null the conversion cannot read) is no repeat: the read raises that error itself,
    at that key, so the rest of the cell is not compared.

    Args:
        cells: For each key, the cell (row of the dict array) it is in.
        keys: The stored keys of every cell, in cell order.
        to_python: The converter's conversion of one stored key.

    Raises:
        RepeatedDictKeyError: If a cell repeats a key. It holds the key.
    """
    held: dict[Any, Any] = {}
    current: Any = None
    failed = False
    for position, cell in enumerate(cells.to_pylist()):
        if cell != current:
            current, held, failed = cell, {}, False
        if failed:
            continue
        try:
            key = to_python(keys[position].as_py())
            repeated = key in held
            if not repeated:
                held[key] = None
        except Exception:  # noqa: BLE001  # whatever the read raises on this key
            failed = True
            continue
        if repeated:
            raise RepeatedDictKeyError(key)
