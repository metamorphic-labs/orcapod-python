"""Arrow ordering and validation for sets of logical values."""

from __future__ import annotations

import types
import typing
from collections.abc import Callable
from dataclasses import dataclass
from itertools import pairwise
from typing import TYPE_CHECKING, Any, cast, get_args, get_origin

import polars as pl
import pyarrow as pa
import pyarrow.compute as pc

from orcapod.errors import LogicalSetCanonicalOrderError

if TYPE_CHECKING:
    from orcapod.logical_types.protocols import TypeConverterProtocol

    _ListArray = (
        pa.ListArray[Any]
        | pa.LargeListArray[Any]
        | pa.FixedSizeListArray[Any]
        | pa.ListViewArray[Any]
        | pa.LargeListViewArray[Any]
    )

_StorageNormalizer = Callable[["pa.Array[Any]"], "pa.Array[Any]"]

_LIST_ARRAY_TYPES = (
    pa.ListArray,
    pa.LargeListArray,
    pa.FixedSizeListArray,
    pa.ListViewArray,
    pa.LargeListViewArray,
)


def _ordinal_column(keys: list[Any]) -> pa.Array[Any]:
    """Represent each distinct non-null Python comparison key by its sorted rank."""
    ranks = {key: i for i, key in enumerate(sorted(set(keys) - {None}))}
    return pa.array([ranks.get(key) for key in keys], type=pa.int64())


def _flatten_list(array: "_ListArray") -> pa.Array[Any]:
    """Flatten valid list slots, including fixed-size lists with null children."""
    if isinstance(array, pa.FixedSizeListArray) and pa.types.is_null(
        array.type.value_type
    ):
        # Arrow's flatten kernel can abort on null slots with a null child type.
        return pa.nulls((len(array) - array.null_count) * array.type.list_size)
    return array.flatten()


def _list_sort_column(
    array: pa.ListArray[Any]
    | pa.LargeListArray[Any]
    | pa.FixedSizeListArray[Any]
    | pa.ListViewArray[Any]
    | pa.LargeListViewArray[Any],
) -> pa.Array[Any]:
    """Use one lexicographic key per stored list, comparing only its own children."""
    children = _sort_columns(_flatten_list(array))
    # Polars ranks lists of native scalar keys. Use Arrow dense ranks for
    # child types whose representation Polars cannot rank inside a list.
    children = [
        child
        if (
            pa.types.is_integer(child.type)
            or pa.types.is_floating(child.type)
            or pa.types.is_boolean(child.type)
            or pa.types.is_string(child.type)
            or pa.types.is_large_string(child.type)
            or pa.types.is_binary(child.type)
            or pa.types.is_large_binary(child.type)
        )
        else pc.rank(child, tiebreaker="dense", null_placement="at_start")
        for child in children
    ]
    if len(children) == 1:
        child = children[0]
    else:
        # A list of struct-key ranks preserves the original lexicographic
        # order. Rank the columns before putting them inside a list.
        child = (
            pl.DataFrame(pa.table({str(i): col for i, col in enumerate(children)}))
            .to_struct()
            .rank("dense")
            .to_arrow()
        )
    if isinstance(array, pa.LargeListArray) and not array.null_count:
        offsets = array.offsets
        if array.offset or offsets[0].as_py() != 0:
            offsets = pc.subtract(offsets, offsets[0])
        if (
            len(children) == 1
            and pa.types.is_integer(child.type)
            and not child.null_count
        ):
            # Rank short, fixed-width keys as scalar fields instead of lists.
            width, remainder = divmod(len(child), len(array))
            if 1 < width <= 4 and not remainder:
                lengths_match = pc.equal(pc.list_value_length(array), pa.scalar(width))
                if pc.all(lengths_match).as_py():
                    items = child.to_numpy().reshape(-1, width)
                    return (
                        pl.DataFrame({f"item_{i}": items[:, i] for i in range(width)})
                        .to_struct()
                        .rank("dense")
                        .to_arrow()
                    )
        return (
            pl.Series(pa.LargeListArray.from_arrays(offsets, child))
            .rank("dense")
            .to_arrow()
        )

    # Rebuild offsets over the flattened children, which omit null parent lists.
    offsets = pc.cumulative_sum(
        pa.concat_arrays(
            [
                pa.array([0], type=pa.int64()),
                pc.list_value_length(array).cast(pa.int64()).fill_null(0),
            ]
        )
    )
    lists = pa.LargeListArray.from_arrays(
        cast(pa.Int64Array, offsets), child, mask=pc.is_null(array)
    )
    return pl.Series(lists).rank("dense").to_arrow()


def _sort_columns(array: pa.Array[Any]) -> list[pa.Array[Any]]:
    """Flatten struct comparison keys in field order, preserving parent nulls."""
    if array.null_count == len(array):
        # Arrow has no equality kernel for the null type. A constant key gives
        # the same ties and also covers unsupported storage whose values are null.
        return [pc.is_valid(array)]
    if isinstance(array, pa.StructArray):
        # flatten() masks the children where a struct is null. The validity key
        # distinguishes a null struct from a present struct with all null fields.
        columns: list[pa.Array[Any]] = (
            [pc.is_valid(array)]
            if array.null_count or not array.type.num_fields
            else []
        )
        for child in array.flatten():
            columns.extend(_sort_columns(child))
        return columns
    if isinstance(array, pa.MapArray):
        # Map storage is a list of non-null entry structs. View it as a list so
        # the same comparison kernels can process the stored entries.
        array = array.view(pa.list_(array.type.field(0)))
    if isinstance(array, _LIST_ARRAY_TYPES):
        return [_list_sort_column(array)]
    if isinstance(array, pa.ExtensionArray):
        return _sort_columns(array.storage)
    if isinstance(array, pa.DictionaryArray):
        return _sort_columns(array.dictionary_decode())

    kind = array.type
    if pa.types.is_float16(kind):
        array = array.cast(pa.float32())
    if pa.types.is_floating(kind):
        if pc.any(pc.is_nan(array)).as_py():
            raise LogicalSetCanonicalOrderError(
                "a NaN key or set element has no canonical order"
            )
        return [array]
    if pa.types.is_string_view(kind):
        return [array.cast(pa.large_string())]
    if pa.types.is_binary_view(kind):
        return [array.cast(pa.large_binary())]
    if isinstance(kind, (pa.Decimal32Type, pa.Decimal64Type)):
        return [array.cast(pa.decimal128(kind.precision, kind.scale))]
    if pa.types.is_interval(kind):
        # Arrow has no sort/equality kernels for intervals. Its Python scalars
        # expose their stored months, days and nanoseconds as a tuple.
        return [_ordinal_column(array.to_pylist())]
    if pa.types.is_nested(kind):
        raise LogicalSetCanonicalOrderError(f"storage type {kind} cannot be ordered")

    # Use physical units for temporal values, including inside list keys, where
    # Python date/time objects could otherwise drop sub-day or sub-microsecond bits.
    if pa.types.is_date32(kind) or pa.types.is_time32(kind):
        return [array.view(pa.int32())]
    if pa.types.is_temporal(kind):
        return [array.view(pa.int64())]
    return [array]


def _adjacent_equal(array: pa.Array[Any]) -> pa.BooleanArray:
    """Compare neighboring sorted keys, with null equal to null."""
    left, right = array.slice(0, len(array) - 1), array.slice(1)
    equal = pc.equal(left, right)
    if array.null_count:
        both_null = pc.and_(pc.is_null(left), pc.is_null(right))
        equal = pc.or_kleene(equal, both_null)
        equal = pc.fill_null(equal, pa.scalar(False))
    return cast(pa.BooleanArray, equal)


def ordered_set_storage(
    elements: list[Any],
    storage_type: pa.DataType,
    *,
    normalize: _StorageNormalizer | None = None,
) -> pa.Array[Any]:
    """Encode a logical set's elements once and return them in canonical order.

    Args:
        elements: The converted elements of one logical set.
        storage_type: The declared Arrow element storage type.
        normalize: Orders nested unordered fields once their values are encoded.

    Returns:
        The exact Arrow storage values, in canonical order.

    Raises:
        LogicalSetCanonicalOrderError: For an unorderable value (including NaN),
            or two elements with equal storage keys.
    """
    try:
        array = pa.array(elements, type=storage_type)
        if normalize is not None:
            array = normalize(array)
        columns = _sort_columns(array)
        return _sort_set_array(array, columns) if len(array) > 1 else array
    except (TypeError, pa.ArrowException) as exc:
        raise LogicalSetCanonicalOrderError("values cannot be ordered") from exc


def _require_distinct(columns: list[pa.Array[Any]]) -> None:
    """Check stored equality, with nulls and both signs of zero comparing equal."""
    if len(columns[0]) <= 1:
        return
    # Arrow grouping distinguishes IEEE zero bit patterns. Normalize only the
    # comparison key so storage keeps the original sign.
    keys = [
        pc.if_else(
            pc.equal(column, pa.scalar(0.0, type=column.type)),
            pa.scalar(0.0, type=column.type),
            column,
        )
        if pa.types.is_floating(column.type)
        else column
        for column in columns
    ]
    names = [str(i) for i in range(len(keys))]
    table = pa.Table.from_arrays(keys, names=names)
    if (
        table.group_by(names, use_threads=False).aggregate([]).num_rows
        != table.num_rows
    ):
        raise LogicalSetCanonicalOrderError("duplicate key or set element")


def _list_with_values(
    storage: pa.LargeListArray[Any], values: pa.Array[Any]
) -> pa.LargeListArray[Any]:
    """Rebuild list storage with the same offsets, type and validity."""
    return pa.LargeListArray.from_arrays(
        storage.offsets,
        values,
        type=storage.type,
        mask=pc.is_null(storage) if storage.null_count else None,
    )


def _validate_scalar_column(storage: pa.LargeListArray[Any]) -> pa.LargeListArray[Any]:
    """Check stored scalar keys once for the entire column without reordering."""
    if not len(storage.values):
        return storage
    keys = _sort_columns(storage.values)
    width = pc.max(pc.list_value_length(storage)).as_py()
    if width == 2:
        # With at most two items per set, a duplicate must be adjacent.
        parents = pc.list_parent_indices(storage)
        duplicate = _adjacent_equal(parents)
        for key in keys:
            duplicate = pc.and_(duplicate, _adjacent_equal(key))
        if pc.any(duplicate).as_py():
            raise LogicalSetCanonicalOrderError("duplicate key or set element")
    elif width is not None and width > 2:
        # Native scalar sorting can use a custom comparator, so equal stored
        # values need not be adjacent within a larger set.
        _require_distinct([pc.list_parent_indices(storage), *keys])
    return storage


def _order_unordered_lists(
    storage: pa.LargeListArray[Any],
    *,
    dict_keys: bool = False,
    small_struct_keys: bool = False,
) -> pa.LargeListArray[Any]:
    """Sort and check dict keys or set items in one pass across their parents."""
    elements = storage.values
    if not len(elements):
        return storage
    # Keep the Python comparison and offset walk bounded. Larger columns use
    # one parent-aware Arrow sort, regardless of the number of individual sets.
    if (
        small_struct_keys
        and len(elements) <= 32
        and len(storage) <= 32
        and not elements.null_count
    ):
        struct = cast(pa.StructArray, elements)
        fields = struct.flatten()
        if not any(field.null_count for field in fields):
            return _order_small_struct_sets(storage, fields)
    keys = cast(pa.StructArray, elements).field("key") if dict_keys else elements
    columns = _sort_columns(keys)
    if pc.max(pc.list_value_length(storage)).as_py() <= 1:
        return storage
    return _list_with_values(
        storage, _sort_set_array(elements, [pc.list_parent_indices(storage), *columns])
    )


def _order_small_struct_sets(
    storage: pa.LargeListArray[Any], fields: list[pa.Array[Any]]
) -> pa.LargeListArray[Any]:
    """Compare small non-null flat sets using keys from coerced Arrow columns."""
    keys = list(zip(*(field.to_pylist() for field in fields), strict=True))
    key_at = keys.__getitem__
    indices: list[int] = []
    changed = False
    # This is a fresh list array and its offsets have no nulls.
    offsets = cast(list[int], storage.offsets.to_pylist())
    for start, stop in pairwise(offsets):
        if stop - start <= 1:
            indices.extend(range(start, stop))
            continue
        ordered = sorted(range(start, stop), key=key_at)
        for left, right in pairwise(ordered):
            if keys[left] == keys[right]:
                raise LogicalSetCanonicalOrderError("duplicate key or set element")
            changed |= left > right
        indices.extend(ordered)
    if not changed:
        return storage
    return _list_with_values(storage, storage.values.take(indices))


def _sort_set_array(
    array: pa.Array[Any], columns: list[pa.Array[Any]]
) -> pa.Array[Any]:
    """Sort stored values by the comparison columns and refuse equal neighbors."""
    names = [str(i) for i in range(len(columns))]
    indices = pc.sort_indices(
        pa.Table.from_arrays(columns, names=names),
        sort_keys=[(name, "ascending") for name in names],
        null_placement="at_start",
    )
    # Intersect adjacent equality masks until no possible duplicate remains.
    duplicates = None
    for column in columns:
        equal = _adjacent_equal(column.take(indices))
        duplicates = equal if duplicates is None else pc.and_(duplicates, equal)
        if not pc.any(duplicates).as_py():
            try:
                return array.take(indices)
            except pa.ArrowNotImplementedError:
                # View types lack a take kernel, including inside structs.
                return pa.concat_arrays(
                    [array.slice(i, 1) for i in cast(list[int], indices.to_pylist())]
                )
    raise LogicalSetCanonicalOrderError("duplicate key or set element")


_Encode = Callable[[Any], Any]
_Keys = Callable[["pa.Array[Any]"], list[Any]]
_Validate = Callable[["pa.Array[Any]"], None]


@dataclass(frozen=True)
class _StoragePlan:
    """Encode Python values and resolve ordering on their coerced Arrow storage."""

    encode: _Encode
    normalize: _StorageNormalizer | None = None
    keys: _Keys | None = None
    element_keys: _Keys | None = None
    validate: _Validate | None = None

    def encode_column(
        self, values: list[Any], storage_type: pa.DataType
    ) -> pa.Array[Any]:
        """Apply each nested operation once over the entire typed column."""
        encoded = [
            self.encode(value) if value is not None else None for value in values
        ]
        return self.finish(encoded, storage_type)

    def finish(self, encoded: list[Any], storage_type: pa.DataType) -> pa.Array[Any]:
        """Normalize an encoded column after Arrow coercion."""
        try:
            array = pa.array(encoded, type=storage_type)
            return self.normalize(array) if self.normalize is not None else array
        except (TypeError, pa.ArrowException) as exc:
            raise LogicalSetCanonicalOrderError("values cannot be ordered") from exc


def _stored_keys(array: pa.Array[Any]) -> list[Any]:
    """Extract exact Arrow equality keys for a small eagerly validated row."""
    if array.null_count == len(array):
        return [None] * len(array)
    if isinstance(array, pa.StructArray):
        return _struct_keys(array, [_stored_keys] * array.type.num_fields)
    if isinstance(array, pa.MapArray):
        array = array.view(pa.list_(array.type.field(0)))
    if isinstance(array, _LIST_ARRAY_TYPES):
        return _list_keys(array, _stored_keys, tuple)
    if isinstance(array, pa.ExtensionArray):
        return _stored_keys(array.storage)
    if isinstance(array, pa.DictionaryArray):
        return _stored_keys(array.dictionary_decode())
    kind = array.type
    if pa.types.is_nested(kind):
        raise LogicalSetCanonicalOrderError(f"storage type {kind} cannot be ordered")
    if pa.types.is_date32(kind) or pa.types.is_time32(kind):
        array = array.view(pa.int32())
    elif pa.types.is_temporal(kind):
        array = array.view(pa.int64())
    values = array.to_pylist()
    if pa.types.is_floating(kind) and any(
        value is not None and value != value for value in values
    ):
        raise LogicalSetCanonicalOrderError(
            "a NaN key or set element has no canonical order"
        )
    return values


def _struct_keys(array: pa.StructArray, keys: list[_Keys]) -> list[Any]:
    """Preserve field order and distinguish a null struct from null fields."""
    rows: list[Any] = (
        list(zip(*(key(array.field(i)) for i, key in enumerate(keys)), strict=True))
        if keys
        else [()] * len(array)
    )
    if array.null_count:
        return [
            row if valid else None
            for row, valid in zip(rows, array.is_valid().to_pylist(), strict=True)
        ]
    return rows


def _list_keys(
    array: pa.Array[Any], child_keys: _Keys, collect: Callable[[list[Any]], Any]
) -> list[Any]:
    """Build bounded Python keys without sorting or ranking Arrow arrays."""
    if isinstance(array, pa.LargeListArray) and not array.null_count:
        # Arrow offsets are non-null even when a parent list can be null.
        offsets = cast(list[int], array.offsets.to_pylist())
        values = array.values
        first = offsets[0]
        if first or offsets[-1] != len(values):
            values = values.slice(first, offsets[-1] - first)
        children = child_keys(values)
        return [
            collect(children[start - first : end - first])
            for start, end in pairwise(offsets)
        ]
    children = child_keys(_flatten_list(cast("_ListArray", array)))
    offset = 0
    rows: list[Any] = []
    for length in pc.list_value_length(array).to_pylist():
        if length is None:
            rows.append(None)
        else:
            rows.append(collect(children[offset : offset + length]))
            offset += length
    return rows


def _validate_unique(keys: list[Any]) -> frozenset[Any]:
    """Compare all keys in a single unordered container."""
    distinct = frozenset(keys)
    if len(distinct) != len(keys):
        raise LogicalSetCanonicalOrderError("duplicate key or set element")
    return distinct


def _dict_key(entries: list[tuple[Any, Any]]) -> frozenset[tuple[Any, Any]]:
    """Check dictionary key uniqueness independently of entry values."""
    _validate_unique([key for key, _ in entries])
    return frozenset(entries)


def _struct_normalizer(
    kind: pa.StructType, fields: dict[int, _StorageNormalizer]
) -> _StorageNormalizer | None:
    """Combine the fields that need storage ordering."""
    if not fields:
        return None

    def normalize(array: pa.Array[Any]) -> pa.StructArray:
        struct = cast(pa.StructArray, array)
        children = [struct.field(i) for i in range(kind.num_fields)]
        for i, operation in fields.items():
            children[i] = operation(children[i])
        return pa.StructArray.from_arrays(
            children,
            fields=list(kind),
            mask=pc.is_null(struct) if struct.null_count else None,
        )

    return normalize


def _list_plan(
    encode: _Encode,
    normalize_child: _StorageNormalizer | None,
    child_keys: _Keys,
    *,
    canonical_set: bool = False,
    canonical_dict: bool = False,
    scalar_set: bool = False,
    small_struct_keys: bool = False,
    validate_child: _Validate | None = None,
) -> _StoragePlan:
    """Resolve an ordered list or an unordered container and its descendants."""

    def normalize(array: pa.Array[Any]) -> pa.LargeListArray[Any]:
        storage = cast("pa.LargeListArray[Any]", array)
        if normalize_child is not None:
            storage = _list_with_values(storage, normalize_child(storage.values))
        if canonical_set or canonical_dict:
            return _order_unordered_lists(
                storage, dict_keys=canonical_dict, small_struct_keys=small_struct_keys
            )
        if scalar_set:
            return _validate_scalar_column(storage)
        return storage

    collect = (
        _dict_key if canonical_dict else _validate_unique if canonical_set else tuple
    )

    def validate(array: pa.Array[Any]) -> None:
        if canonical_set:
            _list_keys(array, child_keys, _validate_unique)
        elif scalar_set:
            _validate_scalar_column(cast("pa.LargeListArray[Any]", array))
        elif validate_child is not None:
            validate_child(cast("pa.LargeListArray[Any]", array).values)

    return _StoragePlan(
        encode,
        normalize
        if normalize_child is not None or canonical_set or canonical_dict or scalar_set
        else None,
        lambda array: _list_keys(array, child_keys, collect),
        child_keys if canonical_set else None,
        validate if canonical_set or scalar_set or validate_child is not None else None,
    )


def storage_plan(
    annotation: Any,
    kind: pa.DataType,
    converter: TypeConverterProtocol,
    fallback: Callable[[Any], _Encode],
    *,
    canonical: bool = False,
) -> _StoragePlan:
    """Resolve the operations for a column containing sets of logical types."""
    from orcapod.logical_types.list_logical_type_factory import ListLogicalType
    from orcapod.logical_types.user_class_logical_type import UserClassLogicalType
    from orcapod.semantic_types.universal_converter import _none_not_admitted

    logical_type = converter.get_logical_type_for_python_type(annotation)
    origin = get_origin(annotation)
    args = get_args(annotation)

    def resolve(
        child_annotation: Any, child_kind: pa.DataType, *, ordered: bool = canonical
    ) -> _StoragePlan:
        return storage_plan(
            child_annotation, child_kind, converter, fallback, canonical=ordered
        )

    if (
        origin in (types.UnionType, typing.Union)
        and len(args) == 2
        and type(None) in args
    ):
        child = resolve(next(arg for arg in args if arg is not type(None)), kind)
        return _StoragePlan(
            lambda value: None if value is None else child.encode(value),
            child.normalize,
            child.keys,
            child.element_keys,
            child.validate,
        )

    if isinstance(logical_type, UserClassLogicalType) and isinstance(
        kind, pa.StructType
    ):
        annotations = dict(logical_type.field_annotations)
        fields = [
            (field.name, resolve(annotations[field.name], field.type)) for field in kind
        ]
        operations = {
            i: field.normalize
            for i, (_, field) in enumerate(fields)
            if field.normalize is not None
        }
        if canonical or operations or len(fields) != len(annotations):
            encoders = [(name, field.encode) for name, field in fields]

            def encode_struct(value: Any) -> Any:
                if value is None:
                    raise _none_not_admitted(annotation)
                logical_type._require_storage_instance(value, converter)
                return {name: encode(getattr(value, name)) for name, encode in encoders}

            keys = [field.keys or _stored_keys for _, field in fields]
            validations = [
                (i, field.validate)
                for i, (_, field) in enumerate(fields)
                if field.validate is not None
            ]

            def validate_fields(array: pa.Array[Any]) -> None:
                struct = cast(pa.StructArray, array)
                for i, validate in validations:
                    validate(struct.field(i))

            return _StoragePlan(
                encode_struct,
                _struct_normalizer(kind, operations),
                lambda array: _struct_keys(cast(pa.StructArray, array), keys),
                validate=validate_fields if validations else None,
            )

    if (
        isinstance(kind, pa.LargeListType)
        and origin in (list, set, dict, tuple)
        and args
    ):
        if origin is dict:
            if not canonical:
                return _StoragePlan(fallback(annotation))
            entry = cast(pa.StructType, kind.value_type)
            if entry.get_field_index("key") < 0:
                # With no stored key, retain the original dictionary conversion
                # order. The enclosing set compares only the projected entries.
                return _StoragePlan(fallback(annotation))
            key = resolve(args[0], entry.field("key").type)
            value_index = entry.get_field_index("value")
            item = (
                resolve(args[1], entry[value_index].type) if value_index >= 0 else None
            )

            def encode_dict(value: Any) -> list[dict[str, Any]]:
                if value is None:
                    raise _none_not_admitted(annotation)
                if item is None:
                    return [{"key": key.encode(k)} for k in value]
                return [
                    {"key": key.encode(k), "value": item.encode(v)}
                    for k, v in value.items()
                ]

            fields = (key,) if item is None else (key, item)
            operations = {
                i: field.normalize
                for i, field in enumerate(fields)
                if field.normalize is not None
            }
            entry_keys = [field.keys or _stored_keys for field in fields]
            return _list_plan(
                encode_dict,
                _struct_normalizer(entry, operations),
                lambda array: _struct_keys(cast(pa.StructArray, array), entry_keys),
                canonical_dict=True,
            )

        struct_set = scalar_set = False
        if origin is set and isinstance(logical_type, ListLogicalType):
            struct_set = logical_type._orders_stored_sets
            scalar_set = logical_type._validates_scalar_sets
        child = resolve(args[0], kind.value_type, ordered=canonical or struct_set)
        if canonical or struct_set or scalar_set or child.normalize is not None:
            encode_item = child.encode

            def encode_container(value: Any) -> Any:
                if value is None:
                    raise _none_not_admitted(annotation)
                items = [encode_item(item) for item in value]
                if scalar_set and not canonical:
                    try:
                        return sorted(items)
                    except TypeError:
                        return sorted(items, key=repr)
                if canonical and origin is list and isinstance(value, set):
                    return ordered_set_storage(
                        items, kind.value_type, normalize=child.normalize
                    )
                return items

            return _list_plan(
                encode_container,
                child.normalize,
                child.keys or _stored_keys,
                canonical_set=struct_set or (canonical and origin is set),
                scalar_set=scalar_set and not canonical,
                small_struct_keys=struct_set and _has_flat_exact_keys(kind.value_type),
                validate_child=child.validate,
            )

    if canonical and origin is tuple and isinstance(kind, pa.StructType):
        fields = [
            resolve(arg, field.type) for arg, field in zip(args, kind, strict=True)
        ]

        def encode_tuple(value: Any) -> dict[str, Any]:
            return {f"f{i}": fields[i].encode(item) for i, item in enumerate(value)}

        operations = {
            i: field.normalize
            for i, field in enumerate(fields)
            if field.normalize is not None
        }
        keys = [field.keys or _stored_keys for field in fields]
        return _StoragePlan(
            encode_tuple,
            _struct_normalizer(kind, operations),
            lambda array: _struct_keys(cast(pa.StructArray, array), keys),
        )

    return _StoragePlan(fallback(annotation))


def _has_flat_exact_keys(kind: pa.DataType) -> bool:
    """Select flat scalar keys with lossless Python and Arrow comparison."""
    return (
        isinstance(kind, pa.StructType)
        and kind.num_fields > 0
        and all(
            pa.types.is_integer(field.type)
            or pa.types.is_boolean(field.type)
            or pa.types.is_string(field.type)
            or pa.types.is_large_string(field.type)
            or pa.types.is_binary(field.type)
            or pa.types.is_large_binary(field.type)
            or pa.types.is_fixed_size_binary(field.type)
            for field in kind
        )
    )


def validate_set_output(
    plan: _StoragePlan, value: Any, storage_type: pa.DataType
) -> None:
    """Validate declared storage without ordering the function's output row."""
    if value is None:
        return
    try:
        encoded = plan.encode(value)
        if plan.element_keys is not None:
            assert isinstance(storage_type, pa.LargeListType)
            if encoded:
                array = pa.array(encoded, type=storage_type.value_type)
                keys = plan.element_keys(array)
                if len(keys) > 1:
                    _validate_unique(keys)
        else:
            assert plan.validate is not None
            plan.validate(pa.array([encoded], type=storage_type))
    except (TypeError, pa.ArrowException) as exc:
        raise LogicalSetCanonicalOrderError("values cannot be ordered") from exc
