"""How an arbor table's rows are presented to Orcapod: the read half of the arbor codec.

Pure functions, with no SpiralDB client (ITL-1904). Measured with spiral-sdk 0.16.80 on
2026-12-03 and 2026-12-09 (``docs/dev/specs/itl-1904-arbor-design-delta.md``):

* An arbor table keeps column names, types and nullability at every depth, and drops schema
  metadata, field metadata and extension types. ``Table.schema()`` adds a
  ``spiral:field_id`` to every field; a scan's batches carry no metadata at all.
* Strings, binaries and lists are stored in their plain variants (a large variant written is
  read plain), so a read restores the large variants Orcapod presents.
* ``map`` and ``fixed_size_binary`` cannot be stored (arbor refuses them); a dictionary or a
  view is stored decoded.

So a table read with no catalog row (every table today) is presented as stored, in large
variants, without metadata. A type the codec has no rule for is refused, never passed on.
Restoring logical types and ``fixed_size_binary`` from Orcapod's catalog is stage 1b of
``docs/dev/plans/itl-1904-arbor.md``.
"""

from __future__ import annotations

from typing import Any, cast

import pyarrow as pa

from orcapod.databases.spiraldb_keyed.nullability import cast_changed_columns
from orcapod.errors import SpiralDBArborSchemaError
from orcapod.utils import arrow_utils


def _unsupported(arrow_type: pa.DataType) -> str | None:
    """Return why the codec presents no column of ``arrow_type``, or ``None``.

    Args:
        arrow_type: A stored type, at any depth.
    """
    if isinstance(arrow_type, pa.ExtensionType):
        return "an extension type (arbor stores none)"
    if pa.types.is_map(arrow_type):
        return "a map (arbor stores none)"
    if pa.types.is_dictionary(arrow_type):
        return "a dictionary (arbor stores its values)"
    if pa.types.is_union(arrow_type):
        return "a union"
    if pa.types.is_run_end_encoded(arrow_type):
        return "a run-end encoding"
    if (
        pa.types.is_list_view(arrow_type)
        or pa.types.is_large_list_view(arrow_type)
        or pa.types.is_string_view(arrow_type)
        or pa.types.is_binary_view(arrow_type)
    ):
        return "a view (arbor stores the plain variant)"
    return None


def _without_metadata(field: pa.Field[Any], path: str) -> pa.Field[Any]:
    """Return ``field`` with no metadata at any depth, refusing a type with no rule.

    Args:
        field: A stored field.
        path: Where it is, for the refusal: ``c``, ``c.f`` or ``c[]``.

    Raises:
        SpiralDBArborSchemaError: For a type ``_unsupported`` names.
    """
    arrow_type = field.type
    if (why := _unsupported(arrow_type)) is not None:
        raise SpiralDBArborSchemaError(
            f"column {path!r} holds {arrow_type}, {why}: Orcapod reads no such column"
        )
    if pa.types.is_struct(arrow_type):
        struct = cast(pa.StructType, arrow_type)
        children = [
            _without_metadata(struct.field(i), f"{path}.{struct.field(i).name}")
            for i in range(struct.num_fields)
        ]
        arrow_type = pa.struct(children)
    elif pa.types.is_fixed_size_list(arrow_type):
        fixed = cast("pa.FixedSizeListType[Any]", arrow_type)
        item = _without_metadata(fixed.value_field, f"{path}[]")
        arrow_type = pa.list_(item, fixed.list_size)
    elif pa.types.is_large_list(arrow_type):
        large = cast("pa.LargeListType[Any]", arrow_type)
        arrow_type = pa.large_list(_without_metadata(large.value_field, f"{path}[]"))
    elif pa.types.is_list(arrow_type):
        plain = cast("pa.ListType[Any]", arrow_type)
        arrow_type = pa.list_(_without_metadata(plain.value_field, f"{path}[]"))
    return pa.field(field.name, arrow_type, nullable=field.nullable)


def stored_schema(found: pa.Schema) -> pa.Schema:
    """Return a version's schema as its scans give it: ``found`` with no metadata.

    Args:
        found: ``Table.schema()`` of an arbor version, with its ``spiral:field_id``
            field metadata.

    Raises:
        SpiralDBArborSchemaError: For a column of a type the codec has no rule for.
    """
    return pa.schema([_without_metadata(field, field.name) for field in found])


def presented_schema(stored: pa.Schema) -> pa.Schema:
    """Return the schema Orcapod presents for ``stored``: its large variants.

    Names, nullability at every depth, widths and order are kept.

    Args:
        stored: A schema from ``stored_schema``.
    """
    return pa.schema(
        [
            field.with_type(
                arrow_utils.normalize_to_large_types(field.type, keep_null=True)
            )
            for field in stored
        ]
    )


def present_batch(
    batch: pa.RecordBatch, stored: pa.Schema, presented: pa.Schema
) -> pa.RecordBatch:
    """Return a scanned batch as Orcapod presents it.

    Args:
        batch: A batch of a scan of the version whose stored schema, restricted to the
            scanned columns in its order, is ``stored``.
        stored: That stored schema.
        presented: ``presented_schema(stored)``.

    Raises:
        SpiralDBArborSchemaError: If the batch's columns are not ``stored``'s: other
            names, types or nullability.
    """
    found = batch.schema
    if not found.equals(stored, check_metadata=False):
        if sorted(found.names) == sorted(stored.names):
            batch = batch.select(stored.names)
            found = batch.schema
        if not found.equals(stored, check_metadata=False):
            raise SpiralDBArborSchemaError(
                "a batch's columns are not those of the version it was read from: "
                f"read {found}, expected {stored}"
            )
    return cast_changed_columns(batch, presented)
