# pyright: reportImportCycles=false
# The existing cycle core_protocols -> side_effect_pod -> side_effects, which this module's
# type-only import of the protocols brings into pyright's view because side_effects imports
# it (a file-level diagnostic: no line-level ignore reaches it; as for core/data_tags.py).
# Breaking it is ITL-1206.
"""The three nested ids of a row that passes through a node (ITL-1466, ITL-1471).

Each id is the hash of a one-row Arrow table, its preimage, made by the data
context's Arrow hasher, and each is built from the one before:

- The **entry id** names an entry of the pipeline table: the row's user tags,
  its system tags and the hash of its data. Side effects and functions that take
  the invocation context are keyed by it, and the operator cache stores it.
- The **instance id** names one arrival of an entry, with its provenance: the
  entry id and the source-info tokens of the row's data. A function node looks a
  row up by it.
- The **record id** names one stored row of a function node's pipeline table:
  the content hash of the node that records it, the instance id and the id of
  the result the row points at. It is the table's key.

Every preimage is built here and nowhere else. The column names inside a
preimage are part of its recipe: changing one moves every id made from it.

A nested id enters the next preimage as its labelled digest
(``ContentHash.to_prefixed_digest()``): a hash fed into another hash carries the
name of the algorithm that produced it.
"""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING

import pyarrow as pa

from orcapod.system_constants import constants
from orcapod.utils.arrow_utils import contains_null_type

if TYPE_CHECKING:
    from orcapod.protocols.core_protocols import DataProtocol, TagProtocol
    from orcapod.protocols.hashing_protocols import ArrowHasherProtocol
    from orcapod.types import ContentHash

# The entry id's column: in the instance id's preimage, and in the operator cache.
ENTRY_ID_COL = "__pipeline_entry_id"

# The instance id's column: the pipeline table's lookup column, and in the record
# id's preimage.
INSTANCE_ID_COL = "__pipeline_instance_id"

# The record id's column in the pipeline table.
RECORD_ID_COL = "__pipeline_record_id"

# What stands in a source-info token where the result id would be, when the token
# belongs to the placeholder of an ephemeral result that is gone (``EmptyData``).
# A result id is 32 hexadecimal characters, so this text names no row of any
# result table; it holds no ``::``, so the token still splits into its three parts.
EPHEMERAL_RESULT_GONE = "EPHEMERAL_RESULT_GONE"


def entry_id_preimage(tag: "TagProtocol", data: "DataProtocol") -> "pa.Table":
    """Build the preimage of a row's entry id.

    Args:
        tag: The row's tag.
        data: The row's data. Only its content hash is read, so a placeholder
            (``EmptyData``) is accepted.

    Returns:
        A one-row table: the user tag and system tag columns, then
        ``__input_data_hash`` (``large_binary``), the labelled digest of the
        data's content hash.
    """
    return tag.as_table(columns={"system_tags": True}).append_column(
        constants.INPUT_DATA_HASH_COL,
        pa.array([data.content_hash().to_prefixed_digest()], type=pa.large_binary()),
    )


def entry_id(
    hasher: "ArrowHasherProtocol", tag: "TagProtocol", data: "DataProtocol"
) -> "ContentHash":
    """Return a row's entry id: the hash of its tags, system tags and data hash.

    Args:
        hasher: The Arrow hasher of the row's data context.
        tag: The row's tag.
        data: The row's data.

    Returns:
        The entry id.
    """
    preimage = entry_id_preimage(tag, data)
    try:
        return hasher.hash_table(preimage)
    except ValueError as exc:
        raw_null_tags = [
            repr(field.name)
            for field in preimage.schema
            if field.name.startswith(constants.SYSTEM_TAG_PREFIX)
            and contains_null_type(field.type)
        ]
        if raw_null_tags:
            names = ", ".join(raw_null_tags)
            raise ValueError(
                f"{exc}. Declare a supported nullable type for the raw Arrow Null "
                f"system-tag column(s) {names}."
            ) from exc
        raise


def input_source_info_table(data: "DataProtocol") -> "pa.Table":
    """Return the typed token columns shared by the pipeline row and instance id.

    Args:
        data: The function node's input row, possibly an ``EmptyData`` placeholder.

    Returns:
        The input's source-info columns, prefixed for the function pipeline table.
    """
    tokens = data.source_info_table()
    return tokens.rename_columns(
        [
            constants.INPUT_SOURCE_PREFIX + name.removeprefix(constants.SOURCE_PREFIX)
            for name in tokens.column_names
        ]
    )


def instance_id_preimage(entry: "ContentHash", data: "DataProtocol") -> "pa.Table":
    """Build the preimage of a row's instance id.

    Args:
        entry: The row's entry id.
        data: The row's data, whose source-info tokens are read.

    Returns:
        A one-row table: ``__pipeline_entry_id`` (``large_binary``, the labelled
        digest of the entry id), then the pipeline row's input-token columns in
        name order. A placeholder that carries no token gives the entry id alone.
    """
    preimage = pa.table(
        {ENTRY_ID_COL: pa.array([entry.to_prefixed_digest()], type=pa.large_binary())}
    )
    # A placeholder (``EmptyData``) gives the tokens it carries here, and no column
    # when it carries none.
    tokens = input_source_info_table(data)
    for name in sorted(tokens.column_names):
        preimage = preimage.append_column(
            tokens.schema.field(name), tokens.column(name)
        )
    return preimage


def instance_id(
    hasher: "ArrowHasherProtocol", tag: "TagProtocol", data: "DataProtocol"
) -> "ContentHash":
    """Return a row's instance id: the hash of its entry id and its tokens.

    Args:
        hasher: The Arrow hasher of the row's data context.
        tag: The row's tag.
        data: The row's data.

    Returns:
        The instance id.
    """
    return hasher.hash_table(instance_id_preimage(entry_id(hasher, tag, data), data))


def record_id_preimage(
    node_content_hash: "ContentHash",
    instance: "ContentHash",
    result_id: uuid.UUID,
    *,
    node_hash: "ContentHash",
) -> "pa.Table":
    """Build the preimage of a stored row's record id.

    Args:
        node_content_hash: The content hash of the node that records the row.
        instance: The row's instance id.
        result_id: The id of the result the row points at.
        node_hash: The node hash of the node that records the row.

    Returns:
        A one-row table: ``__node_content_hash`` (``large_binary``, the labelled
        digest of the node's content hash), then ``__node_hash`` (``large_binary``,
        the labelled digest of the node hash), then
        ``__pipeline_instance_id`` (``large_binary``, the labelled digest of the
        instance id), then ``__data_id`` (``large_binary``, the bytes of the
        result id). A pipeline row stores the four columns as they are here, so it
        gives its record id again from its own columns.
    """
    return _record_id_preimage_before_node_hash(
        node_content_hash, instance, result_id
    ).add_column(
        1,
        constants.NODE_HASH_COL,
        pa.array([node_hash.to_prefixed_digest()], type=pa.large_binary()),
    )


def _record_id_preimage_before_node_hash(
    node_content_hash: "ContentHash", instance: "ContentHash", result_id: uuid.UUID
) -> "pa.Table":
    """Build the record-id preimage shared by both layouts, without the node hash."""
    return pa.table(
        {
            constants.NODE_CONTENT_HASH_COL: pa.array(
                [node_content_hash.to_prefixed_digest()], type=pa.large_binary()
            ),
            INSTANCE_ID_COL: pa.array(
                [instance.to_prefixed_digest()], type=pa.large_binary()
            ),
            constants.DATA_RECORD_ID: pa.array(
                [result_id.bytes], type=pa.large_binary()
            ),
        }
    )


def record_id(
    hasher: "ArrowHasherProtocol",
    node_content_hash: "ContentHash",
    instance: "ContentHash",
    result_id: uuid.UUID,
    *,
    node_hash: "ContentHash",
) -> "ContentHash":
    """Return a stored row's record id.

    It is the hash of the recording node's content hash and node hash, the row's
    instance id and its result id. One pipeline table holds the rows of every
    node with one pipeline hash (the default table scope): two such nodes that
    record the same instance with the same stored result have two record ids,
    so each keeps its own row, and the record id alone is the table's key
    (developer, November 26, 2026). Two jobs that bind the same sources under
    other slot names have one content hash and two node hashes, so the node
    hash is in it too (ITL-2237).

    Args:
        hasher: The Arrow hasher of the row's data context.
        node_content_hash: The content hash of the node that records the row.
        instance: The row's instance id.
        result_id: The id of the result the row points at.
        node_hash: The node hash of the node that records the row.

    Returns:
        The record id.
    """
    return hasher.hash_table(
        record_id_preimage(node_content_hash, instance, result_id, node_hash=node_hash)
    )


def record_id_before_node_hash(
    hasher: "ArrowHasherProtocol",
    node_content_hash: "ContentHash",
    instance: "ContentHash",
    result_id: uuid.UUID,
) -> "ContentHash":
    """Return a row's record id by the recipe of the ``pdb_v2`` layout.

    Before ITL-2237 the preimage held the node's content hash, the instance id
    and the result id, without the node hash. Only the migration assistant
    (``orcapod.pipeline.node_hash_migration``) uses it, to check that a row of a
    ``pdb_v2`` table is what it claims before it is carried into the current
    layout under a record id computed by ``record_id``.

    Args:
        hasher: The Arrow hasher of the row's data context.
        node_content_hash: The content hash of the node that recorded the row.
        instance: The row's instance id.
        result_id: The id of the result the row points at.

    Returns:
        The record id the ``pdb_v2`` layout stored.
    """
    return hasher.hash_table(
        _record_id_preimage_before_node_hash(node_content_hash, instance, result_id)
    )
