"""Seed a source cache with rows written outside the changed-row rule (ITL-1396).

A ``CachedSource`` refuses a delivery that changes a row its cache holds, so a cache
never comes to hold two contents for one record id through one. A cache table can
still hold them when it was written outside that rule (two writers that both passed
the check, a table written by hand), and is then refused whenever it is read. Tests
of that refusal build the state with ``write_outside_the_rule``.
"""

from __future__ import annotations

from collections.abc import Mapping
from hashlib import sha256
from typing import Any

import pyarrow as pa

from orcapod.core.streams.arrow_table_stream import ArrowTableStream
from orcapod.databases import InMemoryArrowDatabase
from orcapod.sources import ArrowTableSource, CachedSource
from orcapod.system_constants import constants
from orcapod.utils.arrow_utils import system_tag_column_names


def with_custom_provenance(
    source: ArrowTableSource, tags: Mapping[str, str]
) -> ArrowTableSource:
    """Simulate an adapter with extra provenance in its enriched source table.

    Raw source inputs reserve system-column names. An adapter's declaration
    still distinguishes its generated pair when custom tags reuse another
    source's generated names.
    """
    if not tags:
        return source
    stream = source._stream  # pyright: ignore[reportPrivateUsage]
    record_id = stream.generated_record_id_column
    assert record_id is not None
    digest = record_id.split(constants.BLOCK_SEPARATOR, 1)[1]
    pair = system_tag_column_names(digest)
    names = [f"{constants.SYSTEM_TAG_PREFIX}{name}" for name in tags]
    table = source.table
    if set(names).intersection(pair):
        other_digest = sha256(f"adapter:{digest}".encode()).hexdigest()
        new_pair = system_tag_column_names(other_digest)
        table = table.rename_columns(dict(zip(pair, new_pair, strict=True)))
        pair = new_pair
    start = table.schema.get_field_index(pair[0])
    for offset, (name, value) in enumerate(zip(names, tags.values(), strict=True)):
        table = table.add_column(
            start + offset,
            pa.field(name, pa.large_string(), nullable=False),
            pa.array([value] * table.num_rows, pa.large_string()),
        )
    source._stream = ArrowTableStream._from_derived_table(  # pyright: ignore[reportPrivateUsage]
        table,
        tag_columns=source.keys()[0],
        data_tags=stream.data_tags,
        data_context=source.data_context,
        generated_record_id_column=pair[1],
    )
    return source


def write_outside_the_rule(
    source: Any, cache_database: Any, cache_path: tuple[str, ...] | None = None
) -> None:
    """Add ``source``'s rows to a cache table without the changed-row check.

    The rows are cached once in a scratch database, as a ``CachedSource`` stores
    them, and that stored table is appended to the cache as it is.

    Args:
        source: The source whose rows to add.
        cache_database: The database holding the cache.
        cache_path: The cache's explicit path, when it has one.
    """
    scratch = InMemoryArrowDatabase()
    seeded = CachedSource(source, cache_database=scratch, cache_path=cache_path)
    _ = seeded.as_table()
    stored = scratch.get_all_records(
        seeded.cache_path, record_id_column=CachedSource.HASH_COLUMN_NAME
    )
    assert stored is not None
    cache_database.add_records(
        seeded.cache_path,
        stored,
        record_id_column=CachedSource.HASH_COLUMN_NAME,
        skip_duplicates=True,
    )
    cache_database.flush()
