"""``orcapod.SpiralDBEntry`` and its logical type ``orcapod.spiraldb.entry`` (ITL-1789).

The reference itself: its fields, equality, immutability, the logical type's identifier
and storage, the round trip through a source and a function pod, and its value hash
(the reference's, never the value it names). Reading a reference is tested with the
SpiralDB source (``tests/test_core/sources/test_spiraldb_table_source_encoded.py``).
"""

from __future__ import annotations

import pickle
from typing import Any

import pyarrow as pa
import pytest

import orcapod as op
from orcapod import function_pod
from orcapod.contexts import get_default_context
from orcapod.logical_types.identifier import logical_type_identifier
from orcapod.logical_types.spiraldb_entry_type import (
    SPIRALDB_ENTRY_STORAGE,
    LogicalSpiralDBEntry,
    SpiralDBEntry,
)
from orcapod.sources import DictSource

pytestmark = pytest.mark.filterwarnings("ignore::orcapod.errors.ProvisionalHashWarning")

_FIELDS: dict[str, Any] = {
    "table_id": "table_a",
    "version": 7,
    "key": '{"unit":"u1","time":"2026-01-01T00:00:00Z"}',
    "column": "vector",
}


def _entry(**changes: Any) -> SpiralDBEntry:
    fields = {**_FIELDS, **changes}
    return SpiralDBEntry(
        fields["table_id"], fields["version"], fields["key"], fields["column"]
    )


def test_is_exported_at_the_top_level():
    """``orcapod.SpiralDBEntry`` is the class."""
    assert op.SpiralDBEntry is SpiralDBEntry


def test_fields_equality_and_hash():
    """Two references with equal fields are equal and hash alike; any field tells
    them apart."""
    assert _entry() == _entry()
    assert hash(_entry()) == hash(_entry())
    for name, other in (
        ("table_id", "table_b"),
        ("version", 8),
        ("key", '{"unit":"u2","time":"2026-01-01T00:00:00Z"}'),
        ("column", "embeddings"),
    ):
        assert _entry(**{name: other}) != _entry(), name
    assert (_entry().table_id, _entry().version, _entry().key, _entry().column) == (
        _FIELDS["table_id"],
        _FIELDS["version"],
        _FIELDS["key"],
        _FIELDS["column"],
    )


def test_fields_are_read_only_and_it_pickles():
    """No field can be set; a pickled reference comes back equal."""
    entry = _entry()
    with pytest.raises(AttributeError):
        entry.version = 9  # pyright: ignore[reportAttributeAccessIssue]
    assert pickle.loads(pickle.dumps(entry)) == entry


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("table_id", 1),
        ("version", "7"),
        ("version", True),
        ("key", None),
        ("column", b"v"),
    ],
)
def test_refuses_a_field_of_another_type(name: str, value: Any):
    """Each field takes exactly its type (a bool is not a version)."""
    with pytest.raises(TypeError, match=name):
        _entry(**{name: value})


def test_identifier_and_storage():
    """Extension ``orcapod.spiraldb.entry``, metadata version 1 hashed as stored, over a
    struct of four non-null fields."""
    extension = LogicalSpiralDBEntry().get_arrow_extension_type()
    identifier = logical_type_identifier(LogicalSpiralDBEntry())

    assert identifier.name == "orcapod.spiraldb.entry"
    assert identifier.metadata == b'{"value_hash":"stored","version":1}'
    assert extension.storage_type == SPIRALDB_ENTRY_STORAGE
    assert [f.name for f in SPIRALDB_ENTRY_STORAGE] == [
        "table_id",
        "version",
        "key",
        "column",
    ]
    assert not any(f.nullable for f in SPIRALDB_ENTRY_STORAGE)


def test_round_trip_through_a_source_and_a_function_pod():
    """References given to a source, taken by a function pod and returned by it come
    back equal, as ``SpiralDBEntry`` objects, in a column of the logical type."""
    first, second = _entry(), _entry(key='{"unit":"u2","time":"2026-01-01T00:00:00Z"}')
    rows: Any = [
        {"id": 1, "label": "a", "ref": first},
        {"id": 2, "label": "b", "ref": second},
    ]
    source = DictSource(rows, tag_columns=["id"], tag_only_columns=True)
    seen: list[SpiralDBEntry] = []

    @function_pod(output_keys=("same", "column"))
    def keep(ref: SpiralDBEntry) -> tuple[SpiralDBEntry, str]:
        seen.append(ref)
        return ref, ref.column

    table = keep.pod(source.select_data_columns(["ref"])).as_table()

    assert sorted(seen, key=lambda e: e.key) == [first, second]
    assert table.schema.field("same").type.extension_name == "orcapod.spiraldb.entry"
    stored: list[Any] = table.column("same").to_pylist()
    assert [LogicalSpiralDBEntry().storage_to_python(v) for v in stored] == [
        first,
        second,
    ]
    assert table.column("column").to_pylist() == ["vector", "vector"]


def test_the_value_hash_is_the_references():
    """A bare reference hashes by its four fields: equal references hash alike, and any
    field moves the hash."""
    hasher = get_default_context().semantic_hasher
    base = hasher.hash_object(_entry())

    assert hasher.hash_object(_entry()) == base
    for name, other in (
        ("table_id", "table_b"),
        ("version", 8),
        ("key", '{"unit":"u2","time":"2026-01-01T00:00:00Z"}'),
        ("column", "embeddings"),
    ):
        assert hasher.hash_object(_entry(**{name: other})) != base, name


def test_a_column_hashes_as_stored():
    """A column of references hashes from its stored struct: rows with equal references
    give one table hash, and another reference moves it."""
    extension = LogicalSpiralDBEntry().get_arrow_extension_type()
    hasher = get_default_context().arrow_hasher

    def table(*entries: SpiralDBEntry) -> pa.Table:
        storage = pa.array(
            [LogicalSpiralDBEntry().python_to_storage(e) for e in entries],
            SPIRALDB_ENTRY_STORAGE,
        )
        return pa.table(
            {"ref": pa.ExtensionArray.from_storage(extension, storage)},
            schema=pa.schema([pa.field("ref", extension, nullable=False)]),
        )

    assert hasher.hash_table(table(_entry())) == hasher.hash_table(table(_entry()))
    assert hasher.hash_table(table(_entry())) != hasher.hash_table(
        table(_entry(version=8))
    )
