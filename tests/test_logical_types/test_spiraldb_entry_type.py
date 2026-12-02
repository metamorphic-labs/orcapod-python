"""``orcapod.SpiralDBEntry`` and its logical type ``orcapod.spiraldb.entry`` (ITL-1789).

The reference itself: its fields, equality, immutability, the logical type's identifier
and storage, the digest of an entry's content (``entry_content_hash``), and sources over
references, which need a given source id. Fetching and hashing entries, and reading
them, are tested with the SpiralDB source
(``tests/test_core/sources/test_spiraldb_table_source_encoded.py``). No test here
reaches SpiralDB: none installs a fake, so a fetch would fail.
"""

from __future__ import annotations

import pickle
from dataclasses import dataclass
from typing import Any

import pyarrow as pa
import pytest

import orcapod as op
from orcapod import function_pod
from orcapod.errors import InputValidationError
from orcapod.logical_types.identifier import logical_type_identifier
from orcapod.logical_types.spiraldb_entry_type import (
    SPIRALDB_ENTRY_HASH_LABEL,
    SPIRALDB_ENTRY_STORAGE,
    LogicalSpiralDBEntry,
    SpiralDBEntry,
    entry_content_hash,
)
from orcapod.sources import ArrowTableSource, DictSource, ListSource

pytestmark = pytest.mark.filterwarnings("ignore::orcapod.errors.ProvisionalHashWarning")

_SERVICE = "https://spiral.example.invalid"
"""A synthetic service address."""

_FIELDS: dict[str, Any] = {
    "table_id": "table_a",
    "version": 7,
    "key": '{"unit":"u1","time":"2026-01-01T00:00:00Z"}',
    "column": "vector",
    "service": _SERVICE,
}


def _entry(**changes: Any) -> SpiralDBEntry:
    fields = {**_FIELDS, **changes}
    return SpiralDBEntry(
        fields["table_id"],
        fields["version"],
        fields["key"],
        fields["column"],
        fields["service"],
    )


def _reference_array(*entries: SpiralDBEntry) -> pa.ExtensionArray[Any]:
    storage = pa.array(
        [LogicalSpiralDBEntry().python_to_storage(e) for e in entries],
        SPIRALDB_ENTRY_STORAGE,
    )
    return pa.ExtensionArray.from_storage(
        LogicalSpiralDBEntry().get_arrow_extension_type(), storage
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
        ("service", "https://other.example.invalid"),
    ):
        assert _entry(**{name: other}) != _entry(), name
    entry = _entry()
    assert (
        entry.table_id,
        entry.version,
        entry.key,
        entry.column,
        entry.service,
    ) == tuple(_FIELDS.values())


def test_fields_are_read_only_and_it_pickles():
    """No field can be set; a pickled reference comes back equal."""
    entry = _entry()
    with pytest.raises(AttributeError):
        entry.version = 9  # pyright: ignore[reportAttributeAccessIssue]
    with pytest.raises(AttributeError):
        entry.service = "x"  # pyright: ignore[reportAttributeAccessIssue]
    assert pickle.loads(pickle.dumps(entry)) == entry


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("table_id", 1),
        ("version", "7"),
        ("version", True),
        ("key", None),
        ("column", b"v"),
        ("service", None),
    ],
)
def test_refuses_a_field_of_another_type(name: str, value: Any):
    """Each field takes exactly its type (a bool is not a version)."""
    with pytest.raises(TypeError, match=name):
        _entry(**{name: value})


def test_identifier_and_storage():
    """Extension ``orcapod.spiraldb.entry``, metadata version 1 hashed by the entry's
    content (``spiraldb_entry_v1``), over a struct of five non-null fields."""
    extension = LogicalSpiralDBEntry().get_arrow_extension_type()
    identifier = logical_type_identifier(LogicalSpiralDBEntry())

    assert SPIRALDB_ENTRY_HASH_LABEL == "spiraldb_entry_v1"
    assert identifier.name == "orcapod.spiraldb.entry"
    assert identifier.metadata == b'{"value_hash":"spiraldb_entry_v1","version":1}'
    assert extension.storage_type == SPIRALDB_ENTRY_STORAGE
    assert [f.name for f in SPIRALDB_ENTRY_STORAGE] == [
        "table_id",
        "version",
        "key",
        "column",
        "service",
    ]
    assert not any(f.nullable for f in SPIRALDB_ENTRY_STORAGE)


def test_storage_round_trip():
    """A reference's stored struct gives the same reference back."""
    logical = LogicalSpiralDBEntry()
    for entry in (_entry(), _entry(version=8, service="https://b.example.invalid")):
        assert logical.storage_to_python(logical.python_to_storage(entry)) == entry


_ENCODING = {
    b"ARROW:extension:name": b"vortex.turboquant",
    b"ARROW:extension:metadata": b"CAkQBBgIICooAzIBQA==",
}


def _entry_table(
    name: str = "vector",
    norm: float = 1.5,
    codes: tuple[int, ...] = (1, 2, 3, 4),
    metadata: dict[bytes, bytes] | None = None,
) -> pa.Table:
    """One synthetic entry: a struct of a norm and codes, with an encoding's metadata."""
    storage = pa.struct(
        [
            pa.field("norms", pa.float32()),
            pa.field("codes", pa.list_(pa.field("item", pa.uint8(), False), 4)),
        ]
    )
    value = pa.array([{"norms": norm, "codes": list(codes)}], storage)
    field = pa.field(
        name, storage, metadata=_ENCODING if metadata is None else metadata
    )
    return pa.Table.from_arrays([value], schema=pa.schema([field]))


def test_entry_content_hash_is_the_content():
    """The entry's hash is labelled ``spiraldb_entry_v1``; equal content hashes alike
    under any column name; a value, a bit (``-0.0`` against ``0.0``) or the encoding's
    metadata moves it."""
    base = entry_content_hash(_entry_table())

    assert base.method == SPIRALDB_ENTRY_HASH_LABEL
    assert entry_content_hash(_entry_table()) == base
    assert entry_content_hash(_entry_table(name="embeddings")) == base
    for changed in (
        _entry_table(norm=2.5),
        _entry_table(codes=(1, 2, 3, 5)),
        _entry_table(metadata={b"ARROW:extension:name": b"vortex.other"}),
        _entry_table(metadata={}),
    ):
        assert entry_content_hash(changed) != base
    assert entry_content_hash(_entry_table(norm=-0.0)) != entry_content_hash(
        _entry_table(norm=0.0)
    )


@pytest.mark.parametrize("rows", [0, 2])
def test_entry_content_hash_refuses_other_than_one_row(rows: int):
    """An entry is one row and one column."""
    table = _entry_table()
    table = pa.concat_tables([table] * rows) if rows else table.slice(0, 0)
    with pytest.raises(ValueError, match="one row and one column"):
        entry_content_hash(table)


def _rows() -> list[dict[str, Any]]:
    return [
        {"id": 1, "label": "a", "ref": _entry(), "other": _entry(column="embeddings")},
        {
            "id": 2,
            "label": "b",
            "ref": _entry(key='{"unit":"u2","time":"2026-01-01T00:00:00Z"}'),
            "other": _entry(
                key='{"unit":"u2","time":"2026-01-01T00:00:00Z"}', column="embeddings"
            ),
        },
    ]


def test_a_dict_source_over_references_needs_a_source_id():
    """A source over references has no default source id: hashing its table would
    fetch every entry. The error names the columns, in name order."""
    rows: Any = _rows()
    with pytest.raises(ValueError, match=r"\['other', 'ref'\].*source_id"):
        DictSource(rows, tag_columns=["id"], tag_only_columns=True)


def test_an_arrow_table_source_over_references_needs_a_source_id():
    """The same refusal for an Arrow table source, with the columns in another order."""
    table = pa.table(
        {
            "ref": _reference_array(_entry(), _entry(version=8)),
            "id": pa.array([1, 2], pa.int64()),
            "other": _reference_array(_entry(column="x"), _entry(column="y")),
        }
    )
    with pytest.raises(ValueError, match=r"\['other', 'ref'\].*source_id"):
        ArrowTableSource(table, tag_columns=["id"], tag_only_columns=True)


def test_a_list_source_over_references_needs_a_source_id():
    """And for a list source."""
    with pytest.raises(ValueError, match=r"\['ref'\].*source_id"):
        ListSource("ref", [_entry(), _entry(version=8)])


def test_a_source_over_references_with_a_source_id_builds_and_passes_them_on():
    """Given a source id, the source builds without fetching anything (no SpiralDB is
    reachable here), and a function pod outside a job takes and returns the references
    unchanged, in a column of the logical type."""
    rows: Any = _rows()
    source = DictSource(
        rows, tag_columns=["id"], tag_only_columns=True, source_id="refs"
    )
    seen: list[SpiralDBEntry] = []

    @function_pod(output_keys=("same", "column"))
    def keep(ref: SpiralDBEntry) -> tuple[SpiralDBEntry, str]:
        seen.append(ref)
        return ref, ref.column

    table = keep.pod(source.select_data_columns(["ref"])).as_table()

    first, second = rows[0]["ref"], rows[1]["ref"]
    assert sorted(seen, key=lambda e: e.key) == [first, second]
    assert table.schema.field("same").type.extension_name == "orcapod.spiraldb.entry"
    stored: list[Any] = table.column("same").to_pylist()
    assert [LogicalSpiralDBEntry().storage_to_python(v) for v in stored] == [
        first,
        second,
    ]
    assert table.column("column").to_pylist() == ["vector", "vector"]


@dataclass
class _HoldsAReference:
    """A user class with a field of entry references."""

    ref: SpiralDBEntry
    count: int


@dataclass
class _HoldsAHolder:
    """A user class whose field is a user class holding a reference."""

    inner: _HoldsAReference
    name: str


@dataclass
class _HoldsReferences:
    """A user class with a list of entry references."""

    refs: list[SpiralDBEntry]


@op.dataclass
class _StructuralHolder:
    """A structural class with a field of entry references."""

    ref: SpiralDBEntry


@dataclass
class _Plain:
    """A user class of plain fields."""

    count: int
    name: str


_REFUSED = r"declares a SpiralDBEntry inside a field.*column of its own"


@pytest.mark.parametrize(
    ("column", "value"),
    [
        ("held", _HoldsAReference(_entry(), 1)),
        ("deep", _HoldsAHolder(_HoldsAReference(_entry(version=8), 2), "x")),
        ("listed", _HoldsReferences([_entry(), _entry(version=8)])),
        ("structural", _StructuralHolder(_entry())),
    ],
)
def test_a_reference_inside_a_user_class_is_refused(column: str, value: Any):
    """Review B6 of fd64224: a reference inside a user class (a field, a nested class's
    field, a list field, a structural class) would hash as its stored fields, not its
    entry's content; it is refused where the class is declared, with or without a
    source id, beside a plain column and a column of references."""
    rows: Any = [{"id": 1, "plain": 3, "ref": _entry(column="x"), column: value}]
    with pytest.raises(ValueError, match=_REFUSED):
        DictSource(rows, tag_columns=["id"], tag_only_columns=True, source_id="held")
    with pytest.raises(ValueError, match=_REFUSED):
        DictSource(rows, tag_columns=["id"], tag_only_columns=True)


def test_a_function_declaring_a_reference_inside_a_user_class_is_refused():
    """Review B6 of fd64224: a function pod taking or returning such a class is
    refused where it is declared, for an input and for an output."""
    with pytest.raises(ValueError, match=_REFUSED):

        @function_pod(output_keys=("n",))
        def takes(plain: int, held: _HoldsAReference) -> int:
            """Takes the class as an input: refused at declaration."""
            return held.count + plain

    with pytest.raises(ValueError, match=_REFUSED):

        @function_pod(output_keys=("n", "held"))
        def returns(n: int) -> tuple[int, _HoldsReferences]:
            """Returns the class as an output: refused at declaration."""
            return n, _HoldsReferences([])


@pytest.mark.parametrize(
    "value",
    [{"a": _entry(), "b": _entry(version=8)}, (_entry(), 1)],
    ids=["dict", "tuple"],
)
def test_a_reference_in_a_dict_or_tuple_is_refused(value: Any):
    """Review B6 of fd64224: a dict value or a tuple field holding a reference is
    refused where its type is converted, as any logical type there (a tuple of a
    logical type is not supported at all)."""
    rows: Any = [{"id": 1, "plain": 3, "held": value}]
    refused = "cannot be a dict key or value or a tuple|Unsupported annotation: tuple"
    with pytest.raises(ValueError, match=refused):
        DictSource(rows, tag_columns=["id"], tag_only_columns=True, source_id="held")


def test_an_arrow_struct_holding_references_is_refused():
    """Review B6 of fd64224: an Arrow table whose struct or map column holds references
    is refused when its source is built, naming the columns in name order; a list of
    references in a column is accepted."""
    refs = _reference_array(_entry(), _entry(version=8))
    struct = pa.StructArray.from_arrays([refs, pa.array([1, 2])], names=["ref", "n"])
    table = pa.table(
        {
            "id": pa.array([1, 2], pa.int64()),
            "z_held": struct,
            "a_held": struct,
            "plain": pa.array([3, 4], pa.int64()),
        }
    )
    with pytest.raises(InputValidationError, match=r"\['a_held', 'z_held'\]"):
        ArrowTableSource(
            table, tag_columns=["id"], tag_only_columns=True, source_id="s"
        )
    rows: list[dict[str, Any]] = [
        {"id": 1, "refs": [_entry(), _entry(version=8)], "plain": 3}
    ]
    listed = DictSource(
        rows,
        tag_columns=["id"],
        tag_only_columns=True,
        source_id="listed",
    )
    assert listed.as_table().num_rows == 1


def test_a_user_class_without_references_is_unchanged():
    """Review B6 of fd64224: the refusal concerns references only: a user class of
    plain fields and a column of references build side by side, and the class's
    identity does not move (its golden values are checked by the golden tests)."""

    rows: Any = [{"id": 1, "held": _Plain(1, "a"), "ref": _entry()}]
    source = DictSource(rows, tag_columns=["id"], tag_only_columns=True, source_id="p")
    assert source.as_table().num_rows == 1


def test_the_type_token_of_the_reference_type_itself_is_its_identifier():
    """CodeRabbit on 4ce0a09 (user_class_identity.py:532): only a class that holds a
    reference is refused; the type token of ``SpiralDBEntry`` itself, with no class
    around it, is its logical identifier, and a class holding it, also in a list,
    is still refused."""
    from orcapod.contexts import get_default_context
    from orcapod.logical_types import user_class_identity as uci
    from orcapod.logical_types.identifier import logical_type_identifier
    from orcapod.semantic_types.nested_storage import NestedTypeNotStorableError

    converter: Any = get_default_context().type_converter
    logical = converter.get_logical_type_for_python_type(SpiralDBEntry)
    assert logical is not None
    assert uci.type_token(SpiralDBEntry, converter) == {
        "logical": logical_type_identifier(logical).text
    }
    for holder in (_HoldsAReference, _HoldsReferences):
        with pytest.raises(NestedTypeNotStorableError, match=_REFUSED):
            uci.class_record(holder, converter)
