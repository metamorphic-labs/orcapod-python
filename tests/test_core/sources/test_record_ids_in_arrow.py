"""Key record ids written over whole columns equal the per-row JSON (ITL-1790).

``row_identifiers`` writes a keyed row's identifier with Arrow compute. The text
enters stored values and golden pins, so it must be byte for byte the text
``key_row_identifier`` writes for the row (ITL-1154), and every refusal (a null, a
repeated key, a moment outside years 1 to 9999) must be the one the per-row form
raises, with the same message. The per-row form (``_row_identifiers_per_row``) is
the reference these tests compare against; the tests are about that equivalence,
so they call both directly.
"""

from __future__ import annotations

import datetime
import json
import os
from typing import Any, cast

import pyarrow as pa
import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from orcapod.core.sources.arrow_table_source import ArrowTableSource
from orcapod.core.sources.stream_builder import (
    _row_identifiers_per_row,
    _wide_key_columns,
    key_row_identifier,
    row_identifiers,
)
from orcapod.errors import RowIdentifierError
from orcapod.system_constants import constants

_SECONDS_YEAR_1 = -62_135_596_800
_SECONDS_YEAR_10000 = 253_402_300_800
_DAYS_YEAR_1 = -719_162
_DAYS_YEAR_10000 = 2_932_897
_SCALE = {"s": 1, "ms": 10**3, "us": 10**6, "ns": 10**9}
_INT64 = (-(2**63), 2**63 - 1)

# Characters JSON escapes, and some it does not (U+007F, U+2028, non-BMP).
_SPECIAL = '"\\\x00\x01\x08\x09\x0a\x0c\x0d\x1b\x1f\x7f é\U0001f600 '
_TEXT = st.text(
    alphabet=st.one_of(
        st.sampled_from(_SPECIAL),
        st.characters(blacklist_categories=("Cs",)),
    ),
    max_size=8,
)
_TIMESTAMP_TYPES: list[pa.TimestampType[Any, Any]] = [
    t
    for zone in ("UTC", "America/New_York", "+05:30")
    for t in (
        pa.timestamp("s"),
        pa.timestamp("ms"),
        pa.timestamp("us"),
        pa.timestamp("ns"),
        pa.timestamp("s", tz=zone),
        pa.timestamp("ms", tz=zone),
        pa.timestamp("us", tz=zone),
        pa.timestamp("ns", tz=zone),
    )
]
_INT_TYPES = {
    pa.int8(): (-(2**7), 2**7 - 1),
    pa.int16(): (-(2**15), 2**15 - 1),
    pa.int32(): (-(2**31), 2**31 - 1),
    pa.int64(): _INT64,
    pa.uint8(): (0, 2**8 - 1),
    pa.uint16(): (0, 2**16 - 1),
    pa.uint32(): (0, 2**32 - 1),
    pa.uint64(): (0, 2**64 - 1),
}


def _edges(low: int, high: int) -> st.SearchStrategy[int]:
    """Integers in ``[low, high]``, often at or next to either end."""
    return st.one_of(
        st.integers(low, high),
        st.sampled_from([low, min(low + 1, high), max(high - 1, low), high]),
    )


def _bounded(start: int, stop: int, low: int, high: int) -> st.SearchStrategy[int]:
    """Stored integers of a moment column: mostly in ``[start, stop)``, sometimes not."""
    inside = _edges(max(start, low), min(stop - 1, high))
    outside = [v for v in (start - 1, stop) if low <= v <= high]
    if not outside:
        return inside
    return st.one_of(inside, inside, inside, st.sampled_from(outside))


@st.composite
def _key_column(draw: st.DrawFn) -> tuple[pa.DataType, st.SearchStrategy[Any]]:
    """An allowed key type and a strategy for its stored values (nulls included)."""
    kind = draw(
        st.sampled_from(["string", "large_string", "int", "bool", "ts", "d32", "d64"])
    )
    if kind == "string":
        arrow_type, values = pa.string(), _TEXT
    elif kind == "large_string":
        arrow_type, values = pa.large_string(), _TEXT
    elif kind == "int":
        arrow_type = draw(st.sampled_from(list(_INT_TYPES)))
        values = _edges(*_INT_TYPES[arrow_type])
    elif kind == "bool":
        arrow_type, values = pa.bool_(), st.booleans()
    elif kind == "ts":
        arrow_type = draw(st.sampled_from(_TIMESTAMP_TYPES))
        scale = _SCALE[arrow_type.unit]
        values = _bounded(_SECONDS_YEAR_1 * scale, _SECONDS_YEAR_10000 * scale, *_INT64)
    elif kind == "d32":
        arrow_type = pa.date32()
        values = _bounded(_DAYS_YEAR_1, _DAYS_YEAR_10000, -(2**31), 2**31 - 1)
    else:
        arrow_type = pa.date64()
        day = 86_400_000
        values = _bounded(_DAYS_YEAR_1 * day, _DAYS_YEAR_10000 * day, *_INT64)
    with_nulls = st.one_of(values, values, values, values, values, st.none())
    return arrow_type, with_nulls


def _array(values: list[Any], arrow_type: pa.DataType) -> pa.Array[Any]:
    """Build a column from stored values: integers for the moment types."""
    if pa.types.is_timestamp(arrow_type) or pa.types.is_date64(arrow_type):
        return pa.array(values, pa.int64()).cast(arrow_type)
    if pa.types.is_date32(arrow_type):
        return pa.array(values, pa.int32()).cast(arrow_type)
    return pa.array(values, arrow_type)


def _outcome(function: Any, table: pa.Table, key: list[str]) -> tuple[str, Any]:
    """Return ``("ok", identifiers)`` or ``("refused", message)``."""
    try:
        return "ok", function(table, key)
    except RowIdentifierError as exc:
        return "refused", str(exc)


@st.composite
def _keyed_tables(draw: st.DrawFn) -> tuple[pa.Table, list[str]]:
    """A table of 1 to 3 key columns of any allowed types, and its key order."""
    count = draw(st.integers(1, 3))
    names = draw(st.lists(_TEXT, min_size=count, max_size=count, unique=True))
    rows = draw(st.integers(1, 12))
    columns = {}
    for name in names:
        arrow_type, values = draw(_key_column())
        data = draw(st.lists(values, min_size=rows, max_size=rows))
        columns[name] = _array(data, arrow_type)
    key = draw(st.permutations(names))
    if draw(st.booleans()):
        # A key column named twice: the per-row form writes it once.
        key = [*key, key[0]]
    return pa.table(columns), list(key)


class TestByteIdentity:
    @settings(
        max_examples=1500,
        deadline=None,
        suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large],
    )
    @given(_keyed_tables())
    def test_arrow_text_equals_the_per_row_text(
        self, case: tuple[pa.Table, list[str]]
    ) -> None:
        """Every allowed type, any values: the same text, or the same refusal."""
        table, key = case
        expected = _outcome(_row_identifiers_per_row, table, key)
        assert _outcome(row_identifiers, table, key) == expected
        if expected[0] == "ok":
            assert all(type(i) is str for i in expected[1])

    @settings(max_examples=500, deadline=None)
    @given(
        st.lists(
            st.tuples(_TEXT, st.integers(-(2**63), 2**63 - 1), st.booleans()),
            min_size=1,
            max_size=10,
            unique_by=lambda row: row[0],
        )
    )
    def test_arrow_text_equals_key_row_identifier_of_the_python_values(
        self, rows: list[tuple[str, int, bool]]
    ) -> None:
        """Strings, integers and booleans: ``key_row_identifier`` of each row's values."""
        table = pa.table(
            {
                "s": pa.array([r[0] for r in rows], pa.large_string()),
                'q"\\': pa.array([r[1] for r in rows], pa.int64()),
                "bé": pa.array([r[2] for r in rows], pa.bool_()),
            }
        )
        key = ["bé", "s", 'q"\\']
        expected = [
            key_row_identifier([("bé", b), ("s", s), ('q"\\', q)]) for s, q, b in rows
        ]
        assert row_identifiers(table, key) == expected


class TestFixedCases:
    def test_moments_at_the_edges(self) -> None:
        """Timestamps of every unit and dates at years 1 and 9999 and around the epoch."""
        cases: list[tuple[pa.DataType, list[int], list[str]]] = [
            (
                pa.timestamp("s"),
                [_SECONDS_YEAR_1, -1, 0, _SECONDS_YEAR_10000 - 1],
                [
                    "0001-01-01T00:00:00",
                    "1969-12-31T23:59:59",
                    "1970-01-01T00:00:00",
                    "9999-12-31T23:59:59",
                ],
            ),
            (
                pa.timestamp("ms", tz="UTC"),
                [-1, 5],
                ["1969-12-31T23:59:59.999Z", "1970-01-01T00:00:00.005Z"],
            ),
            (
                pa.timestamp("us", tz="Asia/Tokyo"),
                [1],
                ["1970-01-01T00:00:00.000001Z"],
            ),
            (
                pa.timestamp("ns"),
                [_INT64[0], _INT64[1]],
                ["1677-09-21T00:12:43.145224192", "2262-04-11T23:47:16.854775807"],
            ),
            (
                pa.date32(),
                [_DAYS_YEAR_1, -1, _DAYS_YEAR_10000 - 1],
                ["0001-01-01", "1969-12-31", "9999-12-31"],
            ),
            (
                pa.date64(),
                [-1, 86_400_000 - 1, _DAYS_YEAR_1 * 86_400_000],
                ["1969-12-31", "1970-01-01", "0001-01-01"],
            ),
        ]
        for arrow_type, stored, texts in cases:
            table = pa.table({"k": _array(stored, arrow_type)})
            expected = [json.dumps({"k": t}, separators=(",", ":")) for t in texts]
            assert row_identifiers(table, ["k"]) == expected, arrow_type
            assert _row_identifiers_per_row(table, ["k"]) == expected, arrow_type

    def test_rows_that_need_escaping_among_many_and_differently_chunked(self) -> None:
        """Escaped rows are written again in place; chunking does not matter."""
        n = 5000
        names = [f"r{i}" if i % 997 else f'r{i}"\\\n\x01' for i in range(n)]
        name_column = pa.chunked_array(
            [names[:1234], names[1234:]], type=pa.large_string()
        )
        index_column = pa.chunked_array(
            [list(range(0, 3000)), list(range(3000, n))], type=pa.int32()
        )
        table = pa.table([name_column, index_column], names=["name", "i"])
        expected = [
            json.dumps({"i": i, "name": s}, separators=(",", ":"), ensure_ascii=False)
            for i, s in enumerate(names)
        ]
        assert row_identifiers(table, ["i", "name"]) == expected

    @pytest.mark.parametrize(
        ("columns", "message"),
        [
            (
                {"a": ["x", "y", "x", None]},
                'key {"a":"x"} appears in rows 0 and 2',
            ),
            (
                {"a": ["x", None, "x", "z"]},
                "key column 'a' is null in row 1",
            ),
            (
                {"a": ["x", "y", None], "b": [1, None, None]},
                "key column 'b' is null in row 1",
            ),
            (
                # Found by the property test: the escaped row is written again, and
                # its text must not hide the null beside it.
                {"a": ['"'], "b": pa.array([None], pa.int64())},
                "key column 'b' is null in row 0",
            ),
            (
                {"a": ['"', '"']},
                'key {"a":"\\""} appears in rows 0 and 1',
            ),
        ],
        ids=[
            "repeat-before-null",
            "null-before-repeat",
            "first-null-column",
            "null-beside-escaped-string",
            "escaped",
        ],
    )
    def test_the_first_refusal_in_row_order(
        self, columns: dict[str, Any], message: str
    ) -> None:
        """A null or a repeat is reported where the per-row form reports it."""
        table = pa.table(columns)
        with pytest.raises(RowIdentifierError) as caught:
            row_identifiers(table, list(columns))
        assert message in str(caught.value)

    def test_a_moment_past_year_9999_is_refused_before_a_null(self) -> None:
        """A key column out of range is refused before any null, as row by row."""
        table = pa.table(
            {
                "a": pa.array([None, "y"]),
                "t": pa.array([0, _SECONDS_YEAR_10000], pa.int64()).cast(
                    pa.timestamp("s")
                ),
            }
        )
        with pytest.raises(RowIdentifierError, match="outside years 1 to 9999"):
            row_identifiers(table, ["a", "t"])

    def test_no_rows(self) -> None:
        """A table without rows has no identifiers."""
        table = pa.table({"k": pa.array([], pa.large_string())})
        assert row_identifiers(table, ["k"]) == []

    def test_a_date_is_written_from_the_python_date(self) -> None:
        """A date32 key is ``YYYY-MM-DD``, as ``date.isoformat`` writes it."""
        day = datetime.date(2000, 2, 29)
        table = pa.table({"d": pa.array([day], pa.date32())})
        assert row_identifiers(table, ["d"]) == ['{"d":"2000-02-29"}']


# A ``string`` key column whose chunks hold more than 2 GiB in all, which one
# ``string`` array cannot (32-bit offsets). Each chunk is the same 32 MiB array, so
# the table itself holds 32 MiB of text.
_CHUNK_BYTES = 32 * 1024 * 1024
_CHUNKS_ABOVE_2_GIB = 65


def _wide_string_key(first: pa.Array[Any] | None = None) -> pa.ChunkedArray[Any]:
    chunk = pa.array(["x" * _CHUNK_BYTES], pa.string())
    chunks = [chunk] * _CHUNKS_ABOVE_2_GIB
    return pa.chunked_array(chunks if first is None else [first, *chunks])


def _keyed_source(key: pa.ChunkedArray[Any]) -> ArrowTableSource:
    table = pa.Table.from_arrays(
        [
            key,
            pa.chunked_array([pa.array(range(len(key)), pa.int64())]),
            pa.chunked_array([pa.array([1] * len(key), pa.int64())]),
        ],
        names=["key", "part", "value"],
    )
    assert table.column("key").nbytes > 2**31
    return ArrowTableSource(
        table,
        tag_columns=["key", "part"],
        tag_only_columns=True,
        record_id_columns=["key", "part"],
    )


def _record_ids(source: ArrowTableSource) -> list[str]:
    table = source.as_table(columns={"system_tags": True})
    [name] = [
        c
        for c in table.column_names
        if c.startswith(constants.SYSTEM_TAG_RECORD_ID_PREFIX)
    ]
    return cast("list[str]", table.column(name).to_pylist())


class TestStringKeyAbove2GiB:
    """A ``string`` key column above 2 GiB across its chunks is read as on main."""

    def test_a_null_key_is_refused_as_by_the_per_row_form(self) -> None:
        # Overflowed concatenating the key's chunks (ArrowInvalid) before the null
        # was found.
        with pytest.raises(RowIdentifierError) as error:
            _ = _keyed_source(_wide_string_key(pa.array([None], pa.string())))
        assert str(error.value) == (
            "key column 'key' is null in row 0: a key value identifies the row and "
            "cannot be null"
        )

    def test_the_key_columns_combine_and_take_without_overflow(self) -> None:
        # The helper the vectorized form reads the keys through: a narrow string
        # column comes back as ``large_string``, with every chunk and value kept, so
        # combining it or taking rows from it never needs 32-bit offsets.
        key = _wide_string_key()
        table = pa.Table.from_arrays(
            [key, pa.chunked_array([pa.array(range(len(key)), pa.int64())])],
            names=["key", "part"],
        )
        keys = _wide_key_columns(table, ["part", "key", "part"])
        assert keys.column_names == ["part", "key"]
        assert keys.schema.field("key").type == pa.large_string()
        assert keys.column("key").num_chunks == key.num_chunks
        taken = keys.take(pa.array([0, len(key) - 1]))
        assert taken.column("key").to_pylist() == ["x" * _CHUNK_BYTES] * 2


_LARGE_MEMORY = pytest.mark.skipif(
    os.environ.get("ORCAPOD_LARGE_MEMORY_TESTS") != "1",
    reason="builds several GiB of key text; set ORCAPOD_LARGE_MEMORY_TESTS=1",
)


@_LARGE_MEMORY
class TestStringKeyAbove2GiBLarge:
    """The same key column read in full: several GiB of identifiers."""

    def test_a_valid_key_gives_the_per_row_identifiers(self) -> None:
        # Overflowed concatenating the key's chunks (ArrowInvalid).
        source = _keyed_source(_wide_string_key())
        assert _record_ids(source) == [
            key_row_identifier([("key", "x" * _CHUNK_BYTES), ("part", i)])
            for i in range(_CHUNKS_ABOVE_2_GIB)
        ]

    def test_a_key_that_json_escapes_is_written_by_the_per_row_form(self) -> None:
        # The escaped rows are taken from the key columns: taking from the narrow
        # column overflowed too.
        source = _keyed_source(_wide_string_key(pa.array(['a"b'], pa.string())))
        ids = _record_ids(source)
        assert ids[0] == key_row_identifier([("key", 'a"b'), ("part", 0)])
        assert ids[-1] == key_row_identifier(
            [("key", "x" * _CHUNK_BYTES), ("part", _CHUNKS_ABOVE_2_GIB)]
        )
