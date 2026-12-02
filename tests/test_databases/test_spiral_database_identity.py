"""writable SpiralDB database table names and their identity record (ITL-1837; spec ITL-1446 round 2).

The name rule itself, digest and hint, is main's shared one (``test_store_table_names.py``);
these tests cover SpiralDB's budget of it and the record in a table's metadata.
"""

from __future__ import annotations

import hashlib
import json
import random
import re
from collections.abc import Sequence
from typing import overload

import pyarrow as pa
import pytest

from orcapod.databases import spiral_database_codec
from orcapod.databases import spiral_database_identity as names
from orcapod.databases import store_table_names

H = "0123456789abcdef" * 4
RESULT = ("my_fn", H, "v0", "python.function.v1", "rev1", "rdb_v1")
PIPELINE = ("my_fn", H, "v0", "python.function.v1", f"schema:{H}", "pdb_v2")
NAME = re.compile(r"^o1_[a-z0-9_]{1,96}_[0-9a-f]{64}$")


def test_the_digest_is_sha256_of_the_canonical_json_of_the_components() -> None:
    """The digest is SHA-256 of the canonical JSON array of the components, ending the name."""
    expected = hashlib.sha256(
        json.dumps(list(RESULT), ensure_ascii=False, separators=(",", ":")).encode()
    ).hexdigest()
    assert store_table_names.store_table_digest(RESULT) == expected
    assert names.spiral_table_name(RESULT).endswith("_" + expected)


@pytest.mark.parametrize("path", [RESULT, PIPELINE, ("a",), ("É" * 300, "x" * 500)])
def test_a_name_is_short_and_plain(path: tuple[str, ...]) -> None:
    """A name is ``o1_<hint>_<64 hex>``, within 164 characters, for short and long
    paths.
    """
    name = names.spiral_table_name(path)
    assert NAME.match(name), name
    assert len(name) <= 3 + 96 + 1 + 64 <= 255


def test_the_hint_keeps_lower_case_letters_and_digits() -> None:
    """The hint maps one character to one and is cut to 96 characters."""
    assert (
        store_table_names.table_name_hint(("My-Fn", "v0", "schema:AB"), hint_length=96)
        == "my_fn_v0_schema_ab"
    )
    # one character to one: each other character, the separator included, is one '_'
    assert store_table_names.table_name_hint(("é", "a/b"), hint_length=96) == "__a_b"
    assert store_table_names.table_name_hint(("é", "z"), hint_length=96) == "__z"
    assert len(names.spiral_table_name(("x" * 200,))) - len("o1__") - 64 == 96


def test_the_name_is_deterministic_and_depends_on_every_component_and_its_order() -> (
    None
):
    """A name follows every component and their order, and nothing else."""
    assert names.spiral_table_name(RESULT) == names.spiral_table_name(list(RESULT))
    assert names.spiral_table_name(RESULT) != names.spiral_table_name(RESULT[::-1])
    for i in range(len(RESULT)):
        changed = RESULT[:i] + (RESULT[i] + "x",) + RESULT[i + 1 :]
        assert names.spiral_table_name(changed) != names.spiral_table_name(RESULT)


def test_components_are_kept_apart() -> None:
    # Paths whose joined text or hint agree still get different names.
    """Paths whose joined text or hint agree still get different names."""
    pairs = [
        (("a", "b"), ("a/b",)),
        (("a_b",), ("a-b",)),
        (("ab", "c"), ("a", "bc")),
        (("A",), ("a",)),
        (("x",), ("x", "")),
    ]
    for left, right in pairs:
        assert names.spiral_table_name(left) != names.spiral_table_name(right)


def test_no_two_of_many_adversarial_paths_share_a_name() -> None:
    """No two of 20,000 adversarial paths share a name."""
    rng = random.Random(1495)
    alphabet = "aA0_-./:é \x00 "
    seen: dict[str, tuple[str, ...]] = {}
    for _ in range(20_000):
        path = tuple(
            "".join(rng.choice(alphabet) for _ in range(rng.randint(0, 4)))
            for _ in range(rng.randint(1, 3))
        )
        name = names.spiral_table_name(path)
        assert seen.setdefault(name, path) == path


@pytest.mark.parametrize(
    ("path", "prefix"),
    [
        (RESULT, ()),
        (RESULT, ("my_fn",)),
        (RESULT, RESULT[:3]),
        (RESULT, RESULT),
        (("side_effects", "My Pod", H, "tdb_v1"), ("side_effects", "My Pod")),
        (("f" * 120, H, "rdb_v1"), ("f" * 120,)),
        (("f" * 60, "g" * 60, "rdb_v1"), ("f" * 60,)),
    ],
)
def test_a_table_under_a_prefix_has_the_prefix_s_name_prefix(
    path: tuple[str, ...], prefix: tuple[str, ...]
) -> None:
    """Every table under a path prefix has the prefix's name prefix, also past 96
    characters.
    """
    assert names.spiral_table_name(path).startswith(
        names.spiral_table_name_prefix(prefix)
    )


def test_the_name_prefix_of_nothing_is_every_database_table() -> None:
    """The name prefix of the empty path prefix is the one every database table has."""
    assert names.spiral_table_name_prefix(()) == "o1_"


@pytest.mark.parametrize("path", [(), ("a", 1), ("\ud800",)])
def test_a_path_that_cannot_be_named_is_refused(path: tuple[object, ...]) -> None:
    """An empty path, a component that is not text and one that is not UTF-8 are refused."""
    with pytest.raises(ValueError, match="path"):
        _ = names.spiral_table_name(path)  # pyright: ignore[reportArgumentType]  # refused on purpose


def test_the_metadata_record() -> None:
    """A table's record holds its format, path, layout and data context, and reads
    back.
    """
    record = names.table_identity_metadata(PIPELINE, "std:v1:default")
    assert record == {
        "orcapod.table_format": b"orcapod.spiral_database.draft",
        "orcapod.path": json.dumps(
            list(PIPELINE), ensure_ascii=False, separators=(",", ":")
        ).encode(),
        "orcapod.layout": b"pdb_v2",
        "orcapod.data_context": b"std:v1:default",
    }
    found = names.read_table_identity_metadata(record)
    assert found == names.TableRecord(PIPELINE, "pdb_v2", "std:v1:default")
    assert found is not None
    names.require_table_path(found, PIPELINE)


def test_every_entry_fits_the_service_s_entry_limit() -> None:
    """Every entry of a record fits SpiralDB's entry limit; a longer path is refused."""
    # The JSON of a one-component path is the component and 4 bytes: ``["..."]``.
    longest = ("x" * (8192 - len("orcapod.path") - 4),)
    record = names.table_identity_metadata(longest, "std:v1:default")
    assert all(len(k.encode()) + len(v) <= 8192 for k, v in record.items())
    with pytest.raises(ValueError, match="8192"):
        _ = names.table_identity_metadata((longest[0] + "x",), "std:v1:default")


def test_a_valid_component_can_still_be_too_long_for_the_identity_record() -> None:
    """A component inside the path syntax is refused by the identity record's entry
    limit, not by the syntax: the manifest, which is chunked, still keeps it."""
    path = ("x" * 8192, "rdb_v1")
    assert store_table_names.require_store_path_domain(path) == path
    manifest = spiral_database_codec.new_manifest(path, "k", _schema())
    entries = spiral_database_codec.manifest_entries(manifest)
    assert spiral_database_codec.read_manifest(entries, path) == manifest
    with pytest.raises(
        ValueError, match="'orcapod.path' is 8217 bytes, over SpiralDB's 8192"
    ):
        _ = names.table_identity_metadata(path, "std:v1:default")


def test_a_table_without_orcapod_metadata_is_unmarked() -> None:
    """A table with none of the record's entries is unmarked."""
    assert names.read_table_identity_metadata({}) is None
    assert names.read_table_identity_metadata({"someone.else": b"1"}) is None


@pytest.mark.parametrize(
    "change",
    [
        {"orcapod.table_format": b"orcapod.spiral_database.v1"},
        {"orcapod.path": b"not json"},
        {"orcapod.path": b'{"a": 1}'},
        {"orcapod.path": b"[]"},
        {"orcapod.path": b'["a", 1]'},
        {"orcapod.layout": b"odb_v1"},
        {"orcapod.data_context": b""},
        {"orcapod.path": b"\xff"},
    ],
)
def test_a_record_that_is_not_this_database_s_is_refused(
    change: dict[str, bytes],
) -> None:
    """A record of another format, or with an unreadable or inconsistent entry, is
    refused.
    """
    record = {**names.table_identity_metadata(PIPELINE, "std:v1:default"), **change}
    with pytest.raises(names.SpiralTableCollisionError):
        _ = names.read_table_identity_metadata(record)


@pytest.mark.parametrize(
    "missing",
    ["orcapod.table_format", "orcapod.path", "orcapod.layout", "orcapod.data_context"],
)
def test_a_partial_record_is_refused(missing: str) -> None:
    """A record lacking one of its entries is refused."""
    record = names.table_identity_metadata(PIPELINE, "std:v1:default")
    del record[missing]
    with pytest.raises(names.SpiralTableCollisionError):
        _ = names.read_table_identity_metadata(record)


def test_a_table_of_another_path_under_the_name_is_refused() -> None:
    """A record of another path than the one looked up is refused, naming it."""
    found = names.read_table_identity_metadata(
        names.table_identity_metadata(RESULT, "std:v1:default")
    )
    assert found is not None
    with pytest.raises(names.SpiralTableCollisionError, match="rdb_v1"):
        names.require_table_path(found, PIPELINE)


def test_a_record_with_an_entry_over_the_service_s_limit_is_refused() -> None:
    # Review of PR 589, finding 2: the data context key is the caller's text too.
    """A record entry over SpiralDB's limit is refused before any table is created."""
    with pytest.raises(ValueError, match="8192"):
        _ = names.table_identity_metadata(PIPELINE, "x" * 8192)


def test_a_recorded_path_that_writers_refuse_is_refused_on_read() -> None:
    # Review of PR 589, finding 3: JSON can spell a lone surrogate, which no writer writes.
    """A recorded path no writer writes (a lone surrogate) is refused on read."""
    record = {
        **names.table_identity_metadata(RESULT, "std:v1:default"),
        "orcapod.path": b'["\\ud800","rdb_v1"]',
    }
    with pytest.raises(names.SpiralTableCollisionError, match="UTF-8"):
        _ = names.read_table_identity_metadata(record)


def test_the_collision_message_keeps_components_apart() -> None:
    # Review of PR 589, finding 4: ("a b", ...) and ("a", "b", ...) must read
    # differently.
    """The collision message shows component lists, so different paths read
    differently.
    """
    found = names.read_table_identity_metadata(
        names.table_identity_metadata(("a b", "rdb_v1"), "std:v1:default")
    )
    assert found is not None
    with pytest.raises(names.SpiralTableCollisionError) as raised:
        names.require_table_path(found, ("a", "b", "rdb_v1"))
    assert "['a b', 'rdb_v1']" in str(raised.value)
    assert "['a', 'b', 'rdb_v1']" in str(raised.value)


@pytest.mark.parametrize(
    "path_json",
    [b"[" + b"1" * 5000 + b"]", b"[" * 2000 + b"0" + b"]" * 2000],
    ids=["a 5,000-digit integer", "2,000 nested arrays"],
)
def test_a_path_the_json_parser_refuses_is_a_collision(path_json: bytes) -> None:
    """CodeRabbit on PR 589: every unreadable record raises the collision error."""
    record = {
        **names.table_identity_metadata(RESULT, "std:v1:default"),
        "orcapod.path": path_json,
    }
    with pytest.raises(names.SpiralTableCollisionError):
        _ = names.read_table_identity_metadata(record)


def test_the_spiraldb_name_is_the_shared_rule_with_spiraldb_s_budget() -> None:
    """The name is main's shared store rule at hint 96 and the whole digest: the vector
    ``test_store_table_names.py`` pins for SpiralDB, and no rule of its own."""
    path = ("función", "数据", "rdb_v1")
    assert names.spiral_table_name(path) == (
        "o1_funci_n____rdb_v1_"
        "4c0b0f48110dc57f910431847088e2e11d05b6bf2b26c3e8dfb8dd9dabf2c43b"
    )
    assert names.spiral_table_name(path) == store_table_names.store_table_name(
        path, hint_length=96, digest_length=64
    )


def test_the_table_format_is_marked_provisional() -> None:
    """Tables are written in a draft format until the database is switched on, so a table
    of this format is told apart from one of the format eventually fixed."""
    assert names.TABLE_FORMAT.endswith(".draft")


def test_the_collision_error_names_the_table_its_caller_gives() -> None:
    """The caller that knows the table adds it; the reason stays readable on its own."""
    plain = names.SpiralTableCollisionError("its record lacks ['orcapod.path']")
    assert str(plain) == "not this database's table: its record lacks ['orcapod.path']"
    assert plain.table is None
    placed = names.SpiralTableCollisionError("x", table="p/d/o1_t")
    assert str(placed) == "table p/d/o1_t: not this database's table: x"
    assert (placed.reason, placed.table) == ("x", "p/d/o1_t")


# ------------------------------- independent review of PR 691 (10ac3d07d), round 1

_OUTSIDE = [
    (),
    ("",),
    ("base", "", "rdb_v1"),
    ("base/part", "rdb_v1"),
    ("base", "a\0b", "rdb_v1"),
    ("\udc00", "rdb_v1"),
    ("base", 1, "rdb_v1"),
]
_INSIDE = [
    ("rdb_v1",),
    ("base", "part", "rdb_v1"),
    ("run", " ", "é", '"', "\u2028", "a.b:c", "pdb_v2"),
]


def _schema() -> pa.Schema:
    return pa.schema(
        [
            pa.field(spiral_database_codec.KEY_COLUMN, pa.large_binary(), False),
            pa.field("x", pa.int64()),
        ]
    )


def _manifest_payload(path: object) -> bytes:
    """A manifest payload recording ``path``, as a writer outside the domain would."""
    body = json.loads(
        spiral_database_codec.manifest_bytes(
            spiral_database_codec.new_manifest(("ok", "rdb_v1"), "k", _schema())
        )
    )
    body["record_path"] = path
    return json.dumps(body).encode()


@pytest.mark.parametrize("path", _OUTSIDE)
def test_the_record_and_the_manifest_refuse_the_same_paths(
    path: tuple[object, ...],
) -> None:
    """Finding 2: the identity record and the manifest refuse one path domain
    (``store_table_names.require_store_path_domain``), on write and on read."""
    with pytest.raises(ValueError, match="path"):
        _ = store_table_names.require_store_path_domain(path)  # pyright: ignore[reportArgumentType]  # refused on purpose
    with pytest.raises(ValueError, match="path"):
        _ = names.table_identity_metadata(path, "std:v1:default")  # pyright: ignore[reportArgumentType]  # refused on purpose
    with pytest.raises(spiral_database_codec.UnstorableInSpiralError):
        _ = spiral_database_codec.new_manifest(path, "k", _schema())  # pyright: ignore[reportArgumentType]  # refused on purpose
    record = {
        **names.table_identity_metadata(RESULT, "std:v1:default"),
        "orcapod.path": json.dumps(list(path)).encode(),
        "orcapod.layout": (str(path[-1]) if path else "").encode("utf-8", "replace"),
    }
    with pytest.raises(names.SpiralTableCollisionError):
        _ = names.read_table_identity_metadata(record)
    with pytest.raises(spiral_database_codec.ManifestError):
        _ = spiral_database_codec.read_manifest_bytes(
            _manifest_payload(list(path)),
            path,  # pyright: ignore[reportArgumentType]  # refused on purpose
        )


@pytest.mark.parametrize("path", _INSIDE)
def test_the_record_and_the_manifest_accept_the_same_paths(
    path: tuple[str, ...],
) -> None:
    """Finding 2: a path inside the domain is written and read back by both."""
    assert store_table_names.require_store_path_domain(path) == path
    found = names.read_table_identity_metadata(
        names.table_identity_metadata(path, "std:v1:default")
    )
    assert found is not None and found.path == path
    manifest = spiral_database_codec.new_manifest(path, "k", _schema())
    entries = spiral_database_codec.manifest_entries(manifest)
    assert spiral_database_codec.read_manifest(entries, path) == manifest


# ------------------------------------- CodeRabbit review of PR 691 (216f1982d)


class _ShiftingPath(Sequence[str]):
    """A path whose last component reads as another name after its first full read."""

    def __init__(self) -> None:
        """Start with ``("base", "rdb_v1")``, read once."""
        self.reads = 0

    def __len__(self) -> int:
        """Two components."""
        return 2

    @overload
    def __getitem__(self, index: int) -> str: ...
    @overload
    def __getitem__(self, index: slice) -> Sequence[str]: ...
    def __getitem__(self, index: int | slice) -> str | Sequence[str]:
        """``rdb_v1`` as the last component on the first read, ``pdb_v2`` later."""
        if isinstance(index, slice):
            return [self[i] for i in range(2)][index]
        if index < 0:
            index += 2
        if index not in (0, 1):
            raise IndexError(index)
        if index == 0:
            return "base"
        self.reads += 1
        return "rdb_v1" if self.reads == 1 else "pdb_v2"


def test_the_layout_is_the_last_component_of_the_path_recorded() -> None:
    """Thread on spiral_database_identity.py:147: the layout is taken from the validated
    snapshot of the path, so a path that reads differently later records one path."""
    record = names.table_identity_metadata(_ShiftingPath(), "std:v1:default")
    found = names.read_table_identity_metadata(record)
    assert found is not None
    assert (found.path, found.layout) == (("base", "rdb_v1"), "rdb_v1")


def test_the_record_keeps_the_order_of_its_path_components() -> None:
    """Thread on test_spiral_database_identity.py:315: the same components in two orders
    are two recorded paths, each read back in the order given; the layout is fixed."""
    first, second = ("base", "part", "rdb_v1"), ("part", "base", "rdb_v1")
    one = names.table_identity_metadata(first, "std:v1:default")
    two = names.table_identity_metadata(second, "std:v1:default")
    assert one[names.PATH_KEY] != two[names.PATH_KEY]
    assert one[names.LAYOUT_KEY] == two[names.LAYOUT_KEY] == b"rdb_v1"
    for path, record in ((first, one), (second, two)):
        found = names.read_table_identity_metadata(record)
        assert found is not None and found.path == path


@pytest.mark.parametrize("kind", ["", "k", "é "])
def test_a_manifest_kind_is_read_as_any_utf8_text(kind: str) -> None:
    """Thread on spiral_database_codec.py:937: an empty or non-ASCII kind still reads
    back.
    """
    path = ("ok", "rdb_v1")
    manifest = spiral_database_codec.new_manifest(path, kind, _schema())
    assert (
        spiral_database_codec.read_manifest_bytes(
            spiral_database_codec.manifest_bytes(manifest), path
        )
        == manifest
    )


def test_a_manifest_kind_with_no_utf8_form_is_refused_on_read() -> None:
    """Thread on spiral_database_codec.py:937: a JSON escape can give a kind with a lone
    surrogate, which ``new_manifest`` refuses; the reader refuses it too."""
    path = ("ok", "rdb_v1")
    payload = spiral_database_codec.manifest_bytes(
        spiral_database_codec.new_manifest(path, "k", _schema())
    )
    escaped = payload.replace(b'"kind":"k"', b'"kind":"\\udc00"')
    assert escaped != payload
    with pytest.raises(spiral_database_codec.ManifestError, match="kind"):
        _ = spiral_database_codec.read_manifest_bytes(escaped, path)
