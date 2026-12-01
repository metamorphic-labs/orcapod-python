"""SpiralDB store table names and their identity record (ITL-1837; spec ITL-1446 round 2).

The name rule itself, digest and hint, is main's shared one (``test_store_table_names.py``);
these tests cover SpiralDB's budget of it and the record in a table's metadata.
"""

from __future__ import annotations

import hashlib
import json
import random
import re

import pyarrow as pa
import pytest

from orcapod.databases import spiral_store
from orcapod.databases import spiral_store_identity as names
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
    assert names.spiral_store_table_name(RESULT).endswith("_" + expected)


@pytest.mark.parametrize("path", [RESULT, PIPELINE, ("a",), ("É" * 300, "x" * 500)])
def test_a_name_is_short_and_plain(path: tuple[str, ...]) -> None:
    """A name is ``o1_<hint>_<64 hex>``, within 164 characters, for short and long paths."""
    name = names.spiral_store_table_name(path)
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
    assert len(names.spiral_store_table_name(("x" * 200,))) - len("o1__") - 64 == 96


def test_the_name_is_deterministic_and_depends_on_every_component_and_its_order() -> (
    None
):
    """A name follows every component and their order, and nothing else."""
    assert names.spiral_store_table_name(RESULT) == names.spiral_store_table_name(
        list(RESULT)
    )
    assert names.spiral_store_table_name(RESULT) != names.spiral_store_table_name(
        RESULT[::-1]
    )
    for i in range(len(RESULT)):
        changed = RESULT[:i] + (RESULT[i] + "x",) + RESULT[i + 1 :]
        assert names.spiral_store_table_name(changed) != names.spiral_store_table_name(
            RESULT
        )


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
        assert names.spiral_store_table_name(left) != names.spiral_store_table_name(
            right
        )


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
        name = names.spiral_store_table_name(path)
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
    """Every table under a path prefix has the prefix's name prefix, also past 96 characters."""
    assert names.spiral_store_table_name(path).startswith(
        names.spiral_store_table_name_prefix(prefix)
    )


def test_the_name_prefix_of_nothing_is_every_store_table() -> None:
    """The name prefix of the empty path prefix is the one every store table has."""
    assert names.spiral_store_table_name_prefix(()) == "o1_"


@pytest.mark.parametrize("path", [(), ("a", 1), ("\ud800",)])
def test_a_path_that_cannot_be_named_is_refused(path: tuple[object, ...]) -> None:
    """An empty path, a component that is not text and one that is not UTF-8 are refused."""
    with pytest.raises(ValueError, match="path"):
        _ = names.spiral_store_table_name(path)  # pyright: ignore[reportArgumentType]  # refused on purpose


def test_the_metadata_record() -> None:
    """A table's record holds its format, path, layout and data context, and reads back."""
    record = names.store_table_metadata(PIPELINE, "std:v1:default")
    assert record == {
        "orcapod.store": b"orcapod.spiral_store.draft",
        "orcapod.path": json.dumps(
            list(PIPELINE), ensure_ascii=False, separators=(",", ":")
        ).encode(),
        "orcapod.layout": b"pdb_v2",
        "orcapod.data_context": b"std:v1:default",
    }
    found = names.read_store_table_metadata(record)
    assert found == names.StoreTableRecord(PIPELINE, "pdb_v2", "std:v1:default")
    assert found is not None
    names.require_store_table_path(found, PIPELINE)


def test_every_entry_fits_the_service_s_entry_limit() -> None:
    """Every entry of a record fits SpiralDB's entry limit; a longer path is refused."""
    # The JSON of a one-component path is the component and 4 bytes: ``["..."]``.
    longest = ("x" * (8192 - len("orcapod.path") - 4),)
    record = names.store_table_metadata(longest, "std:v1:default")
    assert all(len(k.encode()) + len(v) <= 8192 for k, v in record.items())
    with pytest.raises(ValueError, match="8192"):
        _ = names.store_table_metadata((longest[0] + "x",), "std:v1:default")


def test_a_valid_component_can_still_be_too_long_for_the_identity_record() -> None:
    """A component inside the path syntax is refused by the identity record's entry
    limit, not by the syntax: the manifest, which is chunked, still keeps it."""
    path = ("x" * 8192, "rdb_v1")
    assert store_table_names.require_store_path_domain(path) == path
    manifest = spiral_store.new_manifest(path, "k", _schema())
    entries = spiral_store.manifest_entries(manifest)
    assert spiral_store.read_manifest(entries, path) == manifest
    with pytest.raises(
        ValueError, match="'orcapod.path' is 8217 bytes, over SpiralDB's 8192"
    ):
        _ = names.store_table_metadata(path, "std:v1:default")


def test_a_table_without_orcapod_metadata_is_unmarked() -> None:
    """A table with none of the record's entries is unmarked."""
    assert names.read_store_table_metadata({}) is None
    assert names.read_store_table_metadata({"someone.else": b"1"}) is None


@pytest.mark.parametrize(
    "change",
    [
        {"orcapod.store": b"orcapod.spiral_store.v1"},
        {"orcapod.path": b"not json"},
        {"orcapod.path": b'{"a": 1}'},
        {"orcapod.path": b"[]"},
        {"orcapod.path": b'["a", 1]'},
        {"orcapod.layout": b"odb_v1"},
        {"orcapod.data_context": b""},
        {"orcapod.path": b"\xff"},
    ],
)
def test_a_record_that_is_not_this_store_s_is_refused(change: dict[str, bytes]) -> None:
    """A record of another format, or with an unreadable or inconsistent entry, is refused."""
    record = {**names.store_table_metadata(PIPELINE, "std:v1:default"), **change}
    with pytest.raises(names.SpiralStoreTableCollisionError):
        _ = names.read_store_table_metadata(record)


@pytest.mark.parametrize(
    "missing",
    ["orcapod.store", "orcapod.path", "orcapod.layout", "orcapod.data_context"],
)
def test_a_partial_record_is_refused(missing: str) -> None:
    """A record lacking one of its entries is refused."""
    record = names.store_table_metadata(PIPELINE, "std:v1:default")
    del record[missing]
    with pytest.raises(names.SpiralStoreTableCollisionError):
        _ = names.read_store_table_metadata(record)


def test_a_table_of_another_path_under_the_name_is_refused() -> None:
    """A record of another path than the one looked up is refused, naming it."""
    found = names.read_store_table_metadata(
        names.store_table_metadata(RESULT, "std:v1:default")
    )
    assert found is not None
    with pytest.raises(names.SpiralStoreTableCollisionError, match="rdb_v1"):
        names.require_store_table_path(found, PIPELINE)


def test_a_record_with_an_entry_over_the_service_s_limit_is_refused() -> None:
    # Review of PR 589, finding 2: the data context key is the caller's text too.
    """A record entry over SpiralDB's limit is refused before any table is created."""
    with pytest.raises(ValueError, match="8192"):
        _ = names.store_table_metadata(PIPELINE, "x" * 8192)


def test_a_recorded_path_that_writers_refuse_is_refused_on_read() -> None:
    # Review of PR 589, finding 3: JSON can spell a lone surrogate, which no writer writes.
    """A recorded path no writer writes (a lone surrogate) is refused on read."""
    record = {
        **names.store_table_metadata(RESULT, "std:v1:default"),
        "orcapod.path": b'["\\ud800","rdb_v1"]',
    }
    with pytest.raises(names.SpiralStoreTableCollisionError, match="UTF-8"):
        _ = names.read_store_table_metadata(record)


def test_the_collision_message_keeps_components_apart() -> None:
    # Review of PR 589, finding 4: ("a b", ...) and ("a", "b", ...) must read differently.
    """The collision message shows component lists, so different paths read differently."""
    found = names.read_store_table_metadata(
        names.store_table_metadata(("a b", "rdb_v1"), "std:v1:default")
    )
    assert found is not None
    with pytest.raises(names.SpiralStoreTableCollisionError) as raised:
        names.require_store_table_path(found, ("a", "b", "rdb_v1"))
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
        **names.store_table_metadata(RESULT, "std:v1:default"),
        "orcapod.path": path_json,
    }
    with pytest.raises(names.SpiralStoreTableCollisionError):
        _ = names.read_store_table_metadata(record)


def test_the_spiraldb_name_is_the_shared_rule_with_spiraldb_s_budget() -> None:
    """The name is main's shared store rule at hint 96 and the whole digest: the vector
    ``test_store_table_names.py`` pins for SpiralDB, and no rule of its own."""
    path = ("función", "数据", "rdb_v1")
    assert names.spiral_store_table_name(path) == (
        "o1_funci_n____rdb_v1_"
        "4c0b0f48110dc57f910431847088e2e11d05b6bf2b26c3e8dfb8dd9dabf2c43b"
    )
    assert names.spiral_store_table_name(path) == store_table_names.store_table_name(
        path, hint_length=96, digest_length=64
    )


def test_the_store_format_is_marked_provisional() -> None:
    """Tables are written in a draft format until the store is switched on, so a table
    of this format is told apart from one of the format eventually fixed."""
    assert names.STORE_FORMAT.endswith(".draft")


def test_the_collision_error_names_the_table_its_caller_gives() -> None:
    """The caller that knows the table adds it; the reason stays readable on its own."""
    plain = names.SpiralStoreTableCollisionError("its record lacks ['orcapod.path']")
    assert str(plain) == "not this store's table: its record lacks ['orcapod.path']"
    assert plain.table is None
    placed = names.SpiralStoreTableCollisionError("x", table="p/d/o1_t")
    assert str(placed) == "table p/d/o1_t: not this store's table: x"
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
            pa.field(spiral_store.KEY_COLUMN, pa.large_binary(), False),
            pa.field("x", pa.int64()),
        ]
    )


def _manifest_payload(path: object) -> bytes:
    """A manifest payload recording ``path``, as a writer outside the domain would."""
    body = json.loads(
        spiral_store.manifest_bytes(
            spiral_store.new_manifest(("ok", "rdb_v1"), "k", _schema())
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
        _ = names.store_table_metadata(path, "std:v1:default")  # pyright: ignore[reportArgumentType]  # refused on purpose
    with pytest.raises(spiral_store.UnstorableInSpiralError):
        _ = spiral_store.new_manifest(path, "k", _schema())  # pyright: ignore[reportArgumentType]  # refused on purpose
    record = {
        **names.store_table_metadata(RESULT, "std:v1:default"),
        "orcapod.path": json.dumps(list(path)).encode(),
        "orcapod.layout": (str(path[-1]) if path else "").encode("utf-8", "replace"),
    }
    with pytest.raises(names.SpiralStoreTableCollisionError):
        _ = names.read_store_table_metadata(record)
    with pytest.raises(spiral_store.ManifestError):
        _ = spiral_store.read_manifest_bytes(_manifest_payload(list(path)), path)  # pyright: ignore[reportArgumentType]  # refused on purpose


@pytest.mark.parametrize("path", _INSIDE)
def test_the_record_and_the_manifest_accept_the_same_paths(
    path: tuple[str, ...],
) -> None:
    """Finding 2: a path inside the domain is written and read back by both."""
    assert store_table_names.require_store_path_domain(path) == path
    found = names.read_store_table_metadata(
        names.store_table_metadata(path, "std:v1:default")
    )
    assert found is not None and found.path == path
    manifest = spiral_store.new_manifest(path, "k", _schema())
    entries = spiral_store.manifest_entries(manifest)
    assert spiral_store.read_manifest(entries, path) == manifest
