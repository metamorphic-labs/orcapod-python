"""The output check screens large flat lists of builtin scalars (ITL-2132).

The check of a returned value against its declared type is a convenience and must stay
cheap (developer decisions ITL-2132-OUTPUT-CHECK-LIMIT and ITL-2132-NARROW): a returned
exact ``list`` of more than ``ELEMENT_CHECK_LIMIT`` elements declared a list of an exact
builtin scalar type, or of a ``Literal`` of builtin members, is screened at C speed
instead of walked. Every other value takes the full check, unchanged. The regression
tests of every review round of PR 740 are kept here: each value is refused as before
ITL-2132, with the error of a short list, on both stream paths where they run a pod.
Widening the fast path is ITL-2181.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import enum
import random
import time
import tracemalloc
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import numpy as np
import pytest

from orcapod import File, errors, function_pod
from orcapod.contexts import get_default_context
from orcapod.semantic_types import output_conformance
from orcapod.sources import DictSource
from orcapod.utils.tensor_conversions import tensor_conversions
from orcapod.semantic_types.output_conformance import (
    ELEMENT_CHECK_LIMIT,
    check_conformance,
)

from .test_output_conformance import make_pod, make_source


@dataclass
class Count:
    """An object with an integer field."""

    count: int


@dataclass
class Trace:
    """An object holding a list of floats."""

    values: list[float]


@dataclass
class Counts:
    """An object holding a list of objects."""

    items: list[Count]


def _padding(element: Any) -> list[Any]:
    """Enough conforming elements to take a container past the limit."""
    return [element] * ELEMENT_CHECK_LIMIT


def _refusal(declared: Any, value: Any) -> errors.OutputTypeError:
    """Run a pod declared ``-> declared`` returning ``value``; return its refusal."""
    pod = make_pod(declared, value, name="fn")
    with pytest.raises(errors.OutputTypeError) as info:
        list(pod.pod(make_source()).iter_data())
    return info.value


def test_the_limit_is_ten() -> None:
    """The limit is a fixed, named value (developer decision, ITL-2132)."""
    assert ELEMENT_CHECK_LIMIT == 10


# (declared type, a short value with a wrong element, the same made long). The wrong
# element is placed first, or at the same index, so both report the same path.
SCREENED = [
    pytest.param(list[int], [1, 1.5], [1, 1.5, *_padding(1)], id="float-in-list-int"),
    pytest.param(list[int], [1, None], [1, None, *_padding(1)], id="none-in-list-int"),
    pytest.param(
        list[float], [1.0, 2], [1.0, 2, *_padding(1.0)], id="int-in-list-float"
    ),
    pytest.param(
        list[float], [1.0, True], [1.0, True, *_padding(1.0)], id="bool-in-list-float"
    ),
    pytest.param(list[str], ["a", 3], ["a", 3, *_padding("a")], id="int-in-list-str"),
    pytest.param(
        list[bool], [True, 1], [True, 1, *_padding(True)], id="int-in-list-bool"
    ),
    pytest.param(
        list[int | None],
        [None, 1.5],
        [None, 1.5, *_padding(1)],
        id="float-in-list-optional-int",
    ),
    pytest.param(
        list[np.float32],
        [np.float32(1), 1.0],
        [np.float32(1), 1.0, *_padding(np.float32(1))],
        id="narrowing-in-list-np-float32",
    ),
    pytest.param(
        list[dt.date],
        [dt.date(2026, 1, 1), "2026-01-01"],
        [dt.date(2026, 1, 1), "2026-01-01", *_padding(dt.date(2026, 1, 1))],
        id="str-in-list-date",
    ),
    pytest.param(
        set[int],
        {1.5},
        {1.5, *range(ELEMENT_CHECK_LIMIT)},
        id="float-in-set-int",
    ),
    pytest.param(
        dict[str, int],
        {"a": 1.5},
        {"a": 1.5, **{str(i): i for i in range(ELEMENT_CHECK_LIMIT)}},
        id="float-value-in-dict",
    ),
    pytest.param(
        dict[int, str],
        {1.5: "a"},
        {1.5: "a", **{i: "a" for i in range(ELEMENT_CHECK_LIMIT)}},
        id="float-key-in-dict",
    ),
    pytest.param(
        list[Literal["yes", "no"]],
        ["yes", "maybe"],
        ["yes", "maybe", *_padding("no")],
        id="value-outside-literal",
    ),
    pytest.param(
        list[Literal[1, 2]],
        [1, True],
        [1, True, *_padding(2)],
        id="bool-for-int-literal",
    ),
    pytest.param(
        list[Literal["yes"] | None],
        [None, "no"],
        [None, "no", *_padding("yes")],
        id="value-outside-optional-literal",
    ),
    pytest.param(
        list[Literal["yes"]],
        ["yes", ["yes"]],
        ["yes", ["yes"], *_padding("yes")],
        id="unhashable-for-literal",
    ),
    pytest.param(
        list[Literal["a"]],
        ["a", memoryview(bytearray(b"a"))],
        ["a", memoryview(bytearray(b"a")), *_padding("a")],
        id="writable-memoryview-for-literal",
    ),
]


@pytest.mark.parametrize(("declared", "short", "long"), SCREENED)
def test_a_wrong_scalar_in_a_large_container_is_refused_as_in_a_short_one(
    declared: Any, short: Any, long: Any
) -> None:
    """A large container with a wrong scalar element is refused with the error and hint
    a short container gets: a flat list's screen sends it to the full check, and every
    other container takes the full check."""
    assert len(short) <= ELEMENT_CHECK_LIMIT < len(long)
    short_error = _refusal(declared, short)
    long_error = _refusal(declared, long)
    assert str(long_error) == str(short_error)
    assert long_error.hint == short_error.hint


def test_a_wrong_scalar_deep_in_a_large_list_is_refused_with_its_path() -> None:
    """A large list of floats inside an object inside a short list takes the full
    check, and its wrong element is reported with its path."""
    values = [0.5] * (ELEMENT_CHECK_LIMIT + 5)
    values[7] = 2
    error = _refusal(list[Trace], [Trace([0.5]), Trace(values)])
    assert "[1].values[7] is int, expected float" in str(error)


@pytest.mark.parametrize(
    ("declared", "value"),
    [
        pytest.param(list[int], list(range(50)), id="list-int"),
        pytest.param(list[int], [True, *range(50)], id="bool-for-int-walked"),
        pytest.param(list[float | None], [None, *_padding(0.5)], id="optional"),
        pytest.param(set[str], {str(i) for i in range(50)}, id="set-str"),
        pytest.param(
            list[Literal["yes", "no"] | None],
            ["yes", None, *_padding("no")],
            id="literal",
        ),
        pytest.param(dict[str, float], {str(i): 0.5 for i in range(50)}, id="dict"),
        pytest.param(
            list[list[int] | None], [None, *_padding([1, 2])], id="nested-list"
        ),
        pytest.param(
            list[dict[int, set[str]]],
            [{1: {"a"}}, *_padding({2: {"b", "c"}})],
            id="nested-dict-set",
        ),
        pytest.param(
            list[dt.date],
            [dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)] * 20,
            id="subclass-walked",
        ),
    ],
)
def test_a_conforming_large_container_is_accepted(declared: Any, value: Any) -> None:
    """Conforming elements pass, also those of an accepted subclass type, which the
    screen does not list and the full check accepts."""
    converter = get_default_context().type_converter
    assert check_conformance(value, declared, converter) is None  # pyright: ignore[reportArgumentType]


def test_a_large_list_of_objects_is_walked() -> None:
    """Objects in a large list take the full check, so a wrong field is refused as in
    a short list (review of 27e5a1174)."""
    converter = get_default_context().type_converter
    wrong = Count(count=1.5)  # pyright: ignore[reportArgumentType]  # the wrong field type is the point of the test
    short = check_conformance([wrong], list[Count], converter)  # pyright: ignore[reportArgumentType]
    long = check_conformance([wrong, *_padding(Count(1))], list[Count], converter)  # pyright: ignore[reportArgumentType]
    assert short is not None
    assert long is not None
    assert long.describe() == short.describe() == "[0].count is float, expected int"


def test_a_large_list_of_objects_at_depth_is_walked() -> None:
    """A large list inside an object inside a short list is walked too."""
    converter = get_default_context().type_converter
    wrong = Count(count=1.5)  # pyright: ignore[reportArgumentType]  # the wrong field type is the point of the test
    long = [Counts([wrong, *_padding(Count(1))])]
    mismatch = check_conformance(long, list[Counts], converter)  # pyright: ignore[reportArgumentType]
    assert mismatch is not None
    assert mismatch.describe() == "[0].items[0].count is float, expected int"


@pytest.mark.parametrize("path", ["sync", "async"])
def test_a_float_in_a_list_of_ints_in_a_large_list_is_refused(path: str) -> None:
    """An inner list of ``int`` in a large list takes the full check: a ``float`` in it
    is refused as in a short list, never stored truncated (``1.5`` as ``1``)."""
    short = _refusal_on(
        path, make_pod(list[list[int]], [[1.5]], name="fn"), make_source()
    )
    long = _refusal_on(
        path,
        make_pod(list[list[int]], [[1.5], *_padding([1])], name="fn"),
        make_source(),
    )
    assert "[0][0] is float, expected int" in str(short)
    assert str(long) == str(short)


@pytest.mark.parametrize("path", ["sync", "async"])
def test_distinct_float_keys_of_an_int_dict_in_a_large_list_are_refused(
    path: str,
) -> None:
    """A dict declared with ``int`` keys inside a large list takes the full check: the
    distinct keys ``1.1`` and ``1.9`` are refused as in a short list, never stored as
    one key ``1`` with an entry lost (review of cefef6171)."""
    declared = list[dict[int, str]]
    wrong = {1.1: "a", 1.9: "b"}
    short = _refusal_on(path, make_pod(declared, [wrong], name="fn"), make_source())
    long = _refusal_on(
        path,
        make_pod(declared, [wrong, *_padding({1: "x"})], name="fn"),
        make_source(),
    )
    assert ".keys() is float, expected int" in str(short)
    assert str(long) == str(short)


class _IntList(list[Any]):
    """A list subclass."""


@pytest.mark.parametrize("path", ["sync", "async"])
def test_a_list_subclass_inside_a_large_list_is_walked(path: str) -> None:
    """An inner list of a subclass of ``list`` in a large list takes the full check, so
    a ``float`` in it is refused as in a short list (review of cefef6171)."""
    wrong = _IntList([1.5])
    short = _refusal_on(
        path, make_pod(list[list[int]], [wrong], name="fn"), make_source()
    )
    long = _refusal_on(
        path,
        make_pod(list[list[int]], [wrong, *_padding([1])], name="fn"),
        make_source(),
    )
    assert "[0][0] is float, expected int" in str(short)
    assert str(long) == str(short)


def test_storage_refuses_a_text_field_of_an_object_in_a_large_list() -> None:
    """A text field of an object in a large list is refused by the full check, with the
    error of a short list."""
    wrong = Count(count="x")  # pyright: ignore[reportArgumentType]  # the wrong field type is the point of the test
    short_error = _refusal(list[Count], [wrong])
    long_error = _refusal(list[Count], [wrong, *_padding(Count(1))])
    assert "[0].count is str, expected int" in str(short_error)
    assert str(long_error) == str(short_error)


def test_a_large_flat_list_of_floats_is_screened_without_the_full_check(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """250,000 floats: the full check is not called at all (it took about 0.18 s
    before ITL-2132); 500 objects of 500 floats each take the full check, every
    element walked, as before."""
    calls = 0
    original = output_conformance._Checker.check  # pyright: ignore[reportPrivateUsage]

    def counting(self: Any, value: object, declared: object) -> Any:
        nonlocal calls
        calls += 1
        return original(self, value, declared)

    monkeypatch.setattr(output_conformance._Checker, "check", counting)  # pyright: ignore[reportPrivateUsage]
    rng = random.Random(0)
    converter = get_default_context().type_converter
    flat = [rng.random() for _ in range(250_000)]
    assert check_conformance(flat, list[float], converter) is None  # pyright: ignore[reportArgumentType]
    assert calls == 0
    value = [Trace([rng.random() for _ in range(500)]) for _ in range(500)]
    assert check_conformance(value, list[Trace], converter) is None  # pyright: ignore[reportArgumentType]
    assert calls == 1 + 500 * (2 + 500)


class _ShowsOtherItems(dict[str, Any]):
    """A dict whose keys and values differ from what its items give.

    Storage reads ``items()``; the screen must not read a view that disagrees.
    """

    def items(self) -> Any:  # pyright: ignore[reportImplicitOverride]
        return [(key, "out-of-domain") for key in self]


def test_a_large_dict_subclass_is_walked_through_its_items() -> None:
    """A dict subclass is not screened: its entries are walked through ``items()``,
    as storage reads them, so a value outside the declared ``Literal`` is refused."""
    value = _ShowsOtherItems({str(i): "yes" for i in range(ELEMENT_CHECK_LIMIT + 1)})
    error = _refusal(dict[str, Literal["yes"]], value)
    assert "[*] is str, expected" in str(error)


class _UnhashableMeta(type):
    """A metaclass whose classes cannot be hashed."""

    __hash__ = None  # pyright: ignore[reportAssignmentType]


class _UnhashableClass(metaclass=_UnhashableMeta):
    """A class that cannot be put in a set."""


def test_an_element_whose_class_cannot_be_hashed_is_refused_in_a_large_list() -> None:
    """The flat-list screen falls back to the full check on any failure, so an element
    whose class cannot be hashed gets an ``OutputTypeError``, not a raw ``TypeError``."""
    short_error = _refusal(list[int], [1, _UnhashableClass()])
    long_error = _refusal(list[int], [1, _UnhashableClass(), *_padding(1)])
    assert str(long_error) == str(short_error)


class _KeysRaise(dict[str, Any]):
    """A dict whose ``keys()`` raises; its ``items()`` are valid."""

    def keys(self) -> Any:  # pyright: ignore[reportImplicitOverride]
        raise RuntimeError("keys() is not available")


class _LenRaisesList(list[Any]):
    """A list whose ``len()`` raises."""

    def __len__(self) -> int:  # pyright: ignore[reportImplicitOverride]
        raise RuntimeError("len() is not available")


class _LenRaisesSet(set[Any]):
    """A set whose ``len()`` raises."""

    def __len__(self) -> int:  # pyright: ignore[reportImplicitOverride]
        raise RuntimeError("len() is not available")


def _mismatch_text(value: Any, declared: Any) -> str | None:
    """The check's description of ``value`` against ``declared``, or None."""
    converter = get_default_context().type_converter
    mismatch = check_conformance(value, declared, converter)  # pyright: ignore[reportArgumentType]
    return None if mismatch is None else str(mismatch.describe())


@pytest.mark.parametrize("size", [ELEMENT_CHECK_LIMIT, ELEMENT_CHECK_LIMIT + 1])
def test_a_dict_subclass_whose_keys_raise_is_walked_at_any_size(size: int) -> None:
    """A dict subclass is walked through ``items()`` before any view is read, so one
    whose ``keys()`` raises is checked at 11 entries exactly as at 10."""
    good = _KeysRaise({str(i): "yes" for i in range(size)})
    assert _mismatch_text(good, dict[str, Literal["yes"]]) is None
    bad = _KeysRaise({"x": "no", **{str(i): "yes" for i in range(size - 1)}})
    assert _mismatch_text(bad, dict[str, Literal["yes"]]) == (
        "[*] is str, expected Literal['yes']"
    )


@pytest.mark.parametrize("container", [_LenRaisesList, _LenRaisesSet])
@pytest.mark.parametrize("size", [ELEMENT_CHECK_LIMIT, ELEMENT_CHECK_LIMIT + 1])
def test_a_list_or_set_subclass_is_walked_without_taking_its_length(
    container: type, size: int
) -> None:
    """A list or set subclass is walked before its length is read, so one whose
    ``len()`` raises is checked at 11 elements exactly as at 10."""
    declared = list[int] if container is _LenRaisesList else set[int]
    assert _mismatch_text(container(range(size)), declared) is None
    bad = container([1.5, *range(size - 1)])
    text = _mismatch_text(bad, declared)
    assert text is not None
    assert text.endswith("is float, expected int")


class _EqualToIntMeta(type):
    """A metaclass whose classes compare and hash equal to ``int`` and ``str``."""

    def __eq__(cls, other: object) -> bool:
        return other in (int, str) or type.__eq__(cls, other)

    def __hash__(cls) -> int:
        return hash(int)


class _LooksLikeInt(metaclass=_EqualToIntMeta):
    """A class that compares equal to ``int`` but is not ``int``."""

    def __eq__(self, other: object) -> bool:
        return other == "yes" or other == 1

    def __hash__(self) -> int:
        return hash(1)


@pytest.mark.parametrize(
    ("declared", "padding"),
    [
        pytest.param(list[int], 1, id="scalar-screen"),
        pytest.param(list[Literal[1]], 1, id="literal-screen"),
    ],
)
def test_the_screen_compares_element_classes_by_identity(
    declared: Any, padding: Any
) -> None:
    """An element whose class only compares equal to the declared class is not
    passed by the screen: it is walked and refused, as in a short list."""
    short = _mismatch_text([padding, _LooksLikeInt()], declared)
    long = _mismatch_text([padding, _LooksLikeInt(), *_padding(padding)], declared)
    assert short is not None
    assert long == short


class _CountsHashes:
    """An element that counts how often it is hashed."""

    hashed = 0

    def __hash__(self) -> int:  # pyright: ignore[reportImplicitOverride]
        _CountsHashes.hashed += 1
        return 0


def test_the_literal_screen_stops_at_the_first_element_outside_the_domain() -> None:
    """The ``Literal`` screen stops at the first element outside the declared domain:
    an invalid large output costs one element, not work and memory over all of
    them, before the walk reports it. An element of another class is refused by its
    class, before any element is hashed."""
    _CountsHashes.hashed = 0
    elements = [_CountsHashes() for _ in range(1000)]
    assert not output_conformance._flat_list_passes(elements, list[Literal["yes"]])  # pyright: ignore[reportPrivateUsage]
    assert _CountsHashes.hashed == 0


class _MutatesOnHash:
    """An element whose ``__hash__`` records the call and changes its list."""

    def __init__(self, owner: list[Any]) -> None:
        self.owner = owner
        self.hashed = 0

    def __hash__(self) -> int:  # pyright: ignore[reportImplicitOverride]
        self.hashed += 1
        self.owner.append("mutated")
        return 0


def test_the_literal_screen_never_hashes_an_element_of_another_type() -> None:
    """The ``Literal`` screen checks every element's exact type before it hashes any,
    so a returned object's ``__hash__`` never runs (the walk calls no user method)
    and the output is refused as a short list is."""
    value: list[Any] = ["yes"] * ELEMENT_CHECK_LIMIT
    odd = _MutatesOnHash(value)
    value.append(odd)
    declared = list[Literal["yes"]]
    text = _mismatch_text(value, declared)
    assert odd.hashed == 0
    assert len(value) == ELEMENT_CHECK_LIMIT + 1
    assert text is not None
    assert text.endswith("expected Literal['yes']")


_ENUM_HASH_TARGET: list[Any] = []


class _HashMutates(enum.Enum):
    """An enum whose members' ``__hash__`` records the call and changes a list."""

    A = "a"
    B = "b"

    def __hash__(self) -> int:  # pyright: ignore[reportImplicitOverride]
        _ENUM_HASH_TARGET.append("hashed")
        return 0


def test_a_literal_of_non_builtin_members_is_walked_without_hashing() -> None:
    """The ``Literal`` screen applies only to members of exact builtin types whose hash
    runs no user code; a ``Literal`` of enum members is walked, so a member's own
    ``__hash__`` never runs, at 11 elements as at 10."""
    declared = list[Literal[_HashMutates.A]]
    for size in (ELEMENT_CHECK_LIMIT, ELEMENT_CHECK_LIMIT + 1):
        _ENUM_HASH_TARGET.clear()
        assert _mismatch_text([_HashMutates.A] * size, declared) is None
        assert _ENUM_HASH_TARGET == []
        bad = [_HashMutates.B, *[_HashMutates.A] * (size - 1)]
        assert _mismatch_text(bad, declared) == (
            "[0] is "
            "tests.test_core.function_pod.test_output_check_limit._HashMutates, "
            "expected Literal[<_HashMutates.A: 'a'>]"
        )
        assert _ENUM_HASH_TARGET == []


def _cyclic_lists(size: int) -> list[Any]:
    """A list of ``size`` lists whose first holds itself."""
    cycle: list[Any] = []
    cycle.append(cycle)
    return [cycle, *[[1]] * (size - 1)]


def _refusal_on(path: str, pod: Any, source: Any) -> errors.OutputTypeError:
    """Run ``pod`` over ``source`` on the sync or async stream path; return its refusal."""
    stream = pod.pod(source)
    with pytest.raises(errors.OutputTypeError) as info:
        if path == "sync":
            stream.as_table()
        else:

            async def collect() -> None:
                async for _ in stream.async_iter_data():
                    pass

            asyncio.run(collect())
    return info.value


@pytest.mark.parametrize("path", ["sync", "async"])
@pytest.mark.parametrize("size", [ELEMENT_CHECK_LIMIT, ELEMENT_CHECK_LIMIT + 1])
def test_a_list_that_contains_itself_is_refused_with_its_path(
    path: str, size: int
) -> None:
    """A list holding itself, inside a large list, is refused with the error a short
    list gets, on both stream paths: the full check refuses it before the walk for
    converted tensors runs."""
    pod = make_pod(list[list[int]], _cyclic_lists(size), name="fn")
    error = _refusal_on(path, pod, make_source())
    assert "[0][0] is list, expected int" in str(error)
    assert "'y'" in str(error)


def _two_outputs_pod(counts: list[Any], keys: str, role: str) -> Any:
    """A pod returning two outputs, ``counts`` and ``label``, in the given key order.

    ``keys`` is ``"counts-first"`` or ``"label-first"``: the function returns its
    values in the matching order. With ``role="data-tag"`` the function also reads
    the data-tag ``b``.
    """
    fn: Any
    if role == "data-tag":
        if keys == "counts-first":

            def fn_tag(b: int, x: int, z: str) -> tuple[list[int], str]:
                return counts, z

            fn = fn_tag
        else:

            def fn_tag_reversed(b: int, x: int, z: str) -> tuple[str, list[int]]:
                return z, counts

            fn = fn_tag_reversed
    elif keys == "counts-first":

        def fn_plain(x: int, z: str) -> tuple[list[int], str]:
            return counts, z

        fn = fn_plain
    else:

        def fn_plain_reversed(x: int, z: str) -> tuple[str, list[int]]:
            return z, counts

        fn = fn_plain_reversed
    output_keys = ["counts", "label"] if keys == "counts-first" else ["label", "counts"]
    return function_pod(output_keys=output_keys)(fn)


def _two_column_source(order: tuple[str, ...], layout: str, role: str) -> DictSource:
    """Two tags and two data columns, in the given tag order and table layout.

    ``layout`` is ``"tags-first"`` or ``"data-first"`` (the column order of the
    rows). With ``role="data-tag"`` the tag ``b`` is also a data column; otherwise
    both tags are plain.
    """
    row = {"a": "r1", "b": 1, "x": 1, "z": "one"}
    names = ["a", "b", "x", "z"] if layout == "tags-first" else ["z", "x", "b", "a"]
    rows = [{name: row[name] for name in names}]
    tag_only: Any = True if role == "plain" else ("a",)
    return DictSource(
        data=rows, tag_columns=list(order), tag_only_columns=tag_only, source_id="src2"
    )


def _rows_on(path: str, stream: Any) -> None:
    """Consume ``stream`` on the sync or async stream path."""
    if path == "sync":
        stream.as_table()
        return

    async def collect() -> None:
        async for _ in stream.async_iter_data():
            pass

    asyncio.run(collect())


@pytest.mark.parametrize("path", ["sync", "async"])
@pytest.mark.parametrize("order", [("a", "b"), ("b", "a")])
@pytest.mark.parametrize("keys", ["counts-first", "label-first"])
@pytest.mark.parametrize("layout", ["tags-first", "data-first"])
@pytest.mark.parametrize("role", ["plain", "data-tag"])
def test_the_limit_is_inclusive_at_ten_elements(
    path: str,
    order: tuple[str, ...],
    keys: str,
    layout: str,
    role: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """At exactly ten elements a flat list is walked; at eleven it is screened, with
    two outputs in either key order, two tags in either order (plain, or one a
    data-tag the function reads), two data columns in either table layout, on both
    stream paths. The full check is called for the list and each element at ten,
    and not for the list at eleven (the label output is checked once each time); a
    ``float`` among ten ``int`` is refused naming its output, and among eleven too."""
    calls = 0
    original = output_conformance._Checker.check  # pyright: ignore[reportPrivateUsage]

    def counting(self: Any, value: object, declared: object) -> Any:
        nonlocal calls
        calls += 1
        return original(self, value, declared)

    def source() -> DictSource:
        return _two_column_source(order, layout, role)

    monkeypatch.setattr(output_conformance._Checker, "check", counting)  # pyright: ignore[reportPrivateUsage]
    ten = [1] * ELEMENT_CHECK_LIMIT
    _rows_on(path, _two_outputs_pod(ten, keys, role).pod(source()))
    assert calls == 1 + ELEMENT_CHECK_LIMIT + 1
    calls = 0
    _rows_on(path, _two_outputs_pod([*ten, 1], keys, role).pod(source()))
    assert calls == 1
    for size in (ELEMENT_CHECK_LIMIT, ELEMENT_CHECK_LIMIT + 1):
        wrong = [1.5, *[1] * (size - 1)]
        error = _refusal_on(path, _two_outputs_pod(wrong, keys, role), source())
        assert "'counts'" in str(error)
        assert "[0] is float, expected int" in str(error)


def test_the_literal_screen_stops_at_an_early_wrong_value_of_a_member_class() -> None:
    """The ``Literal`` screen checks each element's class and value in one pass, so a
    wrong value of a member's class at the start stops it before a later element is
    read: the element after it is never hashed."""
    _CountsHashes.hashed = 0
    elements: list[Any] = ["no", _CountsHashes(), *["yes"] * 998]
    assert not output_conformance._flat_list_passes(elements, list[Literal["yes"]])  # pyright: ignore[reportPrivateUsage]
    assert _CountsHashes.hashed == 0


def test_the_tensor_walk_holds_no_scalar_ids() -> None:
    """The walk for converted tensors holds no id per scalar: a million distinct
    floats are walked in bounded memory."""
    values = [float(i) for i in range(1_000_000)]
    tracemalloc.start()
    try:
        assert tensor_conversions(values) == ()
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert peak < 1_000_000


def _deep_lists(depth: int) -> list[Any]:
    """A list of eleven lists whose first holds ``depth`` nested one-element lists."""
    value: Any = 1
    for _ in range(depth):
        value = [value]
    return [value, *[[1]] * ELEMENT_CHECK_LIMIT]


def _shared_lists(doublings: int) -> list[Any]:
    """A list of eleven lists whose first holds one list referenced twice at each of
    ``doublings`` levels: a few dozen lists, ``2 ** doublings`` paths."""
    node: Any = [1]
    for _ in range(doublings):
        node = [node, node]
    return [node, *[[1]] * ELEMENT_CHECK_LIMIT]


@pytest.mark.parametrize("path", ["sync", "async"])
def test_a_value_nested_deeper_than_declared_is_refused_with_its_path(
    path: str,
) -> None:
    """1,500 nested lists inside a large ``list[list[int]]`` are refused with the error
    a short list gets, on both stream paths, without reaching Python's recursion
    limit: the full check refuses the first inner list at its first element."""
    pod = make_pod(list[list[int]], _deep_lists(1500), name="fn")
    error = _refusal_on(path, pod, make_source())
    assert "[0][0] is list, expected int" in str(error)
    assert "'y'" in str(error)


@pytest.mark.parametrize("path", ["sync", "async"])
def test_a_value_of_shared_parts_is_refused_without_walking_every_path(
    path: str,
) -> None:
    """One list referenced twice at each of 25 levels (33 million paths) inside a
    large ``list[list[int]]`` is refused with the error a short list gets, on both
    stream paths, in well under a second: the full check refuses the first inner
    list at its first element."""
    pod = make_pod(list[list[int]], _shared_lists(25), name="fn")
    start = time.perf_counter()
    error = _refusal_on(path, pod, make_source())
    assert time.perf_counter() - start < 5
    assert "[0][0] is list, expected int" in str(error)
    assert "'y'" in str(error)


@pytest.mark.parametrize("path", ["sync", "async"])
@pytest.mark.parametrize(
    ("declared", "wrong", "good", "expected"),
    [
        pytest.param(
            list[File], "/no/such/file", None, "[0] is str, expected", id="file"
        ),
        pytest.param(
            list[Path], "relative/path", Path("p"), "[0] is str, expected", id="path"
        ),
        pytest.param(
            list[Count],
            Count(count=1.5),  # pyright: ignore[reportArgumentType]  # the wrong field type is the point of the test
            Count(1),
            "[0].count is float",
            id="object",
        ),
        pytest.param(
            list[set[int]], [1, 2], {1}, "[0] is list, expected set[int]", id="set"
        ),
    ],
)
def test_elements_outside_the_screen_are_walked_in_a_large_list(
    path: str, declared: Any, wrong: Any, good: Any, expected: str, tmp_path: Any
) -> None:
    """Elements of a large list outside the fast path (a file, a path, a user class, a
    list given for a set) take the full check, on both stream paths: a raw path for a
    ``File`` is refused as in a short list, never stored in a form that cannot be read
    back."""
    if good is None:
        file = tmp_path / "f.txt"
        file.write_text("x")
        good = File(file)
    short = _refusal_on(path, make_pod(declared, [wrong], name="fn"), make_source())
    long = _refusal_on(
        path, make_pod(declared, [wrong, *_padding(good)], name="fn"), make_source()
    )
    assert expected in str(short)
    assert str(long) == str(short)
