"""The stored order of a ``set[T]`` whose element ``T`` is a logical type (ITL-922).

Struct storage is compared by declared field order, recursively through lists and
nested structs. Scalar-stored logical sets retain their native comparison. For
user-defined scalar types, a NaN or two elements with one storage value are refused.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import os
import subprocess
import sys
import uuid
from collections.abc import Callable
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from random import Random
from typing import Any, Never, cast

import numpy as np
import polars as pl
import pyarrow as pa
import pyarrow.compute as pc
import pydantic
import pytest
from typing_extensions import override
from upath import UPath

import orcapod as op
from orcapod.contexts import create_registry, get_default_context
from orcapod.errors import CanonicalOrderError, RowFailuresWarning
from orcapod.logical_types import ListLogicalType
from orcapod.logical_types.base_logical_type import BaseLogicalType
from orcapod.logical_types.identifier import version_metadata
from orcapod.logical_types.protocols import TypeConverterProtocol
from orcapod.logical_types.registry import (
    make_arrow_extension_type,
    make_polars_extension_type,
)
from orcapod.semantic_types.canonical_order import sort_set_elements
from orcapod.semantic_types.logical_set_storage import ordered_set_storage
from orcapod.semantic_types.universal_converter import UniversalTypeConverter
from orcapod.sources import DictSource
from orcapod.types import Schema

# ── user-registered logical types ────────────────────────────────────────────


class Reading(float):
    """A value of a user-registered logical type stored as a float."""


class LogicalReading(BaseLogicalType):
    """A user-registered logical type whose storage is ``double``."""

    logical_type_name: str = "example.itl922.reading"
    python_type: type[Reading] = Reading
    _arrow_ext_class = make_arrow_extension_type(
        "example.itl922.reading", pa.float64(), version_metadata(1)
    )

    @override
    def get_arrow_extension_type(self) -> pa.ExtensionType:
        """Return the reading extension type."""
        return self._arrow_ext_class()  # pyright: ignore[reportCallIssue]  # factory fixes the extension name and storage type

    def get_polars_extension_type(self) -> pl.BaseExtension:
        """Return the equivalent Polars type."""
        polars_type = cast(
            "Callable[[], pl.BaseExtension]",
            make_polars_extension_type(
                self.logical_type_name, pa.float64(), version_metadata(1).decode()
            ),
        )
        return polars_type()

    def python_to_storage(
        self, value: Reading, converter: TypeConverterProtocol | None = None
    ) -> float:
        """Store the reading as a plain float."""
        return float(value)

    def storage_to_python(
        self, storage_value: float, converter: TypeConverterProtocol | None = None
    ) -> Reading:
        """Rebuild a reading from its float."""
        return Reading(storage_value)


@dataclasses.dataclass(frozen=True)
class Word:
    """A word that is told apart by its spelling but stored in lower case."""

    text: str


class LogicalWord(BaseLogicalType):
    """A user-registered logical type that stores two different values as one."""

    logical_type_name: str = "example.itl922.word"
    python_type: type[Word] = Word
    _arrow_ext_class = make_arrow_extension_type(
        "example.itl922.word", pa.large_string(), version_metadata(1)
    )

    @override
    def get_arrow_extension_type(self) -> pa.ExtensionType:
        """Return the word extension type."""
        return self._arrow_ext_class()  # pyright: ignore[reportCallIssue]  # factory fixes the extension name and storage type

    def get_polars_extension_type(self) -> pl.BaseExtension:
        """Return the equivalent Polars type."""
        polars_type = cast(
            "Callable[[], pl.BaseExtension]",
            make_polars_extension_type(
                self.logical_type_name, pa.large_string(), version_metadata(1).decode()
            ),
        )
        return polars_type()

    def python_to_storage(
        self, value: Word, converter: TypeConverterProtocol | None = None
    ) -> str:
        """Store the word in lower case."""
        return value.text.lower()

    def storage_to_python(
        self, storage_value: str, converter: TypeConverterProtocol | None = None
    ) -> Word:
        """Rebuild a word from its stored text."""
        return Word(storage_value)


@pytest.fixture
def registered_types(monkeypatch: pytest.MonkeyPatch) -> None:
    """Register the two user logical types with an isolated converter."""
    converter = create_registry().get_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    converter.register_logical_type(LogicalReading())
    converter.register_logical_type(LogicalWord())
    monkeypatch.setattr(get_default_context(), "type_converter", converter)


def test_unregistered_set_codec_checks_duplicate_scalar_storage() -> None:
    """A directly constructed codec validates its set without a registry binding."""
    word_type = LogicalWord()

    class ElementConverter:
        def get_logical_type_for_python_type(
            self, annotation: Any
        ) -> LogicalWord | None:
            return word_type if annotation is Word else None

        def python_to_storage(self, value: Any, annotation: Any) -> Any:
            if annotation is Word:
                return word_type.python_to_storage(value)
            return sorted(word_type.python_to_storage(item) for item in value)

    converter = cast(TypeConverterProtocol, cast(object, ElementConverter()))
    codec = ListLogicalType(word_type, is_set=True)
    values = codec.python_to_storage({Word("Z"), Word("a")}, converter)
    assert isinstance(values, pa.Array)
    assert values.to_pylist() == ["a", "z"]
    with pytest.raises(CanonicalOrderError, match="duplicate"):
        codec.python_to_storage({Word("A"), Word("a")}, converter)


@dataclasses.dataclass(frozen=True)
class WithMap:
    word: Word


def test_function_set_with_map_storage_validates_and_writes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Eager validation accepts the same map storage as the table writer."""

    class LogicalMap(LogicalWord):
        logical_type_name = "example.itl922.map"

        @override
        def get_arrow_extension_type(self) -> pa.ExtensionType:
            extension = make_arrow_extension_type(
                self.logical_type_name, pa.map_(pa.string(), pa.int64())
            )
            return extension()  # pyright: ignore[reportCallIssue]  # generated constructor

        @override
        def get_polars_extension_type(self) -> pl.BaseExtension:
            extension = make_polars_extension_type(
                self.logical_type_name,
                pa.list_(pa.struct([("key", pa.string()), ("value", pa.int64())])),
            )
            return cast("Callable[[], pl.BaseExtension]", extension)()

        @override
        def python_to_storage(
            self, value: Word, converter: TypeConverterProtocol | None = None
        ) -> Any:
            return [(value.text, 1)]

        @override
        def storage_to_python(
            self, storage_value: Any, converter: TypeConverterProtocol | None = None
        ) -> Word:
            return Word(storage_value[0][0])

    converter = create_registry().get_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    converter.register_logical_type(LogicalMap())
    monkeypatch.setattr(get_default_context(), "type_converter", converter)

    def emit(x: int) -> set[WithMap]:
        return {WithMap(Word("b")), WithMap(Word("a"))}

    stream = op.function_pod(output_keys="y")(emit).pod(DictSource([{"x": 1}]))
    assert len(list(stream.iter_data())) == 1
    assert stream.as_table()["y"].to_pylist() == [
        [{"word": [("a", 1)]}, {"word": [("b", 1)]}]
    ]


# ── sources with several tag and data columns, in two arrangements ───────────

ARRANGEMENTS = ("tags_first", "data_first_reversed")
"""Two layouts of one row: ``site, day, s, n`` and ``n, s, day, site``."""


def _source(
    sets: list[set[Any]], element: Any, arrangement: str = "tags_first"
) -> DictSource:
    """Return a source of one row per set, with two tag and two data columns.

    Args:
        sets: The value of the set column ``s`` of each row.
        element: The element type of the set column.
        arrangement: One of ``ARRANGEMENTS``: the order of the row's columns and of
            the declared tag columns.

    Returns:
        The source; its data columns are ``s`` (the set) and ``n`` (an integer).
    """
    schema: dict[str, Any] = {"site": str, "day": int, "s": set[element], "n": int}
    tags = ["site", "day"]
    names = list(schema)
    if arrangement == "data_first_reversed":
        names.reverse()
        tags.reverse()
    rows = [
        {"site": f"site{i}", "day": i, "s": value, "n": 10 * i}
        for i, value in enumerate(sets)
    ]
    return DictSource(
        data=[{name: row[name] for name in names} for row in rows],
        tag_columns=tags,
        tag_only_columns=True,
        data_schema={name: schema[name] for name in names},
        source_id="itl922",
    )


def _stored(source: DictSource) -> dict[str, list[Any]]:
    """Return the stored elements of the set column ``s``, by the ``site`` tag."""
    table = source.as_table()
    column = table.column("s").combine_chunks()
    if isinstance(column, pa.ExtensionArray):
        column = column.storage
    sites = cast(list[str], table.column("site").to_pylist())
    values = cast(list[list[Any]], column.to_pylist())
    return dict(zip(sites, values))


def _row_hashes(source: DictSource) -> dict[str, str]:
    """Return each row's data content hash, by the ``site`` tag."""
    return {
        cast(str, tag["site"]): data.content_hash().to_string()
        for tag, data in source.iter_data()
    }


# ── a float-stored logical type (the fault of ITL-922) ───────────────────────


@pytest.mark.usefixtures("registered_types")
class TestSetOfFloatStoredLogicalType:
    """A set of a logical type stored as a float is in canonical order or refused."""

    @pytest.mark.parametrize("arrangement", ARRANGEMENTS)
    def test_nan_element_is_refused(self, arrangement: str) -> None:
        """A NaN has no order: the set is refused, never stored in iteration order."""
        with pytest.raises(CanonicalOrderError, match="NaN"):
            _source(
                [{Reading(1.0)}, {Reading("nan"), Reading(1.0), Reading(-2.0)}],
                Reading,
                arrangement,
            ).as_table()

    def test_a_nan_alone_is_refused(self) -> None:
        """A one-element set holding a NaN is refused too."""
        with pytest.raises(CanonicalOrderError, match="NaN"):
            _source([{Reading("nan")}], Reading).as_table()

    @pytest.mark.parametrize("arrangement", ARRANGEMENTS)
    def test_elements_are_stored_in_numeric_order(self, arrangement: str) -> None:
        """The stored order is numeric, whatever order the elements were given in."""
        values = [2.0, -1.5, 10.0, 0.5]
        forward = {Reading(v) for v in values}
        backward = {Reading(v) for v in reversed(values)}
        stored = _stored(_source([forward, backward], Reading, arrangement))
        assert stored == {
            "site0": [-1.5, 0.5, 2.0, 10.0],
            "site1": [-1.5, 0.5, 2.0, 10.0],
        }

    def test_arrangement_changes_no_row_hash(self) -> None:
        """The two arrangements of the columns give the same row hashes."""
        sets = [{Reading(2.0), Reading(-1.5)}, {Reading(10.0), Reading(0.5)}]
        first, second = (_row_hashes(_source(sets, Reading, a)) for a in ARRANGEMENTS)
        assert first == second
        assert first["site0"] != first["site1"]

    def test_set_is_read_back_as_given(self) -> None:
        """The set a row gives back holds the elements it was given."""
        source = _source([{Reading(2.0), Reading(-1.5)}], Reading)
        _, data = next(iter(source.iter_data()))
        value = data.as_dict()["s"]
        assert value == {Reading(2.0), Reading(-1.5)}
        assert all(isinstance(element, Reading) for element in cast(set[Any], value))


@pytest.mark.usefixtures("registered_types")
class TestSetOfTextStoredLogicalType:
    """A set of a user-registered logical type stored as text."""

    @pytest.mark.parametrize("arrangement", ARRANGEMENTS)
    def test_two_elements_with_one_storage_value_are_refused(
        self, arrangement: str
    ) -> None:
        """Two different elements stored as one value would be stored twice."""
        with pytest.raises(CanonicalOrderError, match="duplicate"):
            _source(
                [{Word("b")}, {Word("A"), Word("a"), Word("c")}], Word, arrangement
            ).as_table()

    @pytest.mark.parametrize("arrangement", ARRANGEMENTS)
    def test_elements_are_stored_in_code_point_order(self, arrangement: str) -> None:
        """Text storage values are ordered by code point."""
        stored = _stored(
            _source(
                [{Word("b"), Word("é"), Word("a"), Word("z")}, {Word("c")}],
                Word,
                arrangement,
            )
        )
        assert stored == {"site0": ["a", "b", "z", "é"], "site1": ["c"]}


# ── a function that returns such a set, sync and async ───────────────────────


def spread(low: float, high: float) -> tuple[set[Reading], int]:
    """Return the readings of one row; one is a NaN when ``high`` is."""
    return {Reading(high), Reading(low), Reading((low + high) / 2)}, 3


def _inputs(rows: list[tuple[float, float]], arrangement: str) -> DictSource:
    """Return the input of ``spread``: two tags and the two parameters."""
    names = ["site", "day", "low", "high"]
    tags = ["site", "day"]
    if arrangement == "data_first_reversed":
        names.reverse()
        tags.reverse()
    full = [
        {"site": f"site{i}", "day": i, "low": low, "high": high}
        for i, (low, high) in enumerate(rows)
    ]
    return DictSource(
        data=[{name: row[name] for name in names} for row in full],
        tag_columns=tags,
        tag_only_columns=True,
        source_id="itl922_inputs",
    )


def _run(job: op.PipelineJob, mode: str) -> None:
    """Run the job on the sync or the async path."""
    if mode == "sync":
        job.run()
    else:
        asyncio.run(job.run_async())


def _job(rows: list[tuple[float, float]], arrangement: str) -> op.PipelineJob:
    """Return a job applying ``spread`` to the rows."""
    job = op.PipelineJob(name="itl922", database=op.databases.InMemoryArrowDatabase())
    # The pod is built here, after the fixture registered the element's logical type.
    pod = op.function_pod(output_keys=("readings", "count"))(spread).pod
    with job:
        pod(_inputs(rows, arrangement), label="spread")
    return job


@pytest.mark.usefixtures("registered_types")
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("arrangement", ARRANGEMENTS)
class TestFunctionReturningASet:
    """A function output ``set[Reading]`` follows the same rule on both paths."""

    def test_returned_set_is_stored_in_numeric_order(
        self, mode: str, arrangement: str
    ) -> None:
        """The stored output is in numeric order on the sync and the async path."""
        job = _job([(4.0, -2.0), (0.0, 8.0)], arrangement)
        _run(job, mode)
        table = job.nodes["spread"].as_table()
        column = table.column("readings").combine_chunks()
        assert isinstance(column, pa.ExtensionArray)
        stored = dict(zip(table.column("site").to_pylist(), column.storage.to_pylist()))
        assert stored == {"site0": [-2.0, 1.0, 4.0], "site1": [0.0, 4.0, 8.0]}
        assert sorted(table.column("count").to_pylist()) == [3, 3]

    def test_returned_nan_is_refused(self, mode: str, arrangement: str) -> None:
        """A returned set holding a NaN fails its row; the other row is stored."""
        job = _job([(4.0, -2.0), (0.0, float("nan"))], arrangement)
        with pytest.warns(RowFailuresWarning, match="CanonicalOrderError"):
            _run(job, mode)
        table = job.nodes["spread"].as_table()
        assert table.column("site").to_pylist() == ["site0"]
        column = table.column("readings").combine_chunks()
        assert isinstance(column, pa.ExtensionArray)
        assert column.storage.to_pylist() == [[-2.0, 1.0, 4.0]]


# ── built-in scalar-stored logical types: the stored order is unchanged ──────


class TestBuiltInScalarStoredElements:
    """The stored order of a set of a built-in logical type is as it was (ITL-922)."""

    @pytest.mark.parametrize("arrangement", ARRANGEMENTS)
    def test_path_elements(self, arrangement: str) -> None:
        """Paths are stored as text, in code point order."""
        paths = {Path("/b"), Path("/a/z"), Path("/é"), Path("/B"), Path("/a")}
        stored = _stored(_source([paths, {Path("/x")}], Path, arrangement))
        assert stored == {"site0": ["/B", "/a", "/a/z", "/b", "/é"], "site1": ["/x"]}

    @pytest.mark.parametrize("arrangement", ARRANGEMENTS)
    def test_upath_elements(self, arrangement: str) -> None:
        """Universal paths are stored as text, in code point order."""
        paths = {UPath("s3://b/x"), UPath("s3://a/y"), UPath("/local")}
        stored = _stored(_source([paths], UPath, arrangement))
        assert stored == {"site0": ["/local", "s3://a/y", "s3://b/x"]}

    @pytest.mark.parametrize("arrangement", ARRANGEMENTS)
    def test_uuid_elements(self, arrangement: str) -> None:
        """UUIDs are stored as their 16 bytes, in unsigned byte order."""
        numbers = [2**127, 5, 2**64, 255, 256]
        ids = {uuid.UUID(int=n) for n in numbers}
        stored = _stored(_source([ids], uuid.UUID, arrangement))
        assert stored == {"site0": [uuid.UUID(int=n).bytes for n in sorted(numbers)]}

    def test_file_and_directory_elements(self, tmp_path: Path) -> None:
        """Files and directories are stored in the natural order of their storage."""
        for name in ("b.txt", "a.txt", "c.txt"):
            (tmp_path / name).write_text(name)
        for name in ("y", "x"):
            (tmp_path / name).mkdir()
            (tmp_path / name / "f").write_text(name)
        files = {op.File(tmp_path / name) for name in ("b.txt", "a.txt", "c.txt")}
        stored_files = _stored(_source([files], op.File))["site0"]
        assert len(stored_files) == 3
        assert stored_files == sorted(stored_files)
        directories = {op.Directory(tmp_path / name) for name in ("y", "x")}
        stored_directories = _stored(_source([directories], op.Directory))["site0"]
        assert len(stored_directories) == 2
        assert stored_directories == sorted(stored_directories)


# ── struct-stored elements ──────────────────────────────────────────────────


@dataclasses.dataclass(frozen=True)
class ExactPoint:
    """An exact user class."""

    a: int
    b: str


@op.dataclass(name="itl922.StructuralPoint", frozen=True)
class StructuralPoint:
    """A structural user class."""

    a: int
    b: str


class ModelPoint(pydantic.BaseModel):
    """A pydantic user class."""

    model_config = pydantic.ConfigDict(frozen=True)

    a: int
    b: str


@pytest.mark.parametrize("point", [ExactPoint, StructuralPoint, ModelPoint])
@pytest.mark.parametrize("arrangement", ARRANGEMENTS)
def test_user_class_elements_are_stored_in_field_order(
    point: Any, arrangement: str
) -> None:
    """A set of a user class is stored in numeric and then text order."""
    points = [
        point(a=2, b="z"),
        point(a=-10, b="b"),
        point(a=10, b="c"),
        point(a=2, b="a"),
    ]
    stored = _stored(_source([set(points), set(reversed(points))], point, arrangement))
    expected = [
        {"a": -10, "b": "b"},
        {"a": 2, "b": "a"},
        {"a": 2, "b": "z"},
        {"a": 10, "b": "c"},
    ]
    assert stored == {"site0": expected, "site1": expected}


@dataclasses.dataclass(frozen=True)
class PointSubclass(ExactPoint):
    """A distinct value that stores only the base class's fields."""

    extra: int


@dataclasses.dataclass(frozen=True)
class Measurement:
    """A nested struct with an optional numeric field and a sequence."""

    z: float | None
    a: list[float | None]

    @override
    def __hash__(self) -> int:
        """Hash the sequence's items so a measurement can belong to a set."""
        return hash((self.z, tuple(self.a)))


@dataclasses.dataclass(frozen=True)
class Sample:
    """A class whose fields are declared out of alphabetical order."""

    z: Measurement
    a: str

    def __lt__(self, other: Sample) -> bool:
        """Fail if storage ever asks the user class to compare instances."""
        raise AssertionError("the user comparator must not run")


def _samples(*, integral_values: bool = True) -> set[Sample]:
    """Return input values that exercise every level of the sort key."""
    whole = int if integral_values else float
    return {
        Sample(Measurement(whole(10), []), "a"),
        Sample(Measurement(2.5, [whole(10)]), "a"),
        Sample(Measurement(2.5, [whole(2)]), "z"),
        Sample(Measurement(2.5, [whole(2)]), "b"),
        Sample(Measurement(2.5, [None]), "z"),
        Sample(Measurement(2.5, []), "z"),
        Sample(Measurement(whole(-2), []), "z"),
        Sample(Measurement(None, []), "z"),
    }


_SAMPLE_STORAGE = [
    {"z": {"z": None, "a": []}, "a": "z"},
    {"z": {"z": -2.0, "a": []}, "a": "z"},
    {"z": {"z": 2.5, "a": []}, "a": "z"},
    {"z": {"z": 2.5, "a": [None]}, "a": "z"},
    {"z": {"z": 2.5, "a": [2.0]}, "a": "b"},
    {"z": {"z": 2.5, "a": [2.0]}, "a": "z"},
    {"z": {"z": 2.5, "a": [10.0]}, "a": "a"},
    {"z": {"z": 10.0, "a": []}, "a": "a"},
]


def test_nested_structs_and_lists_sort_by_storage_value() -> None:
    """Use declared field order, list order and scalar order, including nulls."""
    assert _stored(_source([_samples()], Sample)) == {"site0": _SAMPLE_STORAGE}


def test_subclass_with_equal_stored_fields_is_refused() -> None:
    """The declared base's storage is identical for two distinct set elements."""
    points = {ExactPoint(2, "a"), PointSubclass(2, "a", 9)}
    assert len(points) == 2
    with pytest.raises(CanonicalOrderError, match=r"Column 's': .*duplicate"):
        _source([points], ExactPoint).as_table()


def test_incomparable_struct_field_values_are_refused() -> None:
    """Report the column when corresponding storage fields cannot be compared."""
    points = {ExactPoint(2, "a"), ExactPoint(cast(Any, "2"), "a")}
    with pytest.raises(CanonicalOrderError, match=r"Column 's': .*cannot be ordered"):
        _source([points], ExactPoint).as_table()


def test_nan_in_nested_list_is_refused() -> None:
    """A NaN deep in a single element is refused even when no comparison is needed."""
    values = {Sample(Measurement(1, [2, float("nan")]), "a")}
    with pytest.raises(CanonicalOrderError, match=r"Column 's': .*NaN"):
        _source([values], Sample).as_table()


def _produce_samples(low: float) -> set[Sample]:
    """Produce the test set, or a set with a nested NaN for the failing row."""
    if low < 0:
        return {Sample(Measurement(1.0, [low, float("nan")]), "a")}
    return _samples(integral_values=False)


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_function_returns_canonically_stored_structs(mode: str) -> None:
    """Both paths store ordered structs and diagnose a nested NaN by column."""
    job = op.PipelineJob(
        name="itl922_struct", database=op.databases.InMemoryArrowDatabase()
    )
    pod = op.function_pod(output_keys="samples")(_produce_samples).pod
    with job:
        pod(_inputs([(0.0, 1.0), (-2.0, 1.0)], "tags_first"), label="produce")
    with pytest.warns(
        RowFailuresWarning, match=r"CanonicalOrderError.*Column 'samples': .*NaN"
    ):
        _run(job, mode)
    table = job.nodes["produce"].as_table()
    assert table.column("site").to_pylist() == ["site0"]
    column = table.column("samples").combine_chunks()
    assert isinstance(column, pa.ExtensionArray)
    assert column.storage.to_pylist() == [_SAMPLE_STORAGE]


def test_struct_storage_order_and_hash_are_independent_of_hash_seed() -> None:
    """Two interpreters serialize and hash the same class set identically."""
    script = """
import json
from tests.test_logical_types.test_set_of_logical_elements import Sample, _row_hashes, _samples, _source, _stored

source = _source([_samples()], Sample)
print(json.dumps([_stored(source), _row_hashes(source)]))
"""
    results = [
        json.loads(
            subprocess.check_output(
                [sys.executable, "-c", script],
                env={**os.environ, "PYTHONHASHSEED": seed},
                text=True,
            )
        )
        for seed in ("1", "2")
    ]
    assert results[0] == results[1]
    assert results[0][0] == {"site0": _SAMPLE_STORAGE}


@dataclasses.dataclass(frozen=True)
class StoredDay:
    """Datetime inputs to this class lose their time of day on write."""

    z: date
    a: str


@dataclasses.dataclass(frozen=True)
class StoredSingle:
    """Different Python floats can round to the same float32."""

    z: np.float32
    a: str


@pytest.mark.parametrize(
    "element, first, second",
    [
        (StoredDay, datetime(2026, 1, 1, 1), datetime(2026, 1, 1, 2)),
        (StoredSingle, float(2**24), float(2**24 + 1)),
    ],
)
def test_duplicates_after_arrow_coercion_are_refused(
    element: Any, first: Any, second: Any
) -> None:
    """Refuse values that only become equal once written into the declared type."""
    values = {element(first, "a"), element(second, "a")}
    assert len(values) == 2
    with pytest.raises(CanonicalOrderError, match=r"Column 's': .*duplicate"):
        _source([values], element).as_table()


def test_ties_after_arrow_coercion_use_the_next_field_and_keep_the_hash() -> None:
    """Re-encoding the stored float32 values preserves both order and content hash."""
    values = {
        StoredSingle(cast(Any, float(2**24)), "z"),
        StoredSingle(cast(Any, float(2**24 + 1)), "a"),
    }
    source = _source([values], StoredSingle)
    _, row = next(iter(source.iter_data()))
    assert row.update(s=row["s"]).content_hash() == row.content_hash()
    assert [item["a"] for item in _stored(source)["site0"]] == ["a", "z"]


def test_stored_string_order_ignores_a_subclass_comparator() -> None:
    """Compare the stored text in code point order even if the inputs disagree."""

    comparisons = 0

    class ReverseText(str):
        @override
        def __lt__(self, other: str) -> bool:
            nonlocal comparisons
            comparisons += 1
            return str.__gt__(self, other)

    original = _source(
        [{ExactPoint(1, ReverseText(s)) for s in ("a", "z")}], ExactPoint
    )
    plain = _source([{ExactPoint(1, s) for s in ("a", "z")}], ExactPoint)
    assert _stored(original) == _stored(plain)
    assert _row_hashes(original) == _row_hashes(plain)
    assert comparisons == 0


def test_builtin_scalar_sets_skip_generic_ordering(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The five built-ins keep the single native sort of their storage values."""

    def unexpected(*_args: object, **_kwargs: object) -> Never:
        pytest.fail("a built-in scalar set entered generic canonical ordering")

    monkeypatch.setattr(
        "orcapod.semantic_types.canonical_order.sort_set_elements", unexpected
    )
    monkeypatch.setattr(
        "orcapod.semantic_types.universal_converter.sort_set_elements", unexpected
    )
    for name in ("b", "a"):
        (tmp_path / name).write_text(name)
        (tmp_path / f"{name}-dir").mkdir()
    for element, values in (
        (Path, {Path("/b"), Path("/a")}),
        (UPath, {UPath("s3://b/x"), UPath("s3://a/y")}),
        (uuid.UUID, {uuid.UUID(int=2), uuid.UUID(int=1)}),
        (op.File, {op.File(tmp_path / name) for name in ("a", "b")}),
        (op.Directory, {op.Directory(tmp_path / name) for name in ("a-dir", "b-dir")}),
    ):
        stored = _stored(_source([values], element))["site0"]
        assert len(stored) == 2
        assert stored == sorted(stored)


@pytest.mark.parametrize(
    "storage_type, kind",
    [
        (pa.bool_(), "bool"),
        *((type_(), "signed") for type_ in (pa.int8, pa.int16, pa.int32, pa.int64)),
        *(
            (type_(), "unsigned")
            for type_ in (pa.uint8, pa.uint16, pa.uint32, pa.uint64)
        ),
        *((type_(), "float") for type_ in (pa.float16, pa.float32, pa.float64)),
        *(
            (type_(8, 2), "decimal")
            for type_ in (pa.decimal32, pa.decimal64, pa.decimal128, pa.decimal256)
        ),
        *((type_(), "text") for type_ in (pa.string, pa.large_string, pa.string_view)),
        *(
            (type_(), "binary")
            for type_ in (pa.binary, pa.large_binary, pa.binary_view)
        ),
        (pa.binary(4), "binary"),
        (pa.date32(), "date"),
        (pa.date64(), "date"),
        (pa.time32("ms"), "time"),
        (pa.time64("ns"), "time"),
        (pa.timestamp("ms"), "timestamp"),
        (pa.timestamp("ns", "America/New_York"), "zoned timestamp"),
        (pa.duration("us"), "duration"),
        (pa.duration("ns"), "duration"),
        (pa.null(), "null"),
    ],
    ids=lambda value: str(value),
)
def test_arrow_scalar_storage_order_matches_primitive_order(
    storage_type: pa.DataType, kind: str
) -> None:
    """Arrow's sort on each scalar storage kind follows the primitive order."""
    random = Random(922)
    numbers = random.sample(range(1, 120), 40)
    if kind == "bool":
        values = [False, True]
    elif kind == "signed":
        values = [n - 60 for n in numbers]
    elif kind == "unsigned":
        values = numbers
    elif kind == "float":
        # Half-floats need NumPy scalars on the input path.
        values = [np.float16((n - 60) / 7) for n in numbers]
        values.extend([np.float16(-np.inf), np.float16(np.inf)])
    elif kind == "decimal":
        values = [Decimal(n - 60).scaleb(-2) for n in numbers]
    elif kind == "text":
        values = [random.choice("éÅ𝄞𐀀aZ\x00") + chr(n) for n in numbers]
        values.extend(["", "a", "a\x00", "e\u0301", "é"])
    elif kind == "binary":
        values = [n.to_bytes(2, "big") + random.randbytes(2) for n in numbers]
        values.extend([b"\x00\x00\x00\x00", b"\xff\xff\xff\xff"])
    elif kind == "date":
        values = [date(2026, 1, 1) + timedelta(days=n - 60) for n in numbers]
    elif kind == "time":
        values = [time(n % 24, n % 60, microsecond=n * 1000) for n in numbers]
    elif kind == "timestamp" or kind == "zoned timestamp":
        start = datetime(2026, 11, 1, 4)
        if kind == "zoned timestamp":
            start = start.replace(tzinfo=timezone.utc)
        # Span a repeated local hour in the zoned Arrow storage.
        values = [start + timedelta(minutes=n * 3) for n in numbers]
    elif kind == "duration":
        values = [timedelta(microseconds=n - 60) for n in numbers]
    else:
        assert kind == "null"
        values = []
    shuffled: list[Any] = [*values, None]
    random.shuffle(shuffled)
    array = cast("pa.Array[Any]", pa.array(shuffled, type=storage_type))
    stored = array.to_pylist()
    expected = sort_set_elements(stored)
    assert ordered_set_storage(shuffled, storage_type).to_pylist() == expected


def test_arrow_struct_null_is_distinct_from_a_struct_of_nulls() -> None:
    """Flattening a struct preserves the validity of the struct itself."""
    shape = pa.struct([("z", pa.struct([("n", pa.int64())])), ("a", pa.string())])
    values = [
        {"z": {"n": 0}, "a": "a"},
        {"z": {"n": None}, "a": "a"},
        {"z": None, "a": "z"},
        None,
    ]
    assert ordered_set_storage(values, shape).to_pylist() == values[::-1]


def test_nested_list_order_preserves_arrow_temporal_precision() -> None:
    """List comparison keys use stored nanoseconds even below Python's precision."""
    shape = pa.struct([("z", pa.list_(pa.time64("ns"))), ("a", pa.string())])
    values = [{"z": [3], "a": "a"}, {"z": [2], "a": "z"}]
    assert ordered_set_storage(values, shape).equals(pa.array(values[::-1], type=shape))


def test_arrow_set_order_ties_signed_zero_in_nested_lists() -> None:
    """Zeros with opposite signs are equal storage keys even inside lists."""
    shape = pa.struct([("z", pa.list_(pa.float64()))])
    with pytest.raises(CanonicalOrderError, match="duplicate"):
        ordered_set_storage([{"z": [-0.0]}, {"z": [0.0]}], shape)


def test_encoded_struct_set_column_keeps_null_and_empty_rows() -> None:
    """Assemble typed set storage directly while keeping row offsets and validity."""
    converter = get_default_context().type_converter
    values = [
        None,
        {ExactPoint(10, "a"), ExactPoint(2, "z")},
        set(),
        {ExactPoint(3, "b")},
    ]
    table = converter.python_dicts_to_arrow_table(
        [{"s": value, "i": i} for i, value in enumerate(values)],
        python_schema={"s": set[ExactPoint] | None, "i": int},
    )
    array = table["s"].combine_chunks()
    assert isinstance(array, pa.ExtensionArray)
    assert array.storage.to_pylist() == [
        None,
        [{"a": 2, "b": "z"}, {"a": 10, "b": "a"}],
        [],
        [{"a": 3, "b": "b"}],
    ]
    assert table["i"].to_pylist() == [0, 1, 2, 3]


def test_nested_dict_order_ignores_user_comparators() -> None:
    """Canonicalize dict keys from storage before comparing the enclosing set."""

    class ReverseText(str):
        @override
        def __lt__(self, other: str) -> bool:
            pytest.fail("dict key comparator called")

    @op.dataclass(frozen=True, eq=False)
    class WithDict:
        d: dict[str, int]

    plain = WithDict({"a": 1, "z": 2})
    custom = WithDict({ReverseText("a"): 1, ReverseText("z"): 2})
    first = _source([{plain}], WithDict)
    second = _source([{custom}], WithDict)
    assert _stored(first) == _stored(second)
    assert _row_hashes(first) == _row_hashes(second)
    with pytest.raises(CanonicalOrderError, match=r"Column 's': .*duplicate"):
        _source([{plain, custom}], WithDict).as_table()


@pytest.mark.parametrize("mapping", [False, True])
def test_nested_unordered_storage_collision_is_refused(mapping: bool) -> None:
    """A set element cannot contain entries that would collapse on read."""

    @op.dataclass(frozen=True, eq=False)
    class DictField:
        values: dict[date, int]

    @op.dataclass(frozen=True, eq=False)
    class SetField:
        values: set[date]

    first, second = datetime(2026, 1, 1, 1), datetime(2026, 1, 1, 2)
    element = DictField({first: 1, second: 2}) if mapping else SetField({first, second})
    with pytest.raises(CanonicalOrderError, match=r"Column 's': .*duplicate"):
        _source([{element}], type(element)).as_table()


def test_precomputed_converter_names_logical_set_column() -> None:
    """The precomputed table writer also supplies the failing column."""
    from orcapod.semantic_types.precomputed_converters import SemanticSchemaConverter

    @op.dataclass(frozen=True, eq=False)
    class WithDict:
        d: dict[float, int]

    converter = get_default_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    schema: dict[str, Any] = {"bad": set[WithDict]}
    converter.ensure_types_registered_for_schemas(Schema(schema))
    writer = SemanticSchemaConverter(converter, python_schema=schema)
    with pytest.raises(CanonicalOrderError, match=r"Column 'bad': .*NaN"):
        writer.python_dicts_to_arrow_table([{"bad": {WithDict({float("nan"): 1})}}])


@pytest.mark.parametrize(
    ("item_type", "low", "high"),
    [
        (pa.float64(), -2.0, 1.0),
        (pa.large_string(), "A", "火"),
        (pa.large_binary(), b"A", b"\xff"),
        (
            pa.struct([("n", pa.int64()), ("s", pa.large_string())]),
            {"n": 2, "s": "z"},
            {"n": 10, "s": "a"},
        ),
    ],
)
def test_list_keys_skip_python_ranking(
    monkeypatch: pytest.MonkeyPatch, item_type: pa.DataType, low: Any, high: Any
) -> None:
    """Rank variable-width nullable list keys without decoding Python values."""
    from orcapod.semantic_types import logical_set_storage

    def unexpected(_keys: object) -> Never:
        pytest.fail("list keys entered Python ranking")

    monkeypatch.setattr(logical_set_storage, "_ordinal_column", unexpected)
    shape = pa.struct([("items", pa.large_list(item_type)), ("value", pa.int64())])
    tied = -0.0 if pa.types.is_floating(item_type) else low
    first = 0.0 if pa.types.is_floating(item_type) else low
    rows = [
        {"items": [first, high], "value": 0},
        {"items": [None], "value": 0},
        {"items": None, "value": 0},
        {"items": [tied], "value": 2},
        {"items": [], "value": 0},
        {"items": [first], "value": 1},
        {"items": [None, low], "value": 0},
    ]
    result = ordered_set_storage(rows, shape)
    assert result.equals(pa.array([rows[i] for i in (2, 4, 1, 6, 5, 3, 0)], type=shape))


@pytest.mark.parametrize("precomputed", [False, True])
def test_small_logical_sets_share_one_sort(
    monkeypatch: pytest.MonkeyPatch, precomputed: bool
) -> None:
    """Sort all rows of a flat set column in one pass without mixing their values."""
    from orcapod.semantic_types.precomputed_converters import SemanticSchemaConverter

    sort_indices = pc.sort_indices
    sizes: list[int] = []

    def record_size(table: pa.Table, *args: Any, **kwargs: Any) -> Any:
        sizes.append(table.num_rows)
        return sort_indices(table, *args, **kwargs)

    monkeypatch.setattr(pc, "sort_indices", record_size)
    converter = get_default_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    schema: dict[str, Any] = {"s": set[ExactPoint]}
    rows = [
        {"s": {ExactPoint(100 * i + 2, "x"), ExactPoint(100 * i + 10, "y")}}
        for i in range(32)
    ]
    converter.ensure_types_registered_for_schemas(Schema(schema))
    if precomputed:
        writer = SemanticSchemaConverter(converter, python_schema=schema)
        table = writer.python_dicts_to_arrow_table(rows)
    else:
        table = converter.python_dicts_to_arrow_table(rows, python_schema=schema)
    assert sizes == [64]
    assert table["s"].to_pylist() == [
        [{"a": 100 * i + 2, "b": "x"}, {"a": 100 * i + 10, "b": "y"}] for i in range(32)
    ]


def test_fixed_width_integer_list_keys_rank_columns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Project uniform integer lists into native scalar columns before ranking."""
    rank = pl.Series.rank
    ranked_types: list[pl.DataType] = []

    def record_type(series: pl.Series, *args: Any, **kwargs: Any) -> pl.Series:
        ranked_types.append(series.dtype)
        return rank(series, *args, **kwargs)

    monkeypatch.setattr(pl.Series, "rank", record_type)
    shape = pa.large_list(pa.large_list(pa.int64()))
    rows = [[[0, -7], [5, 0]], [[0, -7]], [[-5, 500]], [[0, -8]]]
    result = ordered_set_storage(rows, shape)
    assert result.equals(pa.array([rows[i] for i in (2, 3, 1, 0)], type=shape))
    assert ranked_types == [
        pl.Struct({"item_0": pl.Int64, "item_1": pl.Int64}),
        pl.List(pl.UInt32),
    ]


def test_nested_dicts_share_one_sort(monkeypatch: pytest.MonkeyPatch) -> None:
    """Order all dict fields in one pass, keeping entries with their parent."""

    @op.dataclass(frozen=True, eq=False)
    class Mapping:
        items: dict[str, int]

    sort_indices = pc.sort_indices
    sizes: list[int] = []

    def record_size(table: pa.Table, *args: Any, **kwargs: Any) -> Any:
        sizes.append(table.num_rows)
        return sort_indices(table, *args, **kwargs)

    monkeypatch.setattr(pc, "sort_indices", record_size)
    stored = _stored(_source([{Mapping({"z": 2, "a": i}) for i in range(8)}], Mapping))
    assert sizes == [16, 8]
    assert stored["site0"] == [
        {"items": [{"key": "a", "value": i}, {"key": "z", "value": 2}]}
        for i in range(8)
    ]


def test_list_of_struct_sets_shares_one_sort(monkeypatch: pytest.MonkeyPatch) -> None:
    """Batch the sets in a list, preserving the list order and empty sets."""
    sort_indices = pc.sort_indices
    sizes: list[int] = []

    def record_size(table: pa.Table, *args: Any, **kwargs: Any) -> Any:
        sizes.append(table.num_rows)
        return sort_indices(table, *args, **kwargs)

    monkeypatch.setattr(pc, "sort_indices", record_size)
    converter = get_default_context().type_converter
    schema = {"s": list[set[ExactPoint]]}
    converter.ensure_types_registered_for_schemas(Schema(schema))
    data = [
        {
            "s": [{ExactPoint(i + 10, "z"), ExactPoint(i + 2, "a")} for i in range(32)]
            + [set()]
        }
    ]
    result = converter.python_dicts_to_arrow_table(data, python_schema=schema)
    assert sizes == [64]
    assert result["s"].to_pylist() == [
        [[{"a": i + 2, "b": "a"}, {"a": i + 10, "b": "z"}] for i in range(32)] + [[]]
    ]


@pytest.mark.usefixtures("registered_types")
def test_non_struct_sets_and_containers_skip_storage_ordering(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep native order for primitive containers and scalar logical sets."""

    def unexpected(*_args: Any, **_kwargs: Any) -> Never:
        pytest.fail("a non-struct set entered storage ordering")

    monkeypatch.setattr(pc, "sort_indices", unexpected)
    converter = get_default_context().type_converter
    schema: dict[str, Any] = {
        "text": str,
        "dict": dict[str, int],
        "list": list[bytes],
        "set": set[int],
        "builtin": list[set[Path]],
        "custom": list[set[Reading]],
    }
    converter.ensure_types_registered_for_schemas(Schema(schema))
    row = {
        "text": "value",
        "dict": {"z": 2, "a": 1},
        "list": [b"z", b"a"],
        "set": {2, 1},
        "builtin": [{Path("/z"), Path("/a")}],
        "custom": [{Reading(2), Reading(-1)}],
    }
    expected = {
        "text": "value",
        "dict": [{"key": "a", "value": 1}, {"key": "z", "value": 2}],
        "list": [b"z", b"a"],
        "set": [1, 2],
        "builtin": [["/a", "/z"]],
        "custom": [[-1.0, 2.0]],
    }
    for count in (1, 2):
        table = converter.python_dicts_to_arrow_table(
            [row] * count, python_schema=schema
        )
        assert table.to_pylist() == [expected] * count


@pytest.mark.usefixtures("registered_types")
def test_scalar_logical_sets_validate_once_per_column(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Check for duplicates across a column without mixing set rows."""
    from orcapod.semantic_types import logical_set_storage

    validate = logical_set_storage._validate_scalar_column
    sizes: list[int] = []

    def record_size(storage: pa.LargeListArray[Any]) -> pa.LargeListArray[Any]:
        sizes.append(len(storage.values))
        return validate(storage)

    monkeypatch.setattr(logical_set_storage, "_validate_scalar_column", record_size)
    converter = get_default_context().type_converter
    schema = {"s": set[Word]}
    converter.ensure_types_registered_for_schemas(Schema(schema))
    rows = [{"s": {Word("z"), Word("A")}} for _ in range(8)]
    table = converter.python_dicts_to_arrow_table(rows, python_schema=schema)
    assert table["s"].to_pylist() == [["a", "z"]] * 8
    assert sizes == [16]


@dataclasses.dataclass
class PointSetWrapper:
    """A user class nesting a logical set inside an ordered list column."""

    entries: set[ExactPoint]


def test_wrapped_struct_sets_share_one_sort(monkeypatch: pytest.MonkeyPatch) -> None:
    """Batch an array of wrapper structs without changing list positions."""
    original_sort = pc.sort_indices
    sort_sizes: list[int] = []

    def record_size(values: Any, *args: Any, **kwargs: Any) -> Any:
        sort_sizes.append(len(values))
        return original_sort(values, *args, **kwargs)

    monkeypatch.setattr(pc, "sort_indices", record_size)
    converter = get_default_context().type_converter
    schema = {"s": list[PointSetWrapper]}
    values = [
        PointSetWrapper({ExactPoint(i + 10, "z"), ExactPoint(i + 2, "a")})
        for i in range(32)
    ] + [PointSetWrapper(set())]
    result = converter.python_dicts_to_arrow_table(
        [{"s": values}], python_schema=schema
    )
    assert sort_sizes == [64]
    assert result["s"].to_pylist() == [
        [
            {"entries": [{"a": i + 2, "b": "a"}, {"a": i + 10, "b": "z"}]}
            for i in range(32)
        ]
        + [{"entries": []}]
    ]


@dataclasses.dataclass(frozen=True)
class PathEntry:
    """A structural set item whose nested Path needs logical decoding."""

    number: int
    path: Path


@pytest.mark.usefixtures("registered_types")
@pytest.mark.parametrize("precomputed", [False, True])
def test_logical_sets_round_trip_through_struct_dicts(precomputed: bool) -> None:
    """Pass Python storage values to logical decoders in both direct writers."""
    from orcapod.semantic_types.precomputed_converters import SemanticSchemaConverter

    converter = get_default_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    schema = {"entries": set[PathEntry], "words": set[Word]}
    converter.ensure_types_registered_for_schemas(Schema(schema))
    row = {"entries": {PathEntry(2, Path("/a"))}, "words": {Word("a")}}
    if precomputed:
        writer = SemanticSchemaConverter(converter, schema)
        restored = writer.struct_dict_to_python_dict(
            writer.python_dict_to_struct_dict(row)
        )
    else:
        encoded = converter.python_dicts_to_struct_dicts([row], schema)
        (restored,) = converter.struct_dict_to_python_dict(
            encoded, converter.python_schema_to_arrow_schema(schema)
        )
    assert restored == row
    (word,) = restored["words"]
    assert type(word.text) is str


@dataclasses.dataclass(frozen=True, eq=False)
class IdentityPoint:
    """Distinct Python objects can have equal stored keys."""

    value: int


def test_small_wrapped_struct_sets_skip_column_sort(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Order small sets by their stored keys without a column-wide sort."""

    def unexpected(*_args: Any, **_kwargs: Any) -> Never:
        pytest.fail("small struct sets entered the column-wide sort")

    monkeypatch.setattr(pc, "sort_indices", unexpected)
    converter = get_default_context().type_converter
    schema = {"s": list[PointSetWrapper]}
    values = [
        PointSetWrapper({ExactPoint(10, "z"), ExactPoint(2, "a")}),
        PointSetWrapper(set()),
        PointSetWrapper({ExactPoint(2, "z"), ExactPoint(2, "a")}),
    ]
    result = converter.python_dicts_to_arrow_table(
        [{"s": values}], python_schema=schema
    )
    assert result["s"].to_pylist() == [
        [
            {"entries": [{"a": 2, "b": "a"}, {"a": 10, "b": "z"}]},
            {"entries": []},
            {"entries": [{"a": 2, "b": "a"}, {"a": 2, "b": "z"}]},
        ]
    ]

    duplicates = {"s": {IdentityPoint(2), IdentityPoint(2)}}
    with pytest.raises(CanonicalOrderError, match=r"Column 's': duplicate"):
        converter.python_dicts_to_arrow_table(
            [duplicates], python_schema={"s": set[IdentityPoint]}
        )


def test_warm_native_table_writers_skip_checked_set_dispatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reuse native dispatch for the same schema without another field scan."""
    from orcapod.semantic_types.precomputed_converters import SemanticSchemaConverter

    converter = get_default_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    schema = {"path": set[Path], "mapping": dict[int, int]}
    rows = [{"path": set(), "mapping": {}}]
    expected = converter.python_dicts_to_arrow_table(rows, python_schema=schema)
    writer = SemanticSchemaConverter(converter, schema)

    def unexpected(*_args: Any, **_kwargs: Any) -> Never:
        pytest.fail("native write entered checked-set column encoding")

    monkeypatch.setattr(converter, "_encode_set_columns", unexpected)
    monkeypatch.setattr(converter, "_checked_set_columns", unexpected, raising=False)
    assert converter.python_dicts_to_arrow_table(rows, python_schema=schema).equals(
        expected
    )
    assert writer.python_dicts_to_arrow_table(rows).equals(expected)


def test_plain_columns_use_native_converters() -> None:
    """Keep built-in sets and plain values out of the logical-set implementation."""
    from orcapod.semantic_types.precomputed_converters import SemanticSchemaConverter

    converter = get_default_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    schema = {
        "path": set[Path],
        "mapping": dict[int, int],
        "items": list[int],
        "binary": bytes,
        "scalar": int,
    }
    converter.ensure_types_registered_for_schemas(Schema(schema))
    writer = SemanticSchemaConverter(converter, schema)
    rows = [
        {
            "path": {Path("/b")},
            "mapping": {},
            "items": [2],
            "binary": b"b",
            "scalar": 7,
        },
        {"path": set(), "mapping": {1: 2}, "items": [], "binary": b"a", "scalar": 2},
    ]
    entered: set[str] = set()

    def record_call(frame: Any, event: str, _arg: Any) -> None:
        if event == "call":
            code = frame.f_code
            if code.co_filename.endswith("/logical_set_storage.py") or code.co_name in {
                "_encode_elements",
                "_native_sort",
                "table_from_storage",
            }:
                entered.add(code.co_name)

    previous = sys.getprofile()
    sys.setprofile(record_call)
    try:
        result = converter.python_dicts_to_arrow_table(rows, python_schema=schema)
        precomputed = writer.python_dicts_to_arrow_table(rows)
    finally:
        sys.setprofile(previous)

    assert result["path"].to_pylist() == [["/b"], []]
    assert result.equals(precomputed)
    assert entered == set()


@pytest.mark.usefixtures("registered_types")
def test_short_scalar_sets_validate_without_grouping(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One- and two-item sets use column-wide adjacency with row boundaries."""
    from orcapod.semantic_types import logical_set_storage

    def unexpected(*_args: Any, **_kwargs: Any) -> Never:
        pytest.fail("small custom scalar sets entered Arrow grouping")

    monkeypatch.setattr(logical_set_storage, "_require_distinct", unexpected)
    converter = get_default_context().type_converter
    schema = {"s": set[Word]}
    rows = [{"s": {Word("z"), Word("A")}}, {"s": {Word("Z")}}, {"s": set()}]
    result = converter.python_dicts_to_arrow_table(rows, python_schema=schema)
    assert result["s"].to_pylist() == [["a", "z"], ["z"], []]

    rows[1]["s"] = {Word("Z"), Word("z")}
    with pytest.raises(CanonicalOrderError, match=r"Column 's': duplicate"):
        converter.python_dicts_to_arrow_table(rows, python_schema=schema)


@dataclasses.dataclass(frozen=True)
class OverridePoint:
    z: int
    label: str


@pytest.mark.parametrize(
    "override_type",
    [
        pa.large_list(pa.struct([("z", pa.int64()), ("label", pa.large_string())])),
        pa.large_list(pa.struct([("z", pa.int32()), ("label", pa.large_string())])),
        pa.list_(pa.struct([("z", pa.float64()), ("label", pa.string())])),
        pa.list_(pa.struct([("z", pa.int16()), ("label", pa.string())]), 2),
        pa.large_list(pa.struct([("label", pa.string()), ("z", pa.int32())])),
        pa.large_list(pa.struct([("z", pa.int32())])),
    ],
)
def test_precomputed_logical_set_arrow_override(override_type: pa.DataType) -> None:
    """An explicit Arrow builder can coerce the stored values to another type."""
    from orcapod.semantic_types.precomputed_converters import SemanticSchemaConverter

    converter = get_default_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    python_schema = {"s": set[OverridePoint]}
    converter.ensure_types_registered_for_schemas(Schema(python_schema))
    writer = SemanticSchemaConverter(converter, python_schema)
    schema = pa.schema([("s", override_type)], metadata={b"override": b"yes"})
    # These values have the same order under main's repr sort and the declared
    # struct order, so the same assertions exercise both revisions.
    values = [{"s": {OverridePoint(12, "b"), OverridePoint(11, "a")}}]
    expected = pa.Table.from_pylist(
        [{"s": [{"z": 11, "label": "a"}, {"z": 12, "label": "b"}]}],
        schema=schema,
    )
    assert writer.python_dicts_to_arrow_table(values, schema).equals(
        expected, check_metadata=True
    )


@dataclasses.dataclass(frozen=True)
class OverrideDate:
    day: date


def test_precomputed_logical_set_override_keeps_timestamp_precision() -> None:
    """The override can store precision that the inferred field would discard."""
    from orcapod.semantic_types.precomputed_converters import SemanticSchemaConverter

    converter = get_default_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    python_schema = {"s": set[OverrideDate]}
    converter.ensure_types_registered_for_schemas(Schema(python_schema))
    writer = SemanticSchemaConverter(converter, python_schema)
    schema = pa.schema([("s", pa.list_(pa.struct([("day", pa.timestamp("us"))])))])
    first, second = datetime(2026, 1, 1, 11), datetime(2026, 1, 1, 15)
    expected = pa.Table.from_pylist(
        [{"s": [{"day": first}, {"day": second}]}], schema=schema
    )
    rows = [{"s": {OverrideDate(second), OverrideDate(first)}}]
    assert writer.python_dicts_to_arrow_table(rows, schema).equals(expected)


def test_alternating_native_writes_skip_checked_set_dispatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Native columns bypass checked-set dispatch even when schemas alternate."""
    converter = create_registry().get_context().type_converter
    assert isinstance(converter, UniversalTypeConverter)
    cases: list[tuple[list[dict[str, Any]], dict[str, type]]] = [
        ([{"p": set()}], {"p": set[Path]}),
        ([{"d": {}}], {"d": dict[int, int]}),
        ([{"items": [1]}], {"items": list[int]}),
        ([{"items": ["x"]}], {"items": list[str]}),
    ]
    expected = [
        converter.python_dicts_to_arrow_table(rows, python_schema=schema)
        for rows, schema in cases
    ]

    def unexpected(*_args: Any, **_kwargs: Any) -> Never:
        pytest.fail("native write entered checked-set dispatch")

    for name in ("_checked_set_columns", "_encode_set_columns", "_storage_table"):
        monkeypatch.setattr(converter, name, unexpected, raising=False)
    for _ in range(2):
        for (rows, schema), table in zip(cases, expected, strict=True):
            assert converter.python_dicts_to_arrow_table(
                rows, python_schema=schema
            ).equals(table)
    # A previously unseen native list schema also skips specialization.
    assert converter.python_dicts_to_arrow_table(
        [{"extra": [2]}], python_schema={"extra": list[int]}
    ).to_pylist() == [{"extra": [2]}]
