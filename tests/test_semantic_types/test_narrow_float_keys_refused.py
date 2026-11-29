"""The narrow-float key and element rule applies at Python declaration boundaries."""

from __future__ import annotations

import dataclasses
from typing import Any, cast
from unittest.mock import Mock

import numpy as np
import pyarrow as pa
import pytest

from orcapod import contexts, function_pod
from orcapod.core.datagrams import Data, Datagram, Tag
from orcapod.core.nodes import SourceJobNode, SourceNode
from orcapod.core.sources import DictSource, ListSource, PollingSource
from orcapod.protocols.core_protocols.sources import DynamicSourceProtocol
from orcapod.semantic_types.narrow_float_keys import (
    NARROW_FLOAT_KEYS_NOT_SUPPORTED as NOT_SUPPORTED,
    NarrowFloatKeyError,
)
from orcapod.types import Schema

D = dict[np.float32, int]
S = set[np.float32]

# Declared Python types that hold a float32 key or element, with a value of each.
PYTHON_TYPES: list[tuple[str, Any, Any]] = [
    ("dict", D, {np.float32(0.5): 1}),
    ("set", S, {np.float32(0.5)}),
    ("optional_dict", D | None, None),
    ("optional_set", S | None, None),
    ("dict_in_a_list", list[D], [{np.float32(0.5): 1}]),
    ("set_in_a_list", list[S], [{np.float32(0.5)}]),
    ("dict_as_a_dict_value", dict[str, D], {"a": {np.float32(0.5): 1}}),
    ("optional_key", dict[np.float32 | None, int], {np.float32(0.5): 1}),
    ("half_dict", dict[np.float16, int], {np.float16(0.5): 1}),
    ("half_set", set[np.float16], {np.float16(0.5)}),
]
PYTHON_CASES = [
    pytest.param(python_type, value, id=name)
    for name, python_type, value in PYTHON_TYPES
]

# Declared Python types that must keep working, with a value of each.
ACCEPTED_PYTHON: dict[str, tuple[Any, Any]] = {
    "plain": (np.float32, np.float32(0.5)),
    "listed": (list[np.float32], [np.float32(0.5), np.float32(1.5)]),
    "dict_value": (dict[str, np.float32], {"a": np.float32(0.5)}),
    "wide_key": (dict[float, int], {1e-50: 1, 2e-50: 2}),
    "wide_set": (set[float], {1e-50, 2e-50}),
}


@dataclasses.dataclass
class HoldsNarrowKey:
    """A user class with a float32-keyed dict field."""

    d: dict[np.float32, int]


@dataclasses.dataclass
class Nested:
    inner: HoldsNarrowKey


class TestPythonDeclarations:
    """A type declared in Python is refused when it is declared."""

    @pytest.mark.parametrize(("python_type", "value"), PYTHON_CASES)
    def test_the_converter_refuses_an_explicit_schema(
        self, python_type: Any, value: Any
    ) -> None:
        with pytest.raises(NarrowFloatKeyError, match=NOT_SUPPORTED):
            contexts.resolve_context(None).type_converter.python_dicts_to_arrow_table(
                [{"k": value}], python_schema={"k": python_type}
            )

    @pytest.mark.parametrize(("python_type", "value"), PYTHON_CASES)
    @pytest.mark.parametrize("kind", [Datagram, Tag, Data])
    def test_a_datagram_refuses_it_when_built(
        self, kind: type[Datagram], python_type: Any, value: Any
    ) -> None:
        """At construction, before any table is asked for; in either column order."""
        for columns in (
            {"k": python_type, "x": int, "y": str},
            {"y": str, "x": int, "k": python_type},
        ):
            with pytest.raises(NarrowFloatKeyError) as raised:
                kind({"k": value, "x": 1, "y": "a"}, python_schema=columns)
            assert "Column 'k'" in str(raised.value)
            assert NOT_SUPPORTED in str(raised.value)

    @pytest.mark.parametrize(("python_type", "value"), PYTHON_CASES)
    def test_a_source_with_a_python_schema_refuses_it(
        self, python_type: Any, value: Any
    ) -> None:
        with pytest.raises(NarrowFloatKeyError) as raised:
            DictSource(
                [{"id": 1, "g": "a", "x": 1, "k": value}],
                tag_columns=["id", "g"],
                tag_only_columns=True,
                data_schema={"id": int, "g": str, "x": int, "k": python_type},
            )
        assert "'k'" in str(raised.value)

    @pytest.mark.parametrize("declared", [tuple[D, D], tuple[int, D]], ids=str)
    def test_a_tuple_field_is_refused(self, declared: Any) -> None:
        """A dict in a tuple: where a tuple type is converted (a datagram)."""
        with pytest.raises(NarrowFloatKeyError, match="Column 'k'"):
            Datagram({"k": ({}, {}), "x": 1}, python_schema={"k": declared, "x": int})

    def test_a_list_source_refuses_it(self) -> None:
        with pytest.raises(NarrowFloatKeyError, match=NOT_SUPPORTED):
            ListSource("k", [{np.float32(0.5): 1}], data_schema={"k": D})

    def test_a_nested_user_class_field_is_refused(self) -> None:
        with pytest.raises(
            NarrowFloatKeyError, match=r"Nested\.inner.*HoldsNarrowKey\.d"
        ):
            DictSource(
                [{"id": 1, "c": cast(Any, [Nested(HoldsNarrowKey({}))])}],
                tag_columns="id",
                data_schema={"id": int, "c": list[Nested | None]},
            )

    @pytest.mark.parametrize(
        "declared",
        [D, S, list[S], dict[str, D], Nested, set[np.float16], dict[np.float16, int]],
        ids=str,
    )
    @pytest.mark.parametrize("asynchronous", [False, True])
    def test_a_function_pod_refuses_a_declared_output_when_defined(
        self, declared: Any, asynchronous: bool
    ) -> None:
        if asynchronous:

            async def produce(x: int) -> Any:
                raise AssertionError("never called")
        else:

            def produce(x: int) -> Any:
                raise AssertionError("never called")

        produce.__annotations__ = {"x": int, "return": declared}
        with pytest.raises(NarrowFloatKeyError, match=NOT_SUPPORTED):
            function_pod(output_keys="o")(produce)

    @pytest.mark.parametrize("declared", [D, S, list[S], dict[str, D]], ids=str)
    def test_a_function_pod_refuses_a_declared_input_when_defined(
        self, declared: Any
    ) -> None:
        """Whichever parameter declares it, of several."""
        for declared_types in (
            {"a": int, "b": declared, "c": str, "return": int},
            {"a": declared, "b": int, "c": str, "return": int},
        ):

            def consume(a, b, c):  # noqa: ANN001, ANN202 - annotated below
                raise AssertionError("never called")

            consume.__annotations__ = declared_types
            with pytest.raises(NarrowFloatKeyError, match=NOT_SUPPORTED):
                function_pod(output_keys="o")(consume)

    def test_a_function_pod_refuses_one_of_several_outputs(self) -> None:
        def produce(x: int) -> tuple[int, dict[np.float32, int], str]:
            raise AssertionError("never called")

        with pytest.raises(NarrowFloatKeyError) as raised:
            function_pod(output_keys=["n", "d", "s"])(produce)
        assert "'d'" in str(raised.value)

    def test_what_must_keep_working_keeps_working(self) -> None:
        """float32 as a plain value, list element and dict value; float64 keys."""
        values = {name: value for name, (_, value) in ACCEPTED_PYTHON.items()}
        schema = {
            name: python_type for name, (python_type, _) in ACCEPTED_PYTHON.items()
        }
        for order in (list(schema), list(schema)[::-1]):
            datagram = Datagram(
                {name: values[name] for name in order},
                python_schema={name: schema[name] for name in order},
            )
            read = Datagram(datagram.as_table()).as_dict()
            assert read["wide_key"] == {1e-50: 1, 2e-50: 2}
            assert read["wide_set"] == {1e-50, 2e-50}
            assert read["dict_value"] == {"a": 0.5}
            assert read["listed"] == [0.5, 1.5]
            assert read["plain"] == 0.5

        @function_pod(output_keys=["v", "w"])
        def keep(
            listed: list[float],
        ) -> tuple[dict[str, np.float32], dict[float, int]]:
            return {"a": np.float32(listed[0])}, {1e-50: 1, 2e-50: 2}

        source = DictSource(
            [{"id": 1, **values}],
            tag_columns=["id"],
            tag_only_columns=True,
            data_schema={"id": int, **schema},
        )
        ((_, data),) = list(keep.pod(source).iter_data())
        assert data.as_dict() == {"v": {"a": 0.5}, "w": {1e-50: 1, 2e-50: 2}}


@dataclasses.dataclass
class _HalfDictField:
    values: list[dict[np.float16, int]]


@dataclasses.dataclass
class _HalfSetField:
    values: set[np.float16]


@pytest.mark.parametrize(
    "instance",
    [_HalfDictField([{np.float16(0.5): 1}]), _HalfSetField({np.float16(0.5)})],
)
def test_datagram_refuses_declared_half_float_field(instance: Any) -> None:
    with pytest.raises(NarrowFloatKeyError, match=r"Column 'k'.*values"):
        Data({"k": instance}, python_schema={"k": type(instance)})


@pytest.mark.parametrize(
    ("value", "annotation"),
    [
        ({np.float32(0.5): 1}, dict[np.float32, int]),
        ({np.float32(0.5)}, set[np.float32]),
    ],
)
@pytest.mark.parametrize("route", ["data", "converter"])
def test_undeclared_float32_dict_and_set_are_accepted(
    value: Any, annotation: Any, route: str
) -> None:
    context = contexts.create_registry().get_context("v1")
    converter = context.type_converter
    rows = [{"k": value}]
    if route == "data":
        row = Data(rows[0], data_context=context)
        table = row.as_table()
    else:
        table = converter.python_dicts_to_arrow_table(rows)
    assert converter.arrow_table_to_python_dicts(table) == rows
    with pytest.raises(NarrowFloatKeyError):
        converter.python_dicts_to_arrow_table(rows, python_schema={"k": annotation})


def test_polling_source_refuses_python_schema_without_fetching() -> None:
    impl = Mock(spec=DynamicSourceProtocol)
    impl.schema.return_value = {"id": int, "k": set[np.float16]}
    with pytest.raises(NarrowFloatKeyError, match="Column 'k'"):
        PollingSource(impl, "id", source_id="poll", record_id_columns="id")
    impl.fetch.assert_not_called()


def test_source_slot_checks_explicit_python_declaration_even_with_arrow_override() -> (
    None
):
    data = Schema({"k": dict[np.float32, int]})
    with pytest.raises(NarrowFloatKeyError, match="Column 'k'"):
        SourceNode("input", Schema({}), data)
    source = DictSource([{"id": 1, "k": {"a": 1}}], tag_columns="id")
    with pytest.raises(NarrowFloatKeyError, match="Column 'k'"):
        SourceJobNode(
            "input",
            bound_source=source,
            data_schema=data,
            arrow_schemas=source.arrow_schemas,
        )


def test_datagram_checks_new_python_declaration_next_to_an_arrow_declaration() -> None:
    with pytest.raises(NarrowFloatKeyError, match="Column 'k'"):
        Data({"id": 1}).with_columns(
            {"k": dict[np.float32, int], "v": pa.int64()}, k={}, v=1
        )
