"""Custom codecs own the storage of their Python classes (ITL-1591)."""

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, cast

import numpy as np
import pyarrow as pa
import pytest
from typing_extensions import override

from orcapod import contexts
from orcapod.core.data_function import PythonDataFunction
from orcapod.core.function_pod import FunctionPod
from orcapod.logical_types import make_arrow_extension_type, make_polars_extension_type
from orcapod.logical_types.base_logical_type import BaseLogicalType
from orcapod.logical_types.protocols import TypeConverterProtocol
from orcapod.semantic_types import UniversalTypeConverter
from orcapod.sources import DictSource


@dataclass(frozen=True)
class Payload:
    entries: dict[np.float32, int]


_STORAGE = pa.large_list(pa.struct([("key", pa.float64()), ("value", pa.int64())]))
_METADATA = b'{"value_hash":"stored"}'


class PayloadCodec(BaseLogicalType):
    logical_type_name = "test.itl1591.payload"
    python_type = Payload

    @override
    def get_arrow_extension_type(self) -> pa.ExtensionType:
        factory = make_arrow_extension_type(self.logical_type_name, _STORAGE, _METADATA)
        return cast("Callable[[], pa.ExtensionType]", factory)()

    def get_polars_extension_type(self) -> Any:
        factory = make_polars_extension_type(
            self.logical_type_name, _STORAGE, _METADATA.decode("ascii")
        )
        return cast("Callable[[], Any]", factory)()

    def python_to_storage(
        self, value: Payload, converter: TypeConverterProtocol | None
    ) -> list[dict[str, float | int]]:
        return [
            {"key": float(key), "value": item}
            for key, item in sorted(value.entries.items())
        ]

    def storage_to_python(
        self,
        storage_value: list[dict[str, float | int]],
        converter: TypeConverterProtocol | None,
    ) -> Payload:
        return Payload(
            {np.float32(pair["key"]): int(pair["value"]) for pair in storage_value}
        )


class PayloadFactory:
    def supports_class(self, python_type: type) -> bool:
        return python_type is Payload

    def create_for_python_type(
        self, python_type: type, converter: TypeConverterProtocol
    ) -> PayloadCodec:
        assert self.supports_class(python_type)
        return PayloadCodec()

    def reconstruct_from_arrow(
        self,
        arrow_extension_name: str,
        storage_type: pa.DataType,
        metadata: dict[str, Any],
        converter: TypeConverterProtocol,
    ) -> PayloadCodec:
        return PayloadCodec()


@pytest.mark.parametrize("route", ["converter", "source"])
def test_first_python_declaration_respects_custom_factory(route: str) -> None:
    context = contexts.create_registry().get_context("v1")
    converter = context.type_converter
    assert isinstance(converter, UniversalTypeConverter)
    converter.register_logical_type_factory(PayloadFactory(), python_bases=(Payload,))
    assert converter.get_logical_type(Payload) is None

    payload = Payload({np.float32(0.5): 4, np.float32(1.25): 7})
    rows: list[dict[str, Any]] = [{"id": 1, "payload": payload}]
    schema = {"id": int, "payload": Payload}
    if route == "converter":
        table = converter.python_dicts_to_arrow_table(rows, python_schema=schema)
    else:
        table = (
            DictSource(
                rows,
                "id",
                data_schema=schema,
                tag_only_columns=True,
                data_context=context,
            )
            .as_table()
            .select(["id", "payload"])
        )
    arrow_type = table.schema.field("payload").type
    assert isinstance(arrow_type, pa.ExtensionType)
    assert arrow_type.storage_type == _STORAGE
    assert converter.arrow_table_to_python_dicts(table) == rows


def test_function_pod_from_fn_respects_custom_factory() -> None:
    context = contexts.create_registry().get_context("v1")
    converter = context.type_converter
    assert isinstance(converter, UniversalTypeConverter)
    converter.register_logical_type_factory(PayloadFactory(), python_bases=(Payload,))
    assert converter.get_logical_type(Payload) is None

    def count_entries(payload: Payload) -> int:
        return len(payload.entries)

    pod = FunctionPod.from_fn(count_entries, "count", data_context=context)
    assert pod.input_data_schema["payload"] is Payload
    data_function = pod.data_function
    assert isinstance(data_function, PythonDataFunction)
    assert data_function.data_context is context
