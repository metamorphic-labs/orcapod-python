"""
Pre-computed column converters for efficient semantic type conversion.

This module provides a way to pre-analyze schemas and create optimized
conversion functions for each column, eliminating runtime schema parsing
and type detection overhead.
"""

from __future__ import annotations

from typing import Any
from collections.abc import Callable
import pyarrow as pa


from orcapod.errors import LogicalSetCanonicalOrderError
from orcapod.semantic_types.universal_converter import UniversalTypeConverter
from orcapod.utils.arrow_utils import table_from_storage


class SemanticSchemaConverter:
    def __init__(
        self,
        universal_converter: UniversalTypeConverter,
        python_schema: dict[str, type] | None = None,
        arrow_schema: pa.Schema | None = None,
    ):
        """
        self.universal_converter = universal_converter
        """
        self.universal_converter = universal_converter

        if python_schema is not None:
            self.python_schema = python_schema
            self.arrow_schema = self.universal_converter.python_schema_to_arrow_schema(
                python_schema
            )
        elif arrow_schema is not None:
            self.arrow_schema = arrow_schema
            self.python_schema = self.universal_converter.arrow_schema_to_python_schema(
                arrow_schema
            )
        else:
            raise ValueError(
                "Either python_schema or arrow_schema must be provided to initialize SemanticSchemaConverter."
            )

        # Pre-compute converters for each field
        self._checked_columns = self.universal_converter._checked_set_columns(
            self.python_schema, self.arrow_schema
        )
        self._python_to_arrow_converters: dict[str, Callable[[Any], Any]] = {}
        self._arrow_to_python_converters: dict[str, Callable[[Any], Any]] = {}

        for field_name, python_type in self.python_schema.items():
            encode = self.universal_converter.get_python_to_arrow_converter(python_type)
            field_type = self.arrow_schema.field(field_name).type
            storage = (
                field_type.storage_type
                if isinstance(field_type, pa.ExtensionType)
                else field_type
            )
            if self.universal_converter._contains_checked_set(python_type, storage):
                encode = self._with_column(encode, field_name)
            self._python_to_arrow_converters[field_name] = encode

        for field in self.arrow_schema:
            self._arrow_to_python_converters[field.name] = (
                self.universal_converter.get_arrow_to_python_converter(field.type)
            )

    @staticmethod
    def _with_column(encode: Callable[[Any], Any], name: str) -> Callable[[Any], Any]:
        """Add the column to errors from a logical-set converter."""

        def convert(value: Any) -> Any:
            try:
                return encode(value)
            except LogicalSetCanonicalOrderError as exc:
                raise LogicalSetCanonicalOrderError(f"Column {name!r}: {exc}") from exc

        return convert

    def python_dict_to_struct_dict(self, record: dict[str, Any]) -> dict[str, Any]:
        """
        Convert a single Python dictionary to an Arrow-compatible struct dictionary.
        """
        if not record:
            raise ValueError("Cannot convert empty record")

        return self.python_dicts_to_struct_dicts([record])[0]

    def python_dicts_to_struct_dicts(
        self, data: list[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        """
        Convert a list of Python dictionaries to a list of Arrow-compatible struct dictionaries.
        """
        return self._convert_rows(data, self._python_to_arrow_converters)

    def _convert_rows(
        self, data: list[dict[str, Any]], converters: dict[str, Callable[[Any], Any]]
    ) -> list[dict[str, Any]]:
        """Apply the selected precomputed converters, keeping missing cells null."""
        if not data:
            raise ValueError("Cannot convert empty data list")

        converted_data = []
        for record in data:
            converted_record = {}
            for field_name, converter in converters.items():
                # TODO: test the case of None/missing value
                value = record.get(field_name)
                if value is None:
                    converted_record[field_name] = None
                else:
                    # Convert using the pre-computed converter
                    converted_record[field_name] = converter(value)
            converted_data.append(converted_record)

        return converted_data

    def struct_dicts_to_python_dicts(
        self, struct_dicts: list[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        """
        Convert a list of Arrow-compatible struct dictionaries back to Python dictionaries.
        """
        if not struct_dicts:
            raise ValueError("Cannot convert empty struct dicts list")

        # TODO: benchmark which approach of conversion would be faster
        # 1) turn pylist to pydict and then convert each column at once
        # 2) convert each row separately
        converted_data = []
        for struct_dict in struct_dicts:
            converted_record = {}
            for field_name, converter in self._arrow_to_python_converters.items():
                value = struct_dict.get(field_name)
                if value is None:
                    converted_record[field_name] = None
                else:
                    # Convert using the pre-computed converter
                    converted_record[field_name] = converter(value)
            converted_data.append(converted_record)

        return converted_data

    def struct_dict_to_python_dict(self, struct_dict: dict[str, Any]) -> dict[str, Any]:
        """
        Convert a single Arrow-compatible struct dictionary back to a Python dictionary.
        """
        if not struct_dict:
            raise ValueError("Cannot convert empty struct dict")

        return self.struct_dicts_to_python_dicts([struct_dict])[0]

    def python_dicts_to_arrow_table(
        self,
        data: list[dict[str, Any]],
        arrow_schema: pa.Schema | None = None,
    ) -> pa.Table:
        """
        Convert a list of Python dictionaries to an Arrow table using pre-computed converters.

        Args:
            data: List of Python dictionaries to convert.
            arrow_schema: Optional Arrow schema override. When provided it is
                used instead of the pre-computed ``self.arrow_schema``.  Useful
                when the caller needs to enforce specific field types or nullable
                flags that differ from what was inferred at construction time.
        """
        if not self._checked_columns:
            return pa.Table.from_pylist(
                self.python_dicts_to_struct_dicts(data),
                schema=arrow_schema or self.arrow_schema,
            )

        schema = self.arrow_schema if arrow_schema is None else arrow_schema
        checked_columns = (
            self._checked_columns
            if schema is self.arrow_schema
            else self.universal_converter._explicit_checked_columns(
                self.python_schema, schema
            )
        )
        encoded_columns = (
            self.universal_converter._encode_set_columns(
                data, checked_columns, allow_explicit_null=True
            )
            if checked_columns
            else {}
        )
        converters = self._python_to_arrow_converters
        if encoded_columns or schema is not self.arrow_schema:
            remaining_names = set(schema.names)
            remaining_names.difference_update(
                schema.field(index).name for index in encoded_columns
            )
            converters = {
                name: converter
                for name, converter in converters.items()
                if name in remaining_names
            }
        struct_dicts = self._convert_rows(data, converters)
        if not encoded_columns:
            return pa.Table.from_pylist(struct_dicts, schema=schema)
        return table_from_storage(struct_dicts, schema, encoded_columns=encoded_columns)

    def arrow_table_to_python_dicts(self, table: pa.Table) -> list[dict[str, Any]]:
        """
        Convert an Arrow table to a list of Python dictionaries using pre-computed converters.
        """
        if not table:
            raise ValueError("Cannot convert empty table")

        struct_dicts = table.to_pylist()
        return self.struct_dicts_to_python_dicts(struct_dicts)
