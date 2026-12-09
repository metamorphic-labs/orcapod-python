"""Closing a source slot's row iterator closes the bound source's iterator."""

from __future__ import annotations

from collections.abc import Iterator

import pyarrow as pa
import pytest

from orcapod.core.nodes.source_node import SourceJobNode
from orcapod.core.sources import ArrowTableSource
from orcapod.protocols.core_protocols import DataProtocol, TagProtocol


def _source() -> ArrowTableSource:
    schema = pa.schema(
        [
            pa.field("key", pa.large_string(), nullable=False),
            pa.field("group", pa.large_string(), nullable=False),
            pa.field("value", pa.int64(), nullable=False),
            pa.field("weight", pa.float64(), nullable=False),
        ]
    )
    table = pa.table(
        {
            "key": ["a", "b", "c"],
            "group": ["x", "y", "x"],
            "value": [1, 2, 3],
            "weight": [0.5, 1.5, 2.5],
        },
        schema=schema,
    )
    return ArrowTableSource(table, tag_columns=["key", "group"], tag_only_columns=True)


@pytest.mark.parametrize("form", ["exact", "declared"])
def test_closing_a_slot_iterator_closes_the_source_iterator(
    monkeypatch: pytest.MonkeyPatch, form: str
) -> None:
    """A caller that reads one row and closes the slot's iterator closes the bound
    source's iterator too, so its cleanup runs, for an exact fit and for a source
    given in the declared form (CodeRabbit on PR 733)."""
    source = _source()
    tags, data = source.output_schema()
    if form == "exact":
        node = SourceJobNode(
            "slot", tag_schema=tags, data_schema=data, bound_source=source
        )
    else:
        # The slot declares nullable data columns: the source's non-nullable rows
        # are given in the declared form.
        node = SourceJobNode(
            "slot",
            tag_schema=pa.schema(
                [
                    pa.field("key", pa.large_string(), nullable=False),
                    pa.field("group", pa.large_string(), nullable=False),
                ]
            ),
            data_schema=pa.schema(
                [
                    pa.field("value", pa.int64(), nullable=True),
                    pa.field("weight", pa.float64(), nullable=True),
                ]
            ),
            bound_source=source,
        )
    # The declared case reads through the declared-form conversion.
    assert (node._declared_form is None) == (form == "exact")  # pyright: ignore[reportPrivateUsage]  # which read path the case takes
    closed: list[bool] = []
    retained: list[Iterator[tuple[TagProtocol, DataProtocol]]] = []
    rows = source.iter_data

    def scan() -> Iterator[tuple[TagProtocol, DataProtocol]]:
        try:
            yield from rows()
        finally:
            closed.append(True)

    def iter_data() -> Iterator[tuple[TagProtocol, DataProtocol]]:
        # The source keeps its scan, so only an explicit close ends it.
        retained.append(scan())
        return retained[-1]

    monkeypatch.setattr(source, "iter_data", iter_data)
    reader = node.iter_data()
    _ = next(reader)
    assert not closed
    close = getattr(reader, "close")
    close()
    assert closed == [True]
