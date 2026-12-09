"""Keep the date64 insert cost visible in the source guide and write spec."""

from pathlib import Path

import pytest

DOCS = Path(__file__).resolve().parents[2] / "docs"


@pytest.mark.parametrize(
    "page",
    [
        "concepts/sources.md",
        "dev/specs/itl-2061-writable-spiraldb-table-source.md",
    ],
)
def test_date64_insert_docs_describe_scan_and_payload_scope(page: str) -> None:
    text = " ".join((DOCS / page).read_text().split())
    assert (
        "The conflict check scans key columns for the same prefix and calendar day "
        "of the first `date64` key column. It reads payload columns only for "
        "matching full keys."
    ) in text
