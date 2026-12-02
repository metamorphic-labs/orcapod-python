"""Which SpiralDB store connectors exist in this process (ITL-1844).

A run takes the writer lease of every SpiralDB store it may write
(``spiraldb_write_scope.store_writes``), found by walking the run's graph. A store
database always holds its store connector, so when no store connector exists in the
process no run can write a store, and the run skips the walk (``any_store_connector``).
This module is a leaf: checking it imports nothing of SpiralDB.
"""

from __future__ import annotations

from weakref import WeakSet

_store_connectors: WeakSet[object] = WeakSet()


def register_store_connector(connector: object) -> None:
    """Record a store connector, for as long as it exists.

    Args:
        connector: A ``SpiralDBConnector`` made with ``store=True``.
    """
    _store_connectors.add(connector)


def any_store_connector() -> bool:
    """Whether any SpiralDB store connector exists in this process (closed ones too).

    Returns:
        ``False`` only when no run can hold a SpiralDB store database.
    """
    return len(_store_connectors) > 0
