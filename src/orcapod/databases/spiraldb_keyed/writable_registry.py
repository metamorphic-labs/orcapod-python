"""Which writable SpiralDB connectors exist in this process (ITL-1844).

A run takes the writer lease of every writable SpiralDB database it may write
(``spiraldb_keyed.write_scope.database_writes``), found by walking the run's graph. A writable
database always holds its writable connector, so when no writable connector exists in
the process no run can write one, and the run skips the walk
(``any_writable_connector``).
This module is a leaf: checking it imports nothing of SpiralDB.
"""

from __future__ import annotations

from weakref import WeakSet

_writable_connectors: WeakSet[object] = WeakSet()


def register_writable_connector(connector: object) -> None:
    """Record a writable connector, for as long as it exists.

    Args:
        connector: A ``SpiralDBKeyedConnector`` made with ``writable=True``.
    """
    _writable_connectors.add(connector)


def any_writable_connector() -> bool:
    """Whether any writable SpiralDB connector exists in this process (closed ones too).

    Returns:
        ``False`` only when no run can hold a writable SpiralDB database.
    """
    return len(_writable_connectors) > 0
