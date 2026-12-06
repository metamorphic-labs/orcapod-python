from typing import Any

from .connector_arrow_database import ConnectorArrowDatabase
from .spiraldb_keyed.connector import SpiralDBKeyedConnector


def SpiralDatabase(
    project_id: str,
    dataset: str,
    *,
    writable: bool = True,
    **connector_options: Any,
) -> ConnectorArrowDatabase:
    """Open a SpiralDB database using Orcapod's default backend.

    Saved jobs record the concrete backend and its configuration. The default
    backend may change in a later release, with one release of advance notice.

    Args:
        project_id: SpiralDB project identifier.
        dataset: Dataset within the project.
        writable: Use the writable database layout. Pass ``False`` for the plain
            keyed connector's layout.
        **connector_options: Additional keyword arguments forwarded to
            ``SpiralDBKeyedConnector``, such as ``overrides`` or ``write_lock``.

    Returns:
        A database backed by a ``SpiralDBKeyedConnector``.
    """
    return ConnectorArrowDatabase(
        SpiralDBKeyedConnector(
            project_id, dataset, writable=writable, **connector_options
        )
    )
