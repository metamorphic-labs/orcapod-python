from typing import Any

from .connector_arrow_database import ConnectorArrowDatabase
from .spiraldb_keyed.connector import SpiralDBKeyedConnector


def SpiralDatabase(
    project_id: str, dataset: str, **connector_options: Any
) -> ConnectorArrowDatabase:
    """Open a writable SpiralDB database using Orcapod's default backend.

    The factory sets ``writable=True`` and forwards other keyword arguments,
    such as ``overrides``, to the keyed connector.
    Saved jobs record the concrete backend and its configuration. The default
    backend may change in a later release, with one release of advance notice.

    Args:
        project_id: SpiralDB project identifier.
        dataset: Dataset within the project.

    Returns:
        A database backed by a writable ``SpiralDBKeyedConnector``.
    """
    return ConnectorArrowDatabase(
        SpiralDBKeyedConnector(project_id, dataset, writable=True, **connector_options)
    )
