from .connector_arrow_database import ConnectorArrowDatabase
from .delta_lake_databases import DeltaTableDatabase
from .extension_aware_database import ExtensionAwareDatabase
from .in_memory_databases import InMemoryArrowDatabase
from .noop_database import NoOpArrowDatabase
from .postgresql_connector import PostgreSQLConnector
from .spiral_database import SpiralDatabase
from .spiraldb_arbor.connector import SpiralDBArborConnector
from .spiraldb_keyed.connector import SpiralDBKeyedConnector
from .sqlite_connector import SQLiteConnector

__all__ = [
    "ConnectorArrowDatabase",
    "DeltaTableDatabase",
    "ExtensionAwareDatabase",
    "InMemoryArrowDatabase",
    "NoOpArrowDatabase",
    "SpiralDatabase",
    "SpiralDBArborConnector",
    "SpiralDBKeyedConnector",
    "SQLiteConnector",
    "PostgreSQLConnector",
]

# Relational DB connector implementations satisfy DBConnectorProtocol
# (orcapod.protocols.db_connector_protocol) and can be passed to either
# ConnectorArrowDatabase (read+write ArrowDatabaseProtocol) or
# DBTableSource (read-only Source):
#
#   SQLiteConnector      -- PLT-1076 (stdlib sqlite3, zero extra deps)  ✓
#   PostgreSQLConnector  -- PLT-1075 (psycopg3)                          ✓
#   SpiralDBKeyedConnector    -- PLT-1074
#
# ArrowDatabaseProtocol backends (existing, not connector-based):
#
#   DeltaTableDatabase    -- Delta Lake (deltalake package)
#   InMemoryArrowDatabase -- pure in-memory, for tests
#   NoOpArrowDatabase     -- no-op, for dry-runs / benchmarks
