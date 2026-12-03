# Databases
<!--
Input of the API reference generator (scripts/docs_site_api.py), not a page written by
hand: this file chooses the objects (one `::: <object path>` line each) and gives the
introduction. Every signature and docstring on the published page comes from the source
code. See site/README.md.
-->

Database backends store pipeline results. The SQLite and PostgreSQL connectors support
reads and writes through `ConnectorArrowDatabase`. `SpiralDBKeyedConnector` reads, and writes
only when opened writable (`writable=True`, provisional; see
[Keyed SpiralDB as a Job's Database](../concepts/spiraldb-keyed-database.md)).

**Provisional.** `ExtensionAwareDatabase` is expected to be integrated more closely with
the underlying database classes (ITL-1539), so its public form may change.

::: orcapod.databases.DeltaTableDatabase

::: orcapod.databases.InMemoryArrowDatabase

::: orcapod.databases.NoOpArrowDatabase

::: orcapod.databases.ConnectorArrowDatabase

::: orcapod.databases.ExtensionAwareDatabase

::: orcapod.databases.SQLiteConnector

::: orcapod.databases.PostgreSQLConnector

::: orcapod.databases.SpiralDBKeyedConnector
