# Databases
<!--
Input of the API reference generator (scripts/docs_site_api.py), not a page written by
hand: this file chooses the objects (one `::: <object path>` line each) and gives the
introduction. Every signature and docstring on the published page comes from the source
code. See site/README.md.
-->

Database backends store pipeline results. The SQLite and PostgreSQL connectors support
reads and writes through `ConnectorArrowDatabase`. The SpiralDB connector reads, and writes
only when opened writable (`writable=True`, provisional; see
[SpiralDB as a Job's Database](../concepts/spiraldb-database.md)).

**Provisional.** `ExtensionAwareDatabase` is expected to be integrated more closely with
the underlying database classes (ITL-1539), so its public form may change.

::: orcapod.databases.DeltaTableDatabase

::: orcapod.databases.InMemoryArrowDatabase

::: orcapod.databases.NoOpArrowDatabase

::: orcapod.databases.ConnectorArrowDatabase

::: orcapod.databases.ExtensionAwareDatabase

::: orcapod.databases.SQLiteConnector

::: orcapod.databases.PostgreSQLConnector

::: orcapod.databases.SpiralDBConnector

::: orcapod.databases.write_lock.WriteLock

::: orcapod.databases.write_lock.WriteLockHandle

::: orcapod.databases.write_lock.NoWriteLock
