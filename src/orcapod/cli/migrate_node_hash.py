"""``orcapod migrate-node-hash`` subcommand (ITL-2239).

Carries a saved job's stored pipeline and operator-cache rows from the layouts
before the node hash was stored (``pdb_v2``, ``odb_v3``) into the current ones, on
the databases the saved jobs name. See
``orcapod.pipeline.node_hash_migration.migrate_node_hash_layout``.
"""

from __future__ import annotations

import typer


def migrate_node_hash(
    jobs: list[str] = typer.Argument(  # noqa: B008  # typer declares arguments by default value
        ...,
        help=(
            "Saved job files (from PipelineJob.save). Give every job that shares "
            "the database."
        ),
    ),
    dry_run: bool = typer.Option(
        False,
        "--dry-run",
        help="List the tables and the rows that would be migrated; write nothing.",
    ),
) -> None:
    """Carry stored rows into the node-hash layout (pdb_v3, odb_v4).

    Works on Delta Lake and writable SpiralDB databases only. Never deletes or
    changes a table of the earlier layout and never touches a result table. A
    second run writes nothing new.
    """
    from orcapod.pipeline.node_hash_migration import (
        NodeHashMigrationVerificationError,
        UnsupportedMigrationDatabaseError,
        migrate_node_hash_layout,
    )

    try:
        report = migrate_node_hash_layout(jobs, dry_run=dry_run)
    except (
        UnsupportedMigrationDatabaseError,
        NodeHashMigrationVerificationError,
    ) as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    typer.echo(report.summary())
