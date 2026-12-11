# Types
<!--
Input of the API reference generator (scripts/docs_site_api.py), not a page written by
hand: this file chooses the objects (one `::: <object path>` line each) and gives the
introduction. Every signature and docstring on the published page comes from the source
code. See site/README.md.
-->

Core type definitions used throughout Orcapod.

SpiralDB entry references are provisional as a whole in 0.4.0, so `orcapod.SpiralDBEntry`
and its fields, `read()`, `scan()`, `prefetch`, the trusted-service rule for automatic
sign-in, `SpiralDBUntrustedServiceError`, `SpiralDBEntryMissingError`,
the entry cache and its limits, and the `orcapod.spiraldb.entry` value hash and stored
identity may change in a later release.

::: orcapod.types.Schema

::: orcapod.types.ColumnConfig

::: orcapod.types.ContentHash

::: orcapod.types.Condition

::: orcapod.types.col

::: orcapod.types.ColumnRef

::: orcapod.types.cols

::: orcapod.types.ColumnsRef

::: orcapod.types.Explanation

::: orcapod.types.SourceReading

::: orcapod.types.Step

::: orcapod.types.Trace

::: orcapod.types.TraceStep

::: orcapod.types.FunctionRun

::: orcapod.types.SourceCell

::: orcapod.types.Absence

::: orcapod.types.Highlight

## Data and schema types

::: orcapod.types.DataType

::: orcapod.types.DataValue

::: orcapod.types.DataLike

::: orcapod.types.SchemaLike

::: orcapod.types.TagValue

::: orcapod.types.SourceInfoValue

::: orcapod.types.PathLike

::: orcapod.types.PathSet

::: orcapod.types.ColumnInfo

## Polling sources

::: orcapod.types.Cursor

::: orcapod.types.PollingConfig

## Pipeline execution

::: orcapod.types.OrchestratorType

::: orcapod.types.PipelineConfig

::: orcapod.types.PodConfig

::: orcapod.types.CacheMode

## Files and directories

::: orcapod.File

::: orcapod.Directory

::: orcapod.enable_file_hash_caching

## SpiralDB entries

::: orcapod.SpiralDBEntry

## Custom types and extensions

::: orcapod.dataclass

::: orcapod.OrcapodExtension

::: orcapod.register_extension

## Configuration

::: orcapod.OrcapodConfig

::: orcapod.DisplayConfig

::: orcapod.HashingConfig

::: orcapod.DEFAULT_CONFIG

::: orcapod.load_config
