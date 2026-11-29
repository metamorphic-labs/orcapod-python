# API Reference

This section contains the full API reference for Orcapod, auto-generated from
source code docstrings.

## Public interface

Orcapod's public interface consists of exactly the objects, methods, properties and
arguments shown in this API reference. A name absent from the reference is internal,
even if it has no leading underscore, and may change or disappear in any release.
Features marked provisional in the documentation are public and may change in a later
release, as described for [provisional operators](../concepts/operators.md#provisional-operators)
and [provisional sources](../concepts/sources.md#provisional-sources).

## Package structure

The top-level `orcapod` namespace exposes the most commonly used entry points
directly:

| Symbol | Description |
|--------|-------------|
| [`FunctionPod`](function-pods.md) | Wraps a Python function to transform data in a stream |
| [`function_pod`](function-pods.md) | Decorator that attaches a `FunctionPod` to a callable |
| [`Pipeline`](pipeline.md) | A pipeline blueprint: records which pods are applied to which streams |
| [`PipelineJob`](pipeline.md) | A pipeline bound to sources and a database; the object you run |
| [`side_effect_pod`, `sink_pod`, `tap_pod`](function-pods.md) | Decorators for functions run for their side effects |

!!! warning "Provisional"
    In 0.4.0, `SideEffectPod` and its decorators are provisional: the pod's identity,
    when it delivers, and the layout of its delivery log may change in a later version.
    Stored tables at the pod and downstream may move, and a delivery may be repeated once
    after an upgrade.

The table lists the public modules alongside the top-level `orcapod` namespace.
Other modules support Orcapod internally or are covered in the concept pages.

| Subpackage | Description |
|------------|-------------|
| [`orcapod.sources`](sources.md) | Source classes for ingesting external data into pipelines |
| [`orcapod.operators`](operators.md) | Structural stream transformations (join, filter, select, batch, etc.) |
| [`orcapod.databases`](databases.md) | Persistent storage backends for computation results |
| [`orcapod.nodes`](nodes.md) | Pipeline graph elements, including the DB-backed job nodes |
| [`orcapod.streams`](streams.md) | Immutable (Tag, Data) sequences backed by PyArrow tables |
| [`orcapod.pipeline`](pipeline.md) | Pipelines, jobs, orchestrators, observers, and run summaries |
| [`orcapod.types`](types.md) | Core type definitions: `Schema`, `ColumnConfig`, `ContentHash`, `Condition`, `col`, `Explanation`, `Trace`, `Absence`, `Highlight` |
| [`orcapod.errors`](errors.md) | Orcapod exceptions and warnings |

See the [command-line reference](../reference/cli.md) for `orcapod warm-cache`.
