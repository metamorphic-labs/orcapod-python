"""Validate source object registrations within one graph."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, cast

from orcapod.errors import (
    InconsistentSourceError,
    SourceSpecMismatchError,
    live_input_cycle_error,
)
from orcapod.utils.marked_job_guard import MarkableJobProtocol
from orcapod.utils.schema_utils import arrow_schema_identity

if TYPE_CHECKING:
    import pyarrow as pa

    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.core.sources.base import RootSource
    from orcapod.pipeline.job import PipelineJob
    from orcapod.pipeline.pod_invocation import PodInvocation
    from orcapod.pipeline.restrictions import Rebinding
    from orcapod.pipeline.stored_source import JobScope, StoredBindingDependency
    from orcapod.protocols.core_protocols import StreamProtocol
    from orcapod.types import ContentHash

SourceUse = tuple[str, "StreamProtocol"]


def binding_dependency_error(
    dependency: StreamProtocol | StoredBindingDependency, name: str | None = None
) -> SourceSpecMismatchError:
    """Name the dependency that makes a slot binding unsupported."""
    from orcapod.core.nodes.source_node import SourceJobNode

    target = "a source slot" if name is None else f"source slot {name!r}"
    if isinstance(dependency, SourceJobNode):
        detail = f"source slot {dependency.name!r}"
        remedy = "use a non-slot node's stored_source() to read stored results"
    else:
        detail = f"node {dependency.label!r} of the same job"
        remedy = "use another job's node.stored_source() to read stored results"
    return SourceSpecMismatchError(
        f"Binding {target} to a source that depends on {detail} "
        f"is not supported yet (ITL-1559). Pass the underlying source, or {remedy}."
    )


def owned_node_dependency(
    stream: StreamProtocol, owner: PipelineJob
) -> StreamProtocol | None:
    """Return an own-job node read directly or through a stored-result source."""
    from orcapod.core.nodes.staleness import RunHoldingNode
    from orcapod.core.sources.derived_source import DerivedSource

    dependency = (
        stream.stored_result_origin if isinstance(stream, DerivedSource) else stream
    )
    if isinstance(dependency, RunHoldingNode) and dependency._belongs_to_job(owner):  # pyright: ignore[reportPrivateUsage]  # binding checks use node provenance
        return dependency
    if (
        isinstance(stream, DerivedSource)
        and (restored := stream.restored_result_origin) is not None
    ):
        from orcapod.pipeline.stored_source import job_owns_stored_node

        if job_owns_stored_node(owner, restored):
            return restored
    return None


@dataclass(frozen=True)
class _Binding:
    """The policy for a slot's source, with an optional slot still being inferred."""

    owner: PipelineJob | None
    slot: SourceJobNode | None = None


def stored_binding_dependencies(
    stream: StreamProtocol,
) -> tuple[StoredBindingDependency, ...]:
    """Record foreign stored-result dependencies without serializing their graphs."""
    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.core.sources.derived_source import DerivedSource
    from orcapod.pipeline.restrictions import streams_beneath
    from orcapod.pipeline.stored_source import (
        StoredBindingDependency,
        stored_node_job_scope,
    )

    pending: list[
        tuple[StreamProtocol, tuple[str, ...], StoredBindingDependency | None]
    ] = [(stream, (), None)]
    seen: set[tuple[int, JobScope | None]] = set()
    dependencies: dict[StoredBindingDependency, None] = {}
    while pending:
        current, via, producer = pending.pop()
        key = (id(current), None if producer is None else producer.scope)
        if key in seen:
            continue
        seen.add(key)
        if isinstance(current, DerivedSource):
            origin = current.stored_result_origin
            if origin is not None:
                scope = stored_node_job_scope(origin)
                producer = (
                    None
                    if scope is None
                    else StoredBindingDependency(scope, origin.label, via)
                )
                if producer is not None:
                    dependencies[producer] = None
            elif (restored := current.restored_result_origin) is not None:
                # A read-only view's result: record its producer itself, without
                # walking the view's unbound inputs (ITL-2072).
                scope = stored_node_job_scope(restored)
                if scope is not None:
                    dependencies[
                        StoredBindingDependency(scope, restored.label, via)
                    ] = None
            # Recorded even where the origin cannot be walked: a read-only view's
            # result source holds only its saved graph's record.
            for saved in current.stored_binding_dependencies:
                dependencies[replace(saved, via=via + saved.via)] = None
            if origin is not None:
                pending.append((origin, via, producer))
                continue
        if isinstance(current, SourceJobNode):
            if producer is not None:
                dependencies[replace(producer, via=via, slot=current.name)] = None
            via += (current.name,)
            if current.bound_source is None:
                # A read-only view's slot: what its saved binding records (ITL-2072).
                for saved in current._saved_binding_dependencies:  # pyright: ignore[reportPrivateUsage]  # set by the read-only loader
                    dependencies[replace(saved, via=via + saved.via)] = None
        pending.extend(
            (upstream, via, producer) for upstream in reversed(streams_beneath(current))
        )
    return tuple(dependencies)


def _saved_dependency(
    stream: StreamProtocol, owner: PipelineJob, slot: SourceJobNode | None
) -> StoredBindingDependency | None:
    """Check recorded producer dependencies against the receiving job's storage."""
    from orcapod.core.sources.derived_source import DerivedSource
    from orcapod.pipeline.stored_source import stored_job_scopes

    if not isinstance(stream, DerivedSource) or not stream.stored_binding_dependencies:
        return None
    scopes = stored_job_scopes(owner)
    if not scopes:
        return None
    matching = [
        dependency
        for dependency in stream.stored_binding_dependencies
        if any(dependency.scope.resolved().may_be(scope) for scope in scopes)
    ]
    for dependency in matching:
        if slot is not None and dependency.slot == slot.name:
            slots = tuple(dict.fromkeys((slot.name, *dependency.via)))
            raise live_input_cycle_error(stream.label, slots=slots)
    return matching[0] if matching else None


def owning_job(stream: object) -> MarkableJobProtocol | None:
    """The job whose mark refuses a job node's or source slot's uses, or ``None``.

    A slot names the job it is bound in (a slot a compile or template import
    released belongs to no job once that operation completed; until then, that
    job, or the operation's mark once the job is gone), a run-holding node the job
    it was compiled or loaded in; any other stream belongs to no job.
    """
    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.core.nodes.staleness import RunHoldingNode

    if isinstance(stream, SourceJobNode):
        return stream._owning_job()  # pyright: ignore[reportPrivateUsage]  # the slot's owning job
    if isinstance(stream, RunHoldingNode):
        return stream._owning_job()  # pyright: ignore[reportPrivateUsage]  # the node's owning job, or its mark
    return None


def refuse_use_of_interrupted_job(stream: object, action: str) -> None:
    """Refuse ``action`` on a node or slot whose job an interruption marked.

    The check of the live binding walk (``require_live_source_bindings``, which
    also follows a stored-result source to its live origin and a stream to its
    upstreams), so a stream outside the job that reads one of its nodes refuses;
    the nodes' own public members ask the job through their base
    (``RefusesWhenJobMarked``; ITL-2210, developer decision INTERRUPT-B).

    Args:
        stream: The node, slot or other stream.
        action: What is refused, as the message says it ("read a node of").

    Raises:
        RuntimeError: If the owning job is marked, naming that job.
    """
    job = owning_job(stream)
    if job is not None:
        job._refuse_use_if_interrupted(action)  # pyright: ignore[reportPrivateUsage]  # the job's one mark


def _binding_dependency(
    streams: Iterable[StreamProtocol],
    binding: _Binding | None = None,
    rebinding: Rebinding = (),
    *,
    inspecting: bool = False,
) -> StreamProtocol | StoredBindingDependency | None:
    """Walk live and stored-result dependencies before a read resolves them.

    The path tracks identity across all wrappers and jobs. At a stored-result
    origin the live-slot restriction ends. The metadata dependency still leads
    into the origin's inputs and bound slots, where the receiving binding's
    own-job restriction applies. Check that ancestry after the cycle walk so
    cycles still report all their slots.
    """
    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.core.sources.derived_source import DerivedSource
    from orcapod.pipeline.restrictions import streams_beneath

    pending = [(stream, binding, False) for stream in reversed(tuple(streams))]
    active: dict[int, StreamProtocol] = {}
    visited: set[tuple[int, bool, int]] = set()
    stored_bindings: list[tuple[StreamProtocol, PipelineJob, SourceJobNode | None]] = []
    while pending:
        stream, current_binding, leaving = pending.pop()
        identity = id(stream)
        owner = current_binding.owner if current_binding is not None else None
        key = (identity, current_binding is not None, id(owner))
        if leaving:
            del active[identity]
            visited.add(key)
            continue
        if current_binding is not None:
            dependency = None
            if isinstance(stream, SourceJobNode):
                dependency = stream
            elif owner is not None:
                dependency = owned_node_dependency(stream, owner)
                if dependency is None:
                    dependency = _saved_dependency(stream, owner, current_binding.slot)
            if dependency is not None:
                if current_binding.slot is None:
                    return dependency
                raise binding_dependency_error(dependency, current_binding.slot.name)
        if identity in active:
            cycle = list(active.values())[list(active).index(identity) :]
            slots = [node for node in cycle if isinstance(node, SourceJobNode)]
            if len(slots) == 1 and not any(
                isinstance(node, DerivedSource)
                and node.stored_result_origin is not None
                for node in cycle
            ):
                raise binding_dependency_error(slots[0], slots[0].name)
            raise live_input_cycle_error(
                stream.label, slots=tuple(slot.name for slot in slots)
            )
        if key in visited:
            continue
        # A node or slot of a job an interruption marked is not read (ITL-2210);
        # an inspection walks its declared structure only.
        if not inspecting:
            refuse_use_of_interrupted_job(stream, "read a node of")
        active[identity] = stream
        pending.append((stream, current_binding, True))
        if (
            isinstance(stream, DerivedSource)
            and (origin := stream.stored_result_origin) is not None
        ):
            if current_binding is not None and owner is not None:
                stored_bindings.append((origin, owner, current_binding.slot))
            pending.append((origin, None, False))
        else:
            if isinstance(stream, SourceJobNode):
                slot_owner = stream._get_binding_owner()  # pyright: ignore[reportPrivateUsage]  # active slot's provenance
                current_binding = _Binding(slot_owner, stream)
            pending.extend(
                (upstream, current_binding, False)
                for upstream in reversed(streams_beneath(stream, rebinding))
            )

    checked_origins: set[tuple[int, int]] = set()
    for origin, owner, slot in stored_bindings:
        ancestry = [origin]
        while ancestry:
            stream = ancestry.pop()
            origin_key = (id(stream), id(owner))
            if origin_key in checked_origins:
                continue
            checked_origins.add(origin_key)
            dependency = owned_node_dependency(stream, owner)
            if dependency is None:
                dependency = _saved_dependency(stream, owner, slot)
            if dependency is not None:
                if slot is None:
                    return dependency
                raise binding_dependency_error(dependency, slot.name)
            if (
                isinstance(stream, DerivedSource)
                and (stored_origin := stream.stored_result_origin) is not None
            ):
                ancestry.append(stored_origin)
            else:
                ancestry.extend(reversed(streams_beneath(stream, rebinding)))
    return None


def independent_source_dependency(
    source: StreamProtocol | None, owner: PipelineJob | None = None
) -> StreamProtocol | StoredBindingDependency | None:
    """Return a forbidden dependency before inferring or creating a source slot."""
    if source is None:
        return None
    return _binding_dependency((source,), _Binding(owner))


def require_live_source_bindings(
    streams: Iterable[StreamProtocol],
    rebinding: Rebinding = (),
    *,
    inspecting: bool = False,
) -> None:
    """Check live bindings before resolving schemas or hashes, reading rows or running.

    Args:
        streams: The streams whose bindings are checked.
        rebinding: Slots paired with the streams a bind in progress gives them.
        inspecting: The walk serves an inspection member (a schema, an identity,
            a run flag), which reads only declared structure: a node of a job an
            interruption marked is walked, not refused (ITL-2210). Every member
            the walk does not make, a user callback included, still refuses.
    """
    _binding_dependency(streams, rebinding=rebinding, inspecting=inspecting)


def invocation_source_uses(invocations: Iterable[PodInvocation]) -> Iterable[SourceUse]:
    """Name each invocation's inputs, numbering occurrences of repeated labels."""
    labelled = [
        (
            invocation.label
            or getattr(invocation.pod, "label", type(invocation.pod).__name__),
            invocation,
        )
        for invocation in invocations
    ]
    counts = Counter(label for label, _ in labelled)
    occurrences: Counter[str] = Counter()
    for label, invocation in labelled:
        step = f"step {label!r}"
        if counts[label] > 1:
            occurrences[label] += 1
            step += f" (occurrence {occurrences[label]})"
        for index, stream in enumerate(invocation.input_streams, 1):
            name = step
            if len(invocation.input_streams) > 1:
                name += f" input {index}"
            yield name, stream


def root_source_uses(
    uses: Iterable[SourceUse],
    rebinding: Rebinding = (),
) -> Iterable[tuple[str, RootSource]]:
    """Walk to the source objects registered by the graph.

    A ``RootSource`` supplies the registered object and ends this walk even if it
    reads live inputs. Registering those inputs too would make a cache conflict
    with the source whose hash it preserves. Capture safety and restrictions
    instead follow live reads through sources.
    """
    from orcapod.core.nodes.source_node import SourceJobNode
    from orcapod.core.sources.base import RootSource

    replacements = {id(slot): source for slot, source in rebinding}
    visited: set[int] = set()
    pending = list(uses)
    pending.reverse()
    while pending:
        location, stream = pending.pop()
        if id(stream) in visited:
            continue
        visited.add(id(stream))
        if isinstance(stream, RootSource):
            yield location, stream
        elif isinstance(stream, SourceJobNode):
            bound = replacements.get(id(stream), stream.bound_source)
            if bound is not None:
                slot_use = f"slot {stream.name!r}"
                if location != f"node {stream.label!r}":
                    slot_use = f"{location} via {slot_use}"
                pending.append((slot_use, bound))
        else:
            # Loaded nodes can have inputs that could not be reconstructed.
            upstreams = cast("tuple[StreamProtocol | None, ...]", stream.upstreams)
            for index in reversed(range(len(upstreams))):
                upstream = upstreams[index]
                if upstream is not None:
                    upstream_location = location
                    if len(upstreams) > 1:
                        upstream_location += f", {stream.label!r} input {index + 1}"
                    pending.append((upstream_location, upstream))


def _comparison_schema(source: RootSource) -> tuple[ContentHash, ContentHash]:
    """Use a bound proxy's live Arrow types without changing source identity."""
    from orcapod.core.sources.cached_source import CachedSource
    from orcapod.core.sources.derived_source import DerivedSource
    from orcapod.core.sources.source_proxy import SourceProxy
    from orcapod.core.streams.base import typed_arrow_schemas

    visited: set[int] = set()

    def live_schemas(
        current: StreamProtocol, from_proxy: bool = False
    ) -> tuple[pa.Schema, pa.Schema] | None:
        if id(current) in visited:
            return None
        visited.add(id(current))
        if isinstance(current, CachedSource):
            return live_schemas(current.cached_source, from_proxy=from_proxy)
        if (
            isinstance(current, SourceProxy)
            and (delegate := current.delegate) is not None
        ):
            return live_schemas(delegate, from_proxy=True)
        if isinstance(current, DerivedSource) and (
            inputs := current.live_source_inputs
        ):
            origin_schemas = live_schemas(inputs[0])
            if origin_schemas is not None:
                return current._arrow_schemas_from_origin(*origin_schemas)  # pyright: ignore[reportPrivateUsage]  # source consistency
        return typed_arrow_schemas(current) if from_proxy else None

    schemas = live_schemas(source) or source.arrow_schemas
    return arrow_schema_identity(*schemas, source.data_context)


def require_consistent_sources(
    uses: Iterable[SourceUse],
    rebinding: Rebinding = (),
) -> None:
    """Require one object per content hash and one schema and key per source ID.

    Args:
        uses: The graph's streams and where they are used.
        rebinding: Prospective slot replacements to check before changing a binding.

    Raises:
        InconsistentSourceError: Naming both locations and how to resolve the conflict.
    """
    by_hash: dict[str, tuple[str, RootSource]] = {}
    by_id: dict[str, list[tuple[str, RootSource]]] = {}
    for location, source in root_source_uses(uses, rebinding):
        content_hash = source.content_hash().to_string()
        first_location, first = by_hash.setdefault(content_hash, (location, source))
        if first is not source:
            reuse = "Build the source once and reuse the object"
            if first.condition.equalities or source.condition.equalities:
                reuse = "Call where() once and reuse the resulting source object"
            remedy = f"{reuse}."
            if first.source_id == source.source_id:
                remedy += (
                    " If the source ID contributes to the hash, give each source "
                    "its own source_id."
                )
            raise InconsistentSourceError(
                f"Source {source.source_id!r} has distinct source objects with one "
                f"content hash in {first_location} and {location}. {remedy}"
            )
        by_id.setdefault(source.source_id, []).append((location, source))

    for source_id, group in by_id.items():
        if len(group) < 2:
            continue
        first_location, first = group[0]
        schema = _comparison_schema(first)
        for location, source in group[1:]:
            if _comparison_schema(source) != schema:
                raise InconsistentSourceError(
                    f"Source {source_id!r} has different schemas in {first_location} "
                    f"and {location}. Give the sources different source_id values."
                )

        known_keys = [
            (location, keys)
            for location, source in group
            if (keys := source._resolved_key_columns) is not None  # pyright: ignore[reportPrivateUsage]  # source consistency
        ]
        require_matching_source_keys(source_id, known_keys)


def require_matching_source_keys(
    source_id: str, known_keys: Sequence[tuple[str, tuple[str, ...]]]
) -> None:
    """Require the same key columns at every known assignment of a source ID."""
    if not known_keys:
        return
    first_location, first_keys = known_keys[0]
    for location, keys in known_keys[1:]:
        if keys != first_keys:
            raise InconsistentSourceError(
                f"Source {source_id!r} has different key columns "
                f"(record_id_columns) in {first_location} and {location}. "
                "Give the sources different source_id values. ITL-1506 "
                "tracks distinct readings in distinct named slots."
            )
