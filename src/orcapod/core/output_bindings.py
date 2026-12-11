"""Track which source-slot bindings produced materialized output rows."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from threading import RLock
from typing import Protocol, TypeAlias, TypeVar, cast

from orcapod.errors import StaleOutputError

# Bindings and identity memos share this lock so a capture sees the same graph
# as an identity read.
identity_lock = RLock()


class _UpstreamElement(Protocol):
    """The graph edge needed to visit a stream without touching its data."""

    @property
    def upstreams(self) -> tuple[_UpstreamElement | None, ...]: ...


class _BindingSlot(_UpstreamElement, Protocol):
    """The slot properties needed by an output's freshness check."""

    @property
    def name(self) -> str: ...

    @property
    def binding_generation(self) -> int: ...

    @property
    def bound_source(self) -> _UpstreamElement | None: ...

    def _refuse_if_job_marked(self, action: str) -> None: ...


OutputBindings: TypeAlias = tuple[tuple[_BindingSlot, int], ...]
_Row = TypeVar("_Row")


class MaterializedOutput:
    """An output whose rows belong to the bindings recorded at production."""

    _output_bindings: OutputBindings = ()

    def _require_current_output(self) -> None:
        require_current_bindings(self._output_bindings)


def require_current_bindings(bindings: OutputBindings) -> None:
    """Refuse rows whose producing bindings have changed."""
    for slot, generation in bindings:
        if slot.binding_generation != generation:
            raise StaleOutputError(
                f"This output was computed before slot {slot.name!r} was rebound. "
                "Please read the node again."
            )


def require_unmarked_jobs(bindings: OutputBindings) -> None:
    """Refuse kept rows of a slot whose job an interruption marked (ITL-2210).

    A kept result is served without reading its slots again, so their job's mark
    is checked here, before any kept row is returned.
    """
    for slot, _ in bindings:
        slot._refuse_if_job_marked("read a node of")  # pyright: ignore[reportPrivateUsage]  # the slot's own job check


def binding_checked_rows(
    rows: Iterator[_Row], bindings: OutputBindings
) -> Iterator[_Row]:
    """Keep a row iterator tied to the bindings that produced its snapshot."""
    if not bindings:
        return rows
    return _iter_bound_rows(rows, bindings)


def _iter_bound_rows(rows: Iterator[_Row], bindings: OutputBindings) -> Iterator[_Row]:
    # Checked when first advanced: an iterator taken before an interruption reads
    # nothing after it (ITL-2210).
    require_unmarked_jobs(bindings)
    for row in rows:
        require_current_bindings(bindings)
        yield row
    require_current_bindings(bindings)


def _binding_slot(stream: _UpstreamElement) -> _BindingSlot | None:
    """Recognize the binding-generation property without invoking stream delegation."""
    if getattr(type(stream), "binding_generation", None) is not None:
        return cast(_BindingSlot, stream)
    return None


def bindings_changed(bindings: OutputBindings) -> bool:
    """Whether any recorded source slot has since been rebound."""
    return any(slot.binding_generation != generation for slot, generation in bindings)


@dataclass(frozen=True, slots=True)
class _FixedLineage:
    """Dependencies along fixed edges, ending at each mutable source slot."""

    slots: tuple[_BindingSlot, ...] = ()
    outputs: OutputBindings = ()


_EMPTY = _FixedLineage()
_topology_version = 0
_MEMO_KEY = "_output_binding_lineage"
_CAPTURE_KEY = "_output_binding_capture"


def output_lineage_version() -> int:
    """Return the version of the upstream graph used to capture bindings."""
    return _topology_version


def invalidate_output_lineage() -> None:
    """Forget cached lineage when an existing node's upstream edges are replaced."""
    global _topology_version
    _topology_version += 1


def _fixed_inputs(stream: _UpstreamElement) -> tuple[_UpstreamElement | None, ...]:
    # Inspect the class first so lazy row wrappers cannot build on getattr.
    if getattr(type(stream), "live_source_inputs", None) is not None:
        stored = cast(
            "_UpstreamElement | None", getattr(stream, "stored_result_origin", None)
        )
        if stored is not None:
            return (stored,)
        return (
            cast(
                "tuple[_UpstreamElement, ...] | None",
                getattr(stream, "live_source_inputs"),
            )
            or ()
        )
    # Loaded nodes can have missing inputs; a table feed can use a schema-only reader.
    return cast("tuple[_UpstreamElement | None, ...]", getattr(stream, "upstreams", ()))


def _fixed_lineage(stream: _UpstreamElement) -> _FixedLineage:
    """Memoize each fixed subgraph once, including those first visited from a deep leaf."""
    state = cast("dict[str, object] | None", getattr(stream, "__dict__", None))
    if state is not None and (memo := state.get(_MEMO_KEY)) is not None:
        version, lineage = cast("tuple[int, _FixedLineage]", memo)
        if version == _topology_version:
            return lineage

    results: dict[int, _FixedLineage] = {}
    pending: list[tuple[_UpstreamElement, tuple[_UpstreamElement, ...] | None]] = [
        (stream, None)
    ]
    active: set[int] = set()
    while pending:
        obj, children = pending.pop()
        key = id(obj)
        if key in results:
            continue
        state = cast("dict[str, object] | None", getattr(obj, "__dict__", None))
        memo = state.get(_MEMO_KEY) if state is not None else None
        if memo is not None:
            version, lineage = cast("tuple[int, _FixedLineage]", memo)
            if version == _topology_version:
                results[key] = lineage
                continue

        if (slot := _binding_slot(obj)) is not None:
            lineage = _FixedLineage(slots=(slot,))
        elif children is None:
            if key in active:
                from orcapod.errors import live_input_cycle_error

                raise live_input_cycle_error()
            active.add(key)
            if isinstance(obj, MaterializedOutput):
                obj._require_current_output()
            inputs = tuple(child for child in _fixed_inputs(obj) if child is not None)
            pending.append((obj, inputs))
            pending.extend((child, None) for child in reversed(inputs))
            continue
        else:
            upstreams = [results[id(child)] for child in children]
            own = obj._output_bindings if isinstance(obj, MaterializedOutput) else ()
            if own or len(upstreams) > 1:
                slots = {
                    id(slot): slot for upstream in upstreams for slot in upstream.slots
                }
                outputs = {(id(slot), gen): (slot, gen) for slot, gen in own}
                for upstream in upstreams:
                    outputs.update(
                        ((id(slot), gen), (slot, gen)) for slot, gen in upstream.outputs
                    )
                lineage = _FixedLineage(tuple(slots.values()), tuple(outputs.values()))
            else:
                lineage = upstreams[0] if upstreams else _EMPTY
            active.remove(key)

        results[key] = lineage
        if state is not None:
            state[_MEMO_KEY] = (_topology_version, lineage)
    return results[id(stream)]


def _slot_lineage(stream: _UpstreamElement) -> Iterator[_BindingSlot]:
    """Check retained rows and follow live bindings between cached fixed subgraphs."""
    pending = [stream]
    seen: set[int] = set()
    materialized: dict[int, _BindingSlot] = {}
    while pending:
        lineage = _fixed_lineage(pending.pop())
        require_current_bindings(lineage.outputs)
        for slot in lineage.slots:
            key = id(slot)
            if key in seen:
                continue
            seen.add(key)
            yield slot
            if (source := slot.bound_source) is not None:
                pending.append(source)
        for slot, _ in lineage.outputs:
            materialized[id(slot)] = slot
    for key, slot in materialized.items():
        if key not in seen:
            yield slot


def _capture(stream: _UpstreamElement) -> OutputBindings:
    """Reuse the full dependency snapshot until its topology or a generation changes."""
    state = cast("dict[str, object] | None", getattr(stream, "__dict__", None))
    if state is not None and (memo := state.get(_CAPTURE_KEY)) is not None:
        version, bindings = cast("tuple[int, OutputBindings]", memo)
        if version == _topology_version and not bindings_changed(bindings):
            return bindings
    bindings = tuple((slot, slot.binding_generation) for slot in _slot_lineage(stream))
    if state is not None:
        state[_CAPTURE_KEY] = (_topology_version, bindings)
    return bindings


def require_current_outputs(*streams: _UpstreamElement) -> None:
    """Refuse stale inputs before consulting live identities or reading rows."""
    with identity_lock:
        for stream in streams:
            _capture(stream)


def capture_output_bindings(*streams: _UpstreamElement) -> OutputBindings:
    """Record every slot involved in producing the rows, independent of its hash."""
    with identity_lock:
        if len(streams) == 1:
            return _capture(streams[0])
        return tuple(
            {
                id(slot): (slot, generation)
                for stream in streams
                for slot, generation in _capture(stream)
            }.values()
        )
