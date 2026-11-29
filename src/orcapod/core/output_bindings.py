"""Track which source-slot bindings produced materialized output rows."""

from __future__ import annotations

from collections.abc import Iterator
from threading import RLock
from typing import Protocol, TypeAlias, cast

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


OutputBindings: TypeAlias = tuple[tuple[_BindingSlot, int], ...]


class MaterializedOutput:
    """An output whose rows belong to the bindings recorded at production."""

    _output_bindings: OutputBindings = ()

    def _require_current_output(self) -> None:
        for slot, generation in self._output_bindings:
            if slot.binding_generation != generation:
                raise StaleOutputError(
                    f"This output was computed before slot {slot.name!r} was rebound. "
                    "Please read the node again."
                )


def _binding_slot(stream: _UpstreamElement) -> _BindingSlot | None:
    """Recognize the binding-generation property without invoking stream delegation."""
    if getattr(type(stream), "binding_generation", None) is not None:
        return cast(_BindingSlot, stream)
    return None


def _lineage(*streams: _UpstreamElement) -> Iterator[_UpstreamElement]:
    """Walk slot bindings, wrapper inputs, and upstreams without reading rows."""
    pending = list(reversed(streams))
    seen: set[int] = set()
    while pending:
        stream = pending.pop()
        key = id(stream)
        if key in seen:
            continue
        seen.add(key)
        yield stream
        if (slot := _binding_slot(stream)) is not None:
            if slot.bound_source is not None:
                pending.append(slot.bound_source)
        elif getattr(type(stream), "live_source_inputs", None) is not None:
            # Inspect the class first so lazy row wrappers cannot build on getattr.
            stored = cast(
                "_UpstreamElement | None", getattr(stream, "stored_result_origin", None)
            )
            if stored is not None:
                # A derived source still uses its stored origin for identity and schema.
                pending.append(stored)
            else:
                inputs = cast(
                    "tuple[_UpstreamElement, ...] | None",
                    getattr(stream, "live_source_inputs"),
                )
                pending.extend(reversed(inputs or ()))
        else:
            # A loaded node can have a missing input, and a table feed may
            # be backed by a reader that supplies only the table and its keys.
            inputs = cast(
                "tuple[_UpstreamElement | None, ...]", getattr(stream, "upstreams", ())
            )
            pending.extend(
                upstream for upstream in reversed(inputs) if upstream is not None
            )


def require_current_outputs(*streams: _UpstreamElement) -> None:
    """Refuse stale inputs before consulting live identities or reading rows."""
    for stream in _lineage(*streams):
        if isinstance(stream, MaterializedOutput):
            stream._require_current_output()


def capture_output_bindings(*streams: _UpstreamElement) -> OutputBindings:
    """Record every slot involved in producing the rows, independent of its hash."""
    bindings: dict[int, tuple[_BindingSlot, int]] = {}
    with identity_lock:
        for stream in _lineage(*streams):
            if isinstance(stream, MaterializedOutput):
                stream._require_current_output()
                bindings.update(
                    (id(slot), (slot, generation))
                    for slot, generation in stream._output_bindings
                )
            if (slot := _binding_slot(stream)) is not None:
                bindings[id(slot)] = slot, slot.binding_generation
    return tuple(bindings.values())
