"""Read-only access to the sources and stored results of a saved pipeline job."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from threading import RLock
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Never, final

from typing_extensions import override

from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.core.nodes.source_node import SourceJobNode
from orcapod.core.sources.derived_source import DerivedSource
from orcapod.pipeline.source_consistency import stored_binding_dependencies
from orcapod.core.sources.display_names import (
    SavedSchemaDisplay,
    node_kind_text,
    stored_result_access,
)
from orcapod.core.sources.source_ids import derived_source_job_path
from orcapod.pipeline.node_attributes import resolve_node_attribute
from orcapod.utils.provisional import warn_provisional_use

if TYPE_CHECKING:
    from orcapod.core.nodes import JobNode
    from orcapod.pipeline.dag import OrcaDAG
    from orcapod.pipeline.diagram import Direction, PipelineDiagram
    from orcapod.pipeline.repository import PipelinePublication
    from orcapod.protocols.core_protocols import StreamProtocol
    from orcapod.side_effects import SideEffectJobNode
    from orcapod.types.provenance import Highlight


@final
class _StoredSources(Mapping[str, "StreamProtocol"]):
    def __init__(
        self,
        sources: dict[str, StreamProtocol],
        unavailable: dict[str, str],
        kinds: dict[str, str],
        loaders: dict[str, Callable[[], StreamProtocol | str]],
    ) -> None:
        self._sources = sources
        self._unavailable = unavailable
        self._kinds = kinds
        self._loaders = loaders
        self._lock = RLock()

    def _resolve(self, label: str) -> None:
        """Open a pending slot once and remember its reader or failure reason."""
        if label not in self._loaders:
            return
        with self._lock:
            if (load := self._loaders.get(label)) is None:
                return
            opened = load()
            if isinstance(opened, str):
                self._unavailable[label] = opened
            else:
                self._sources[label] = opened
            del self._loaders[label]

    def unavailable_reason(self, label: str, *, resolve: bool = True) -> str | None:
        """Look up a reason, optionally opening a pending reader to determine it."""
        if resolve:
            self._resolve(label)
        return self._unavailable.get(label)

    @property
    def has_pending_readers(self) -> bool:
        """Whether any configured source has yet to be opened."""
        return bool(self._loaders)

    def opened_labels(self) -> tuple[str, ...]:
        """List known readers without opening additional sources."""
        with self._lock:
            return tuple(self._sources)

    @override
    def __getitem__(self, label: str) -> StreamProtocol:
        if (reason := self.unavailable_reason(label)) is not None:
            if self._kinds[label] == "source":
                raise KeyError(f"Source slot {label!r} is unavailable: {reason}")
            raise KeyError(f"Node {label!r} has no stored results: {reason}")
        return self._sources[label]

    @override
    def __iter__(self) -> Iterator[str]:
        for label in self._kinds:
            self._resolve(label)
            if label in self._sources:
                yield label

    @override
    def __len__(self) -> int:
        for label in self._kinds:
            self._resolve(label)
        return len(self._sources)

    def __bool__(self) -> bool:
        """Whether any reader is available, opening pending sources only until one is.

        ``if view.nodes:`` would otherwise call ``__len__``, which opens every
        pending source.
        """
        if self._sources:
            return True
        for label in self._kinds:
            self._resolve(label)
            if label in self._sources:
                return True
        return False

    @override
    def __repr__(self) -> str:
        lines = ["Job sources and stored results"]
        for label, kind in self._kinds.items():
            reason = self._unavailable.get(label)
            state = _reader_access(kind, reason)
            lines.append(f"  {label!r} ({node_kind_text(kind)}) — {state}")
        return "\n".join(lines)


@final
class _UnavailableSources(Mapping[str, str]):
    def __init__(self, readers: _StoredSources, labels: Iterable[str]) -> None:
        self._readers = readers
        self._labels = tuple(labels)

    @override
    def __getitem__(self, label: str) -> str:
        if (reason := self._readers.unavailable_reason(label)) is None:
            raise KeyError(label)
        return reason

    @override
    def __iter__(self) -> Iterator[str]:
        for label in self._labels:
            if self._readers.unavailable_reason(label) is not None:
                yield label

    @override
    def __len__(self) -> int:
        return sum(1 for _ in self)


def _reader_access(kind: str, reason: str | None) -> str:
    if kind == "source" and reason is None:
        return "reader configured from the saved source"
    return stored_result_access(reason)


@dataclass(frozen=True)
class SourceOnlyPipelineJob:
    """A provisional view of saved pipeline sources and results.

    Access a stored source by its label, for example `view.summary`. Use
    `view.nodes[label]` to look up a label by its exact spelling, including a
    label that matches an attribute such as `publication`.

    Attributes:
        name: The saved job name, as a tuple of components.
        labels: All saved node labels, in saved order.
        nodes: Read-only mapping of source slot names to rebuilt sources and result
            node labels to stored-result sources. If a slot name is also another
            node's label, use the source's graph label. Lookup of an unavailable
            entry raises `KeyError` with the reason. Configured sources open on
            lookup or when either mapping is enumerated.
        unavailable: Read-only mapping of excluded entries to their reasons.
        publication: The record of the repository publication the view was
            loaded from, or ``None`` for a view of a saved job file.
    """

    name: tuple[str, ...]
    labels: tuple[str, ...]
    nodes: Mapping[str, StreamProtocol]
    unavailable: Mapping[str, str]
    _dag: OrcaDAG[JobNode | SideEffectJobNode] = field(repr=False, compare=False)
    _schemas: Mapping[str, SavedSchemaDisplay] = field(repr=False, compare=False)
    _source_details: Mapping[str, str] = field(repr=False, compare=False)
    _source_keys: Mapping[str, str] = field(repr=False, compare=False)
    publication: PipelinePublication | None = field(default=None, compare=False)

    def __getattr__(self, item: str) -> Any:
        """Look up stored sources by node label as attribute access."""
        return resolve_node_attribute(
            self,
            item,
            "nodes",
            unavailable_attribute="unavailable",
            available_labels=self._opened_reader_labels,
        )

    def _opened_reader_labels(self) -> Iterable[str]:
        """Provide missing-attribute diagnostics without resolving pending readers."""
        nodes = self.nodes
        return nodes.opened_labels() if isinstance(nodes, _StoredSources) else nodes

    @classmethod
    def _from_nodes(
        cls,
        name: tuple[str, ...],
        nodes: Mapping[str, JobNode | SideEffectJobNode],
        dag: OrcaDAG[JobNode | SideEffectJobNode],
        saved_schemas: Mapping[str, Mapping[str, Any]],
        source_details: Mapping[str, str],
        deferred_sources: Mapping[str, Callable[[], StreamProtocol | str]],
    ) -> SourceOnlyPipelineJob:
        """Build the view from descriptor-backed job nodes in saved order."""
        warn_provisional_use(
            "PipelineJob source-only load",
            "PipelineJob.load(read_only=True) is provisional and may change in a later release.",
            record_identity=False,
        )
        sources: dict[str, StreamProtocol] = {}
        unavailable: dict[str, str] = {}
        loaders: dict[str, Callable[[], StreamProtocol | str]] = {}
        kinds: dict[str, str] = {}
        source_keys: dict[str, str] = {}
        schemas = {
            label: SavedSchemaDisplay.from_descriptor(schema)
            for label, schema in saved_schemas.items()
        }
        path_error = None
        try:
            derived_source_job_path(name)
        except ValueError as exc:
            path_error = str(exc)
        for label, node in nodes.items():
            key = label
            if isinstance(node, SourceJobNode):
                key = label if node.name in nodes else node.name
                source_keys[label] = key
            kinds[key] = node.node_type

            if isinstance(node, SourceJobNode):
                if (load := deferred_sources.get(node.name)) is not None:
                    loaders[key] = load
                    continue
                reason = "no source binding was saved"
            elif isinstance(node, (FunctionJobNode, OperatorJobNode)):
                try:
                    reason = node._stored_source_unavailable_reason()  # pyright: ignore[reportPrivateUsage]  # stored source availability
                    reason = reason or path_error
                    if reason is None:
                        sources[label] = DerivedSource(
                            origin=node,
                            config=node.orcapod_config,
                            _source_only=True,
                            _saved_display_schema=schemas[label],
                            # As a reconnected binding would: the dependencies
                            # the saved graph records, for the cycle check.
                            # Without a record in the saved graph there are
                            # none to give (ITL-2086).
                            _stored_dependencies=stored_binding_dependencies(node),
                        )
                        continue
                except Exception as exc:
                    exc.add_note(f"Opening stored results of node {label!r}.")
                    raise
            else:
                reason = "this node type does not store output rows"
            unavailable[key] = reason

        readers = _StoredSources(sources, unavailable, kinds, loaders)
        return cls(
            name,
            tuple(nodes),
            readers,
            _UnavailableSources(readers, kinds)
            if loaders
            else MappingProxyType(unavailable),
            dag,
            MappingProxyType(schemas),
            MappingProxyType(source_details),
            MappingProxyType(source_keys),
        )

    @override
    def __repr__(self) -> str:
        """Summarize the view and point to its inspection methods."""
        if isinstance(self.nodes, _StoredSources) and self.nodes.has_pending_readers:
            summary = "configured sources open on access"
        else:
            count = len(self.nodes)
            readers = "source" if count == 1 else "sources"
            summary = (
                f"{count} readable {readers}, {len(self.unavailable)} without a reader"
            )
        return (
            f"Read-only job {'.'.join(self.name)!r} (provisional) — {summary}\n"
            "  See .nodes for readers, .unavailable for reasons and .diagram() for the graph."
        )

    def _reader_fact(self, label: str) -> tuple[str, str]:
        """Describe access for the node with this graph label."""
        if (key := self._source_keys.get(label)) is not None:
            reason = (
                self.nodes.unavailable_reason(key, resolve=False)
                if isinstance(self.nodes, _StoredSources)
                else self.unavailable.get(key)
            )
            return "source access", _reader_access("source", reason)
        return "stored results", stored_result_access(self.unavailable.get(label))

    def diagram(
        self,
        *,
        direction: Direction = "LR",
        collapse: bool = False,
        max_nodes: int = 400,
        highlight: Highlight | None = None,
    ) -> PipelineDiagram:
        """Draw the saved graph with each node's schema and stored-result availability.

        The diagram computes nothing. Display it in a notebook or print it for a
        plain-text listing. This interface is provisional, like the read-only view.

        Args:
            direction: Lay out the graph from left to right (`"LR"`) or top to
                bottom (`"TB"`).
            collapse: Fold eligible joins and column operators into their edges.
            max_nodes: Above this many nodes, display the text listing.
            highlight: Nodes and edges to emphasize, with an optional note.

        Returns:
            A diagram of the saved job.

        Raises:
            ValueError: If the direction or node limit is invalid, or the highlight
                names a node outside the saved graph.
        """
        from orcapod.pipeline.diagram import PipelineDiagram

        return PipelineDiagram(
            self,
            direction=direction,
            collapse=collapse,
            max_nodes=max_nodes,
            highlight=highlight,
        )

    def _repr_mimebundle_(
        self,
        include: Iterable[str] | None = None,
        exclude: Iterable[str] | None = None,
        **kwargs: object,
    ) -> dict[str, str]:
        """Display the saved diagram in a notebook."""
        return self.diagram()._repr_mimebundle_(include, exclude, **kwargs)  # pyright: ignore[reportPrivateUsage]  # delegate the notebook hook

    def run(self, *args: object, **kwargs: object) -> Never:
        """Refuse execution of the saved job."""
        raise RuntimeError("A source-only pipeline job cannot run")

    async def run_async(self, *args: object, **kwargs: object) -> Never:
        """Refuse asynchronous execution of the saved job."""
        raise RuntimeError("A source-only pipeline job cannot run")
