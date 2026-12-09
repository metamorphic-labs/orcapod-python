"""Read-only access to the sources and stored results of a saved pipeline job."""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Never

from typing_extensions import override

from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.core.nodes.source_node import SourceJobNode
from orcapod.core.sources.derived_source import DerivedSource
from orcapod.core.sources.display_names import (
    SavedSchemaDisplay,
    node_kind_text,
    stored_result_access,
)
from orcapod.core.sources.source_ids import derived_source_job_path
from orcapod.utils.provisional import warn_provisional_use

if TYPE_CHECKING:
    from orcapod.core.nodes import JobNode
    from orcapod.pipeline.dag import OrcaDAG
    from orcapod.pipeline.diagram import Direction, PipelineDiagram
    from orcapod.protocols.core_protocols import StreamProtocol
    from orcapod.side_effects import SideEffectJobNode
    from orcapod.types.provenance import Highlight


class _StoredSources(Mapping[str, "StreamProtocol"]):
    def __init__(
        self,
        sources: dict[str, StreamProtocol],
        unavailable: Mapping[str, str],
        kinds: dict[str, str],
    ) -> None:
        self._sources = sources
        self._unavailable = unavailable
        self._kinds: dict[str, str] = kinds

    def __getitem__(self, label: str) -> StreamProtocol:
        if label in self._unavailable:
            if self._kinds[label] == "source":
                raise KeyError(
                    f"Source slot {label!r} is unavailable: {self._unavailable[label]}"
                )
            raise KeyError(
                f"Node {label!r} has no stored results: {self._unavailable[label]}"
            )
        return self._sources[label]

    def __iter__(self) -> Iterator[str]:
        return iter(self._sources)

    def __len__(self) -> int:
        return len(self._sources)

    @override
    def __repr__(self) -> str:
        lines = ["Job sources and stored results"]
        for label, kind in self._kinds.items():
            reason = self._unavailable.get(label)
            state = _reader_access(kind, reason)
            lines.append(f"  {label!r} ({node_kind_text(kind)}) — {state}")
        return "\n".join(lines)


def _reader_access(kind: str, reason: str | None) -> str:
    if kind == "source" and reason is None:
        return "reader configured from the saved source"
    return stored_result_access(reason)


@dataclass(frozen=True)
class SourceOnlyPipelineJob:
    """A provisional view of saved pipeline sources and results.

    Attributes:
        name: The saved job name, as a tuple of components.
        labels: All saved node labels, in saved order.
        nodes: Read-only mapping of source slot names to rebuilt sources and result
            node labels to stored-result sources. If a slot name is also another
            node's label, use the source's graph label. Lookup of an unavailable
            entry raises `KeyError` with the reason.
        unavailable: Read-only mapping of excluded entries to their reasons.
    """

    name: tuple[str, ...]
    labels: tuple[str, ...]
    nodes: Mapping[str, StreamProtocol]
    unavailable: Mapping[str, str]
    _dag: OrcaDAG[JobNode | SideEffectJobNode] = field(repr=False, compare=False)
    _schemas: Mapping[str, SavedSchemaDisplay] = field(repr=False, compare=False)
    _source_details: Mapping[str, str] = field(repr=False, compare=False)
    _source_keys: Mapping[str, str] = field(repr=False, compare=False)

    @classmethod
    def _from_nodes(
        cls,
        name: tuple[str, ...],
        nodes: Mapping[str, JobNode | SideEffectJobNode],
        dag: OrcaDAG[JobNode | SideEffectJobNode],
        saved_schemas: Mapping[str, Mapping[str, Any]],
        source_details: Mapping[str, str],
        bound_sources: Mapping[str, StreamProtocol],
        source_failures: Mapping[str, str],
        *,
        include_operator_results: bool,
    ) -> SourceOnlyPipelineJob:
        """Build the view from descriptor-backed job nodes in saved order."""
        warn_provisional_use(
            "PipelineJob source-only load",
            "PipelineJob.load(read_only=True) is provisional and may change in a later release.",
            record_identity=False,
        )
        sources: dict[str, StreamProtocol] = {}
        unavailable: dict[str, str] = {}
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
                if (source := bound_sources.get(node.name)) is not None:
                    sources[key] = source
                    continue
                reason = source_failures.get(node.name, "no source binding was saved")
            elif isinstance(node, OperatorJobNode) and not include_operator_results:
                reason = "publications do not include operator results"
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
                        )
                        continue
                except Exception as exc:
                    exc.add_note(f"Opening stored results of node {label!r}.")
                    raise
            else:
                reason = "this node type does not store output rows"
            unavailable[key] = reason

        reasons = MappingProxyType(unavailable)
        return cls(
            name,
            tuple(nodes),
            _StoredSources(sources, reasons, kinds),
            reasons,
            dag,
            MappingProxyType(schemas),
            MappingProxyType(source_details),
            MappingProxyType(source_keys),
        )

    @override
    def __repr__(self) -> str:
        """Summarize the view and point to its inspection methods."""
        count = len(self.nodes)
        readers = "source" if count == 1 else "sources"
        return (
            f"Read-only job {'.'.join(self.name)!r} (provisional) — "
            f"{count} readable {readers}, {len(self.unavailable)} without a reader\n"
            "  See .nodes for readers, .unavailable for reasons and .diagram() for the graph."
        )

    def _reader_fact(self, label: str) -> tuple[str, str]:
        """Describe access for the node with this graph label."""
        if (key := self._source_keys.get(label)) is not None:
            return "source access", _reader_access("source", self.unavailable.get(key))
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
