"""Read-only access to the stored node results of a saved pipeline job."""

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
    from orcapod.side_effects import SideEffectJobNode
    from orcapod.types.provenance import Highlight


class _StoredSources(Mapping[str, "DerivedSource"]):
    def __init__(
        self,
        sources: dict[str, DerivedSource],
        unavailable: Mapping[str, str],
        kinds: dict[str, str],
    ) -> None:
        self._sources = sources
        self._unavailable = unavailable
        self._kinds: dict[str, str] = kinds

    def __getitem__(self, label: str) -> DerivedSource:
        if label in self._unavailable:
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
        lines = ["Stored node sources"]
        for label, kind in self._kinds.items():
            reason = self._unavailable.get(label)
            state = stored_result_access(reason)
            lines.append(f"  {label!r} ({node_kind_text(kind)}) — {state}")
        return "\n".join(lines)


@dataclass(frozen=True)
class SourceOnlyPipelineJob:
    """A provisional view of saved pipeline node results, opened by `PipelineJob.load`.

    Access a stored source by its label, for example `view.summary`. Use
    `view.nodes[label]` to look up a label by its exact spelling.

    Attributes:
        name: The saved job name, as a tuple of components.
        labels: All saved node labels, in saved order.
        nodes: Read-only mapping of labels that can present stored results to their
            derived sources. Lookup of an unavailable label raises `KeyError` with
            the reason. Sources read rows on demand and raise `RuntimeError` if their
            store has no matching results.
        unavailable: Read-only mapping of excluded labels to their reasons.
    """

    name: tuple[str, ...]
    labels: tuple[str, ...]
    nodes: Mapping[str, DerivedSource]
    unavailable: Mapping[str, str]
    _dag: OrcaDAG[JobNode | SideEffectJobNode] = field(repr=False, compare=False)
    _schemas: Mapping[str, SavedSchemaDisplay] = field(repr=False, compare=False)
    _source_details: Mapping[str, str] = field(repr=False, compare=False)

    def __getattr__(self, item: str) -> Any:
        """Look up stored sources by node label as attribute access."""
        return resolve_node_attribute(
            self, item, "nodes", unavailable_attribute="unavailable"
        )

    @classmethod
    def _from_nodes(
        cls,
        name: tuple[str, ...],
        nodes: Mapping[str, JobNode | SideEffectJobNode],
        dag: OrcaDAG[JobNode | SideEffectJobNode],
        saved_schemas: Mapping[str, Mapping[str, Any]],
        source_details: Mapping[str, str],
    ) -> SourceOnlyPipelineJob:
        """Build the view from descriptor-backed job nodes in saved order."""
        warn_provisional_use(
            "PipelineJob source-only load",
            "PipelineJob.load(read_only=True) is provisional and may change in a later release.",
            record_identity=False,
        )
        sources: dict[str, DerivedSource] = {}
        unavailable: dict[str, str] = {}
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
            if isinstance(node, (FunctionJobNode, OperatorJobNode)):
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
            elif isinstance(node, SourceJobNode):
                reason = "source slots do not store their original data"
            else:
                reason = "this node type does not store output rows"
            unavailable[label] = reason

        reasons = MappingProxyType(unavailable)
        kinds = {label: node.node_type for label, node in nodes.items()}
        return cls(
            name,
            tuple(nodes),
            _StoredSources(sources, reasons, kinds),
            reasons,
            dag,
            MappingProxyType(schemas),
            MappingProxyType(source_details),
        )

    @override
    def __repr__(self) -> str:
        """Summarize the view and point to its inspection methods."""
        count = len(self.nodes)
        readers = "source" if count == 1 else "sources"
        return (
            f"Read-only job {'.'.join(self.name)!r} (provisional) — "
            f"{count} stored-result {readers}, {len(self.unavailable)} without a reader\n"
            "  See .nodes for stored sources, .unavailable for reasons and .diagram() for the graph."
        )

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
