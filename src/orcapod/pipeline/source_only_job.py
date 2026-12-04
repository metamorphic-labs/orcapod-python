"""Read-only access to the stored node results of a saved pipeline job."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Never

from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.core.nodes.operator_node import OperatorJobNode
from orcapod.core.nodes.source_node import SourceJobNode
from orcapod.core.sources.derived_source import DerivedSource
from orcapod.core.sources.source_ids import derived_source_job_path
from orcapod.utils.provisional import warn_provisional_use


class _StoredSources(Mapping[str, "DerivedSource"]):
    def __init__(
        self, sources: dict[str, DerivedSource], unavailable: Mapping[str, str]
    ) -> None:
        self._sources = sources
        self._unavailable = unavailable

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


@dataclass(frozen=True)
class SourceOnlyPipelineJob:
    """A provisional view of saved pipeline node results, opened by `PipelineJob.load`.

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

    @classmethod
    def _from_nodes(
        cls, name: tuple[str, ...], nodes: Mapping[str, object]
    ) -> SourceOnlyPipelineJob:
        """Build the view from descriptor-backed job nodes in saved order."""
        warn_provisional_use(
            "PipelineJob source-only load",
            "PipelineJob.load(read_only=True) is provisional and may change in a later release.",
            record_identity=False,
        )
        sources: dict[str, DerivedSource] = {}
        unavailable: dict[str, str] = {}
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
                            origin=node, config=node.orcapod_config, _source_only=True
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
        return cls(name, tuple(nodes), _StoredSources(sources, reasons), reasons)

    def run(self, *args: object, **kwargs: object) -> Never:
        """Refuse execution of the saved job."""
        raise RuntimeError("A source-only pipeline job cannot run")

    async def run_async(self, *args: object, **kwargs: object) -> Never:
        """Refuse asynchronous execution of the saved job."""
        raise RuntimeError("A source-only pipeline job cannot run")
