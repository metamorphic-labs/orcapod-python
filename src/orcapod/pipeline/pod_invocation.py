"""PodInvocation — minimal recording primitives for pipeline invocations.

These lightweight value objects capture a pod-plus-streams invocation at
recording time. Their legacy content hash mirrors the compiled node's.
The capture registry retains argument occurrences independently of that hash.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any
from weakref import ReferenceType

from orcapod.contexts import resolve_context
from orcapod.core.base import ContentIdentifiableBase, PipelineElementBase
from orcapod.core.identity_chains import (
    content_argument_group,
    structural_argument_group,
    IdentityChainsMixin,
    require_builtin_operator_identity,
)

if TYPE_CHECKING:
    from collections.abc import MutableMapping

    from orcapod.protocols.core_protocols import (
        ArgumentGroup,
        FunctionPodProtocol,
        OperatorPodProtocol,
        PodProtocol,
        SideEffectPodProtocol,
        StreamProtocol,
    )
    from orcapod.protocols.hashing_protocols import SemanticHasherProtocol
    from orcapod.types import ContentHash


CaptureStreamKeys = tuple[
    "StreamProtocol | ReferenceType[StreamProtocol]", "ContentHash", "ContentHash"
]


class PodInvocation(  # pyright: ignore[reportUnsafeMultipleInheritance]  # Both hash bases use cooperative super().__init__.
    ContentIdentifiableBase, PipelineElementBase, IdentityChainsMixin
):
    """Abstract recording primitive for a pod applied to input streams.

    ``PodInvocation.identity_structure()`` returns
    ``(pod, pod.argument_symmetry(input_streams))``, which mirrors
    ``StreamBase.identity_structure()`` and therefore guarantees that the
    hash of a ``PodInvocation`` equals the hash of the corresponding
    compiled node (``FunctionNode`` / ``OperatorNode``).

    Args:
        pod: The pod being invoked (function or operator).
        input_streams: Tuple of upstream streams passed to the pod.
        label: Optional display label for the resulting compiled node.
    """

    def __init__(
        self,
        pod: Any,
        input_streams: "tuple[StreamProtocol, ...]",
        label: str | None = None,
    ) -> None:
        super().__init__()
        self._pod = pod
        self._input_streams = tuple(input_streams)
        self._label = label

    # ------------------------------------------------------------------
    # Properties
    # ------------------------------------------------------------------

    @property
    def pod(self) -> Any:
        """The pod being invoked."""
        return self._pod

    @property
    def input_streams(self) -> "tuple[StreamProtocol, ...]":
        """Upstream streams passed to this invocation."""
        return self._input_streams

    @property
    def label(self) -> str | None:
        """Optional display label for the compiled node."""
        return self._label

    # ------------------------------------------------------------------
    # Identity — mirrors StreamBase.identity_structure()
    # ------------------------------------------------------------------

    @property
    def _identity_hasher(self) -> SemanticHasherProtocol:
        """Use the same structural hasher as the node for this invocation."""
        return resolve_context(self._pod.data_context_key).semantic_hasher

    def _identity_inputs(self) -> tuple[StreamProtocol, ...]:
        """Return the recorded arguments in order."""
        if isinstance(self, OperatorInvocation):
            require_builtin_operator_identity(self._pod)
        return self.input_streams

    def _identity_symmetry(self, inputs: tuple[StreamProtocol, ...]) -> ArgumentGroup:
        """Respect the recorded pod's argument symmetry."""
        return self._pod.argument_symmetry(inputs)

    def pipeline_hash(
        self, hasher: SemanticHasherProtocol | None = None
    ) -> ContentHash:
        """Return the structure hash of this invocation."""
        return super().pipeline_hash(
            self._identity_hasher if hasher is None else hasher
        )

    def identity_structure(self) -> Any:
        """Return ``(pod, pod.argument_symmetry(input_streams))``.

        This matches the identity structure of the corresponding compiled
        node, ensuring hash equality between invocation and node.
        """
        if isinstance(self, OperatorInvocation):
            require_builtin_operator_identity(self._pod)
        return (
            self._pod,
            content_argument_group(self._pod.argument_symmetry(self._input_streams)),
        )

    def pipeline_identity_structure(self) -> Any:
        """Return the pod and its complete structural argument group."""
        if isinstance(self, OperatorInvocation):
            require_builtin_operator_identity(self._pod)
        return (
            self._pod,
            structural_argument_group(
                self._input_streams, self._pod.argument_symmetry(self._input_streams)
            ),
        )

    def capture_keys(
        self, streams: MutableMapping[int, CaptureStreamKeys]
    ) -> tuple[str, tuple[str, ...]]:
        """Resolve multiplicity-aware registry keys while storage keeps its old hash."""

        def invocation_key(
            pod: PodProtocol,
            inputs: tuple[StreamProtocol, ...],
            legacy_key: ContentHash,
            hasher: SemanticHasherProtocol,
        ) -> ContentHash:
            overrides: dict[int, ContentHash] = {}
            for stream in inputs:
                _, legacy, key = streams[id(stream)]
                if key != legacy:
                    overrides[id(stream)] = key
            group = pod.argument_symmetry(inputs)
            if not overrides and group == content_argument_group(group):
                return legacy_key

            def resolve(obj: Any) -> ContentHash:
                key = overrides.get(id(obj))
                return key if key is not None else obj.content_hash(hasher)

            # The semantic hasher sorts SymmetricGroup members without deduplicating
            # them. The legacy set encoding stays equivalent when none were lost.
            return hasher.hash_object((pod, group), resolver=resolve)

        # Walk uncached streams bottom-up. The memo is keyed by object identity:
        # distinct streams can share a legacy digest but have different repeats.
        pending: list[
            tuple[StreamProtocol, tuple[PodProtocol, tuple[StreamProtocol, ...]] | None]
        ] = [(stream, None) for stream in reversed(self.input_streams)]
        while pending:
            stream, expanded = pending.pop()
            stream_id = id(stream)
            if (previous := streams.get(stream_id)) is not None:
                owner = previous[0]
                if (owner() if isinstance(owner, ReferenceType) else owner) is stream:
                    continue
            if expanded is None:
                pod = stream.producer
                if pod is not None and (inputs := stream.upstreams):
                    pending.append((stream, (pod, inputs)))
                    pending.extend((upstream, None) for upstream in reversed(inputs))
                    continue
            legacy = stream.content_hash()
            key = legacy
            if expanded is not None:
                pod, inputs = expanded
                hasher = (
                    stream.data_context.semantic_hasher
                    if isinstance(stream, ContentIdentifiableBase)
                    else self.data_context.semantic_hasher
                )
                key = invocation_key(pod, inputs, legacy, hasher)
            streams[stream_id] = (stream, legacy, key)

        key = invocation_key(
            self.pod,
            self.input_streams,
            self.content_hash(),
            self.data_context.semantic_hasher,
        )
        return key.to_string(), tuple(
            streams[id(stream)][2].to_string() for stream in self.input_streams
        )


class FunctionInvocation(PodInvocation):
    """Invocation of a function pod against a single input stream.

    Args:
        pod: A ``FunctionPodProtocol`` instance.
        input_streams: Tuple with exactly one stream.
        label: Optional display label.

    Raises:
        ValueError: If ``input_streams`` does not contain exactly one element.
    """

    def __init__(
        self,
        pod: "FunctionPodProtocol",
        input_streams: "tuple[StreamProtocol, ...]",
        label: str | None = None,
    ) -> None:
        if len(input_streams) != 1:
            raise ValueError(
                f"FunctionInvocation requires exactly 1 input stream; "
                f"got {len(input_streams)}."
            )
        super().__init__(pod=pod, input_streams=input_streams, label=label)


class OperatorInvocation(PodInvocation):
    """Invocation of an operator pod against one or more input streams.

    Args:
        pod: An ``OperatorPodProtocol`` instance.
        input_streams: Tuple with one or more streams.
        label: Optional display label.

    Raises:
        ValueError: If ``input_streams`` is empty.
    """

    def __init__(
        self,
        pod: "OperatorPodProtocol",
        input_streams: "tuple[StreamProtocol, ...]",
        label: str | None = None,
    ) -> None:
        if len(input_streams) == 0:
            raise ValueError("OperatorInvocation requires at least 1 input stream.")
        super().__init__(pod=pod, input_streams=input_streams, label=label)


class SideEffectInvocation(PodInvocation):
    """Invocation of a side-effect pod against exactly one input stream.

    Args:
        pod: A ``SideEffectPodProtocol`` instance.
        input_streams: Tuple with exactly one stream.
        label: Optional display label.

    Raises:
        ValueError: If ``input_streams`` does not contain exactly one element.
    """

    def __init__(
        self,
        pod: "SideEffectPodProtocol",
        input_streams: "tuple[StreamProtocol, ...]",
        label: str | None = None,
    ) -> None:
        if len(input_streams) != 1:
            raise ValueError(
                f"SideEffectInvocation requires exactly 1 input stream; "
                f"got {len(input_streams)}."
            )
        super().__init__(pod=pod, input_streams=input_streams, label=label)
