"""PodInvocation — minimal recording primitives for pipeline invocations.

These lightweight value objects capture a pod-plus-streams invocation at
recording time. Bound capture keys use the structure and source chain,
and unbound capture keys use the structure and name chain.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any
from weakref import ReferenceType

from orcapod.contexts import resolve_context
from orcapod.core.base import ContentIdentifiableBase, PipelineElementBase
from orcapod.core.output_bindings import require_current_outputs
from orcapod.core.identity_chains import (
    graph_hash,
    pipeline_argument_group,
    structural_argument_symmetry,
    IdentityChainsMixin,
    require_builtin_operator_identity,
)

if TYPE_CHECKING:
    from collections.abc import Callable, MutableMapping

    from orcapod.protocols.core_protocols import (
        ArgumentGroup,
        FunctionPodProtocol,
        OperatorPodProtocol,
        SideEffectPodProtocol,
        StreamProtocol,
    )
    from orcapod.protocols.hashing_protocols import SemanticHasherProtocol
    from orcapod.types import ContentHash


CaptureStreamKeys = tuple["StreamProtocol | ReferenceType[StreamProtocol]", str]


class PodInvocation(  # pyright: ignore[reportUnsafeMultipleInheritance]  # Both hash bases use cooperative super().__init__.
    ContentIdentifiableBase, PipelineElementBase, IdentityChainsMixin
):
    """Abstract recording primitive for a pod applied to input streams.

    Its identity follows the pod and each argument occurrence, as on the
    corresponding compiled node.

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
        return structural_argument_symmetry(self._pod, inputs)

    def pipeline_hash(
        self, hasher: SemanticHasherProtocol | None = None
    ) -> ContentHash:
        """Return the structure hash of this invocation."""
        require_current_outputs(*self._input_streams)
        return super().pipeline_hash(
            self._identity_hasher if hasher is None else hasher
        )

    def content_hash(self, hasher: SemanticHasherProtocol | None = None) -> ContentHash:
        """Return the invocation's structure and bound-source identity."""
        return IdentityChainsMixin.content_hash(self, hasher)

    def identity_structure(self) -> Any:
        return self.pipeline_identity_structure()

    def pipeline_identity_structure(self) -> Any:
        """Return the pod and its complete structural argument group."""
        require_current_outputs(*self._input_streams)
        if isinstance(self, OperatorInvocation):
            require_builtin_operator_identity(self._pod)
        return (
            self._pod,
            pipeline_argument_group(self._pod, self._input_streams),
        )

    def capture_keys(
        self,
        streams: MutableMapping[int, CaptureStreamKeys],
        input_key: Callable[[StreamProtocol], str],
    ) -> tuple[str, tuple[str, ...]]:
        """Compute graph keys bottom-up so deep captures stay stack-safe."""
        pending = [(stream, False) for stream in reversed(self.input_streams)]
        while pending:
            stream, expanded = pending.pop()
            stream_id = id(stream)
            if (previous := streams.get(stream_id)) is not None:
                owner = previous[0]
                if (owner() if isinstance(owner, ReferenceType) else owner) is stream:
                    continue
            if (
                not expanded
                and stream.producer is not None
                and (inputs := stream.upstreams)
            ):
                pending.append((stream, True))
                pending.extend((upstream, False) for upstream in reversed(inputs))
                continue
            streams[stream_id] = (stream, input_key(stream))

        return graph_hash(self).to_string(), tuple(
            streams[id(stream)][1] for stream in self.input_streams
        )


class FunctionInvocation(PodInvocation):
    """Invocation of a function pod against a single input stream.

    Args:
        pod: A ``FunctionPodProtocol`` instance.
        input_streams: Tuple with exactly one stream.
        label: Optional display label.
        ephemeral: Whether the step's new results are held for the session only
            (ITL-2184). Part of no identity.

    Raises:
        ValueError: If ``input_streams`` does not contain exactly one element.
    """

    def __init__(
        self,
        pod: "FunctionPodProtocol",
        input_streams: "tuple[StreamProtocol, ...]",
        label: str | None = None,
        ephemeral: bool = False,
    ) -> None:
        if len(input_streams) != 1:
            raise ValueError(
                f"FunctionInvocation requires exactly 1 input stream; "
                f"got {len(input_streams)}."
            )
        super().__init__(pod=pod, input_streams=input_streams, label=label)
        self._ephemeral = ephemeral

    @property
    def ephemeral(self) -> bool:
        """Whether the step's new results are held for the session only."""
        return self._ephemeral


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
