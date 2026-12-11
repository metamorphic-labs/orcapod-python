from __future__ import annotations

from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

from orcapod.protocols.core_protocols.datagrams import DataProtocol, TagProtocol
from orcapod.protocols.core_protocols.data_function import DataFunctionProtocol
from orcapod.protocols.core_protocols.pod import PodProtocol
from orcapod.protocols.core_protocols.streams import StreamProtocol
from orcapod.protocols.hashing_protocols import PipelineElementProtocol
from orcapod.types import PodConfig

if TYPE_CHECKING:
    from orcapod.protocols.observability_protocols import DataExecutionLoggerProtocol


@runtime_checkable
class FunctionPodProtocol(PodProtocol, PipelineElementProtocol, Protocol):
    """
    PodProtocol based on DataFunctionProtocol.
    """

    @property
    def data_function(self) -> DataFunctionProtocol:
        """The ``DataFunctionProtocol`` that defines the computation for this pod."""
        ...

    @property
    def pod_config(self) -> PodConfig:
        """Per-pod executor configuration."""
        ...

    @property
    def ctx_arg_name(self) -> str | None:
        """Parameter name auto-injected with ``InvocationContext``, or ``None``."""
        ...

    def process(
        self,
        *streams: StreamProtocol,
        label: str | None = None,
        ephemeral: bool = False,
    ) -> StreamProtocol:
        """Apply the pod to the input streams, recording the step when a job records.

        Args:
            *streams: Input streams to process.
            label: Optional label for tracking.
            ephemeral: Hold the step's new results for the session only (ITL-2184).

        Returns:
            The output stream.
        """
        ...

    def process_data(
        self,
        tag: TagProtocol,
        data: DataProtocol,
        *,
        logger: DataExecutionLoggerProtocol | None = None,
        run_id: str | None = None,
    ) -> tuple[TagProtocol, DataProtocol | None]: ...

    async def async_process_data(
        self,
        tag: TagProtocol,
        data: DataProtocol,
        *,
        logger: DataExecutionLoggerProtocol | None = None,
        run_id: str | None = None,
    ) -> tuple[TagProtocol, DataProtocol | None]: ...

    def to_config(self) -> dict[str, Any]:
        """Serialize this function pod to a JSON-compatible config dict."""
        ...

    @classmethod
    def from_config(cls, config: dict[str, Any]) -> "FunctionPodProtocol":
        """Reconstruct a function pod from a config dict."""
        ...
