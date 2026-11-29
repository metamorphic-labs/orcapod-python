"""Provisional pod kinds and their shared construction warning."""

from collections.abc import Mapping
from types import MappingProxyType

from orcapod.utils.provisional import warn_provisional_use

CONTEXT_FUNCTION_POD = "FunctionPod with a context argument"

PROVISIONAL_PODS: Mapping[str, str] = MappingProxyType(
    {"SideEffectPod": "ITL-947", CONTEXT_FUNCTION_POD: "ITL-947"}
)
"""Provisional pod kinds mapped to the issues that decide their contracts."""


def warn_provisional_pod(name: str | None) -> None:
    """Record use of a provisional pod and warn once per kind per process.

    Args:
        name: The provisional kind, or None for a pod outside the list.
    """
    if name is None:
        return
    if name == CONTEXT_FUNCTION_POD:
        message = (
            "A function pod with a context argument is provisional. Its identity, when it is "
            "called, and where its results are stored may change in a later version. Stored "
            "tables at this pod and downstream may move, and a side effect may be repeated "
            "once after an upgrade."
        )
    else:
        message = (
            f"{name} is provisional. Its identity, when it delivers, and "
            "the layout of its delivery log may change in a later version. Stored "
            "tables at this pod and downstream may move, and a delivery may be "
            "repeated once after an upgrade."
        )
    warn_provisional_use(name, message)
