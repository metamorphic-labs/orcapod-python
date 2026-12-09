"""Resolve node labels as fallback attributes of a pipeline or job."""

from collections.abc import Callable, Iterable, Mapping
from typing import Any, cast


def resolve_node_attribute(
    owner: object,
    item: str,
    mapping_attribute: str,
    *,
    unavailable_attribute: str | None = None,
    available_labels: Callable[[], Iterable[str]] | None = None,
) -> Any:
    """Look up a missing public attribute in the owner's node mapping."""
    if item.startswith("_"):
        raise AttributeError(item)
    # Bypass __getattr__ while retrieving the mapping, including during initialization.
    nodes = object.__getattribute__(owner, mapping_attribute)
    try:
        return nodes[item]
    except KeyError:
        labels = nodes if available_labels is None else available_labels()
        message = (
            f"{type(owner).__name__!r} has no attribute {item!r}. "
            f"Available node labels: {sorted(labels)}. "
            "Use .nodes for exact-string lookup."
        )
        if unavailable_attribute is not None:
            unavailable = cast(
                Mapping[str, str], object.__getattribute__(owner, unavailable_attribute)
            )
            if item in unavailable:
                message += (
                    f" See .{unavailable_attribute}[{item!r}] for why this label "
                    "is unavailable."
                )
        raise AttributeError(message) from None
