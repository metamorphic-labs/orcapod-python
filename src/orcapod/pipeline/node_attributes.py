"""Resolve node labels as fallback attributes of a pipeline or job."""

from typing import Any


def resolve_node_attribute(owner: object, item: str, mapping_attribute: str) -> Any:
    """Look up a missing public attribute in the owner's node mapping."""
    if item.startswith("_"):
        raise AttributeError(item)
    # Bypass __getattr__ while retrieving the mapping, including during initialization.
    nodes = object.__getattribute__(owner, mapping_attribute)
    try:
        return nodes[item]
    except KeyError:
        raise AttributeError(
            f"{type(owner).__name__!r} has no attribute {item!r}. "
            f"Available node labels: {sorted(nodes)}"
        ) from None
