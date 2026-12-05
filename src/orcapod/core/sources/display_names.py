"""How a source is named where a pipeline is shown (ITL-1454): by its assigned label.

Display only: a slot's name, a node's label, every hash, id and stored path are what they
are without it. Everything is read from what a source stores; no method or property of a
source is called, so showing a pipeline runs no user code.
"""

from __future__ import annotations

from collections.abc import Collection, Iterable, Mapping
import re
from dataclasses import dataclass
from types import GetSetDescriptorType
from typing import Any


_NODE_KIND_TEXT = {
    "source": "source",
    "operator": "operator",
    "function": "function pod",
    "side_effect_function": "function pod with side effects",
    "side_effect": "side-effect pod",
}


def node_kind_text(kind: str) -> str:
    """Return the display name of a node's kind."""
    return _NODE_KIND_TEXT.get(kind, kind)


def schema_pairs(schema: Mapping[str, object]) -> tuple[tuple[str, str], ...]:
    """Format the column names and types of a live schema."""
    return tuple((name, _schema_type_text(tp)) for name, tp in schema.items())


def _schema_type_text(tp: object) -> str:
    """Format a Python type as it appears in a pipeline diagram."""
    if isinstance(tp, type) and not getattr(tp, "__args__", None):
        return tp.__name__
    return str(tp).replace("typing.", "")


_SAVED_EXTENSION = re.compile(r"extension<([^;<>]+);[0-9a-f]*>")


@dataclass(frozen=True)
class SavedSchemaDisplay:
    """The displayable columns of a saved node, independent of registered classes."""

    tags: tuple[tuple[str, str], ...]
    data: tuple[tuple[str, str], ...]
    has_logical_types: bool

    @classmethod
    def from_descriptor(cls, schema: Mapping[str, Any]) -> SavedSchemaDisplay:
        """Build display text from the Arrow type declarations stored in a job."""
        from orcapod.pipeline.serialization import parse_arrow_type_string
        from orcapod.semantic_types.universal_converter import UniversalTypeConverter

        converter = UniversalTypeConverter()
        has_logical_types = False

        def columns(group: str) -> tuple[tuple[str, str], ...]:
            nonlocal has_logical_types
            declarations: dict[str, str] = schema.get(group, {})
            nullable = set(schema.get("nullable", {}).get(group, ()))
            descriptions: list[tuple[str, str]] = []
            for name, text in declarations.items():
                if "extension<" in text:
                    has_logical_types = True
                    description = _SAVED_EXTENSION.sub(r"\1", text)
                else:
                    try:
                        arrow_type = parse_arrow_type_string(text)
                        description = _schema_type_text(
                            converter.arrow_type_to_python_type(arrow_type)
                        )
                    except (ValueError, TypeError, NotImplementedError):
                        description = text
                descriptions.append(
                    (name, f"{description} | None" if name in nullable else description)
                )
            return tuple(descriptions)

        tags, data = columns("tag"), columns("data")
        return cls(tags, data, has_logical_types)


def stored_result_access(reason: str | None) -> str:
    """Describe a saved node's reader without making a claim about stored rows."""
    if reason is not None:
        return f"no reader ({reason})"
    return "reader configured (matching rows checked on read)"


@dataclass(frozen=True)
class LabelledSource:
    """A source with an assigned label, as a display names it.

    Attributes:
        label: The assigned label.
        source_id: The full source id (``<kind>_v<N>:<name>``).
        parts: What tells it apart from a source of the same label, shortest first
            (a SpiralDB table's dataset, its project, both, then any source's name and
            id); ``""`` for a part its kind lacks.
    """

    label: str
    source_id: str
    parts: tuple[str, ...]


# The slots of ``type`` itself: an attribute or property a metaclass defines under the
# same name is not read.
_TYPE_MRO: Any = type.__dict__["__mro__"]
_TYPE_DICT: Any = type.__dict__["__dict__"]


def class_mro(cls: type) -> tuple[type, ...]:
    """Return a class and its bases, read past any metaclass hook."""
    return _TYPE_MRO.__get__(cls)


def class_dicts(cls: type) -> list[Mapping[str, Any]]:
    """Return the dictionaries of a class and its bases, read past any metaclass hook."""
    return [_TYPE_DICT.__get__(base) for base in class_mro(cls)]


def _is_a(source: object, cls: type) -> bool:
    """Whether ``source`` is an instance of ``cls`` by its real type."""
    return any(b is cls for b in class_mro(type(source)))


def _stored(source: object) -> Mapping[str, Any]:
    """Return an object's instance dictionary, read past any hook its class defines."""
    for namespace in class_dicts(type(source)):
        found = namespace.get("__dict__")
        if type(found) is GetSetDescriptorType:
            return found.__get__(source)
    return {}


def _class_value(source: object, name: str) -> Any:
    """Return what the class of ``source`` or its nearest base declares as ``name``."""
    return next(d[name] for d in class_dicts(type(source)) if name in d)


_LINE_BREAKS = "\n\r\v\f\x1c\x1d\x1e\x85\u2028\u2029"


def _stored_text(source: object, name: str) -> str:
    """Return the text stored under ``name``, as a plain ``str``; ``""`` for none."""
    value = _stored(source).get(name)
    return str.__str__(value) if isinstance(value, str) else ""


def _one_line(text: str) -> str:
    """Return ``text`` with its line breaks written as escapes."""
    return "".join(ascii(c)[1:-1] if c in _LINE_BREAKS else c for c in text)


def labelled_source(stream: Any) -> LabelledSource | None:
    """Return the source as a display names it, or ``None`` when it has no label.

    ``None`` for a stream that is no source, a source with no assigned label and a
    proxy of a source that could not be rebuilt. A ``CachedSource`` is named by its own
    label and the id of the source it wraps. Never raises: a source whose label cannot
    be read is shown as one without a label.

    Args:
        stream: The source, or any stream bound to a slot.
    """
    try:
        return _labelled_source(stream)
    except Exception:  # noqa: BLE001  # a display never changes an outcome
        return None


def _labelled_source(stream: Any) -> LabelledSource | None:
    from orcapod.core.sources.base import RootSource
    from orcapod.core.sources.cached_source import CachedSource
    from orcapod.core.sources.source_ids import build_source_id
    from orcapod.core.sources.source_proxy import SourceProxy

    if not _is_a(stream, RootSource) or _is_a(stream, SourceProxy):
        return None
    label = _one_line(_stored_text(stream, "_label"))
    if not label:
        return None
    source: Any = stream
    while type(source) is CachedSource:
        source = _stored(source).get("_source")
    # A cache accepts any source-like object; only a root source holds a name to show.
    if not _is_a(source, RootSource) or _is_a(source, SourceProxy):
        return None
    name = _stored_text(source, "_source_name")
    if not name:
        return None
    source_id = build_source_id(
        _class_value(source, "SOURCE_KIND"),
        _class_value(source, "SOURCE_VERSION"),
        name,
    )
    declared = _class_value(source, "DISPLAY_PARTS")
    # Only a plain tuple of two plain names is used, so reading it runs no code.
    if (
        type(declared) is not tuple
        or len(declared) != 2
        or not all(type(part) is str for part in declared)
    ):
        declared = ("", "")
    near, far = declared
    dataset, project = _stored_text(source, near), _stored_text(source, far)
    both = f"{project}.{dataset}" if dataset and project else ""
    parts = (dataset, project, both, name, source_id)
    return LabelledSource(label, source_id, tuple(_one_line(p) for p in parts))


def display_names(
    sources: Mapping[str, LabelledSource], names: Collection[str]
) -> dict[str, str]:
    """Return the text each labelled source is shown by: its label when that is enough.

    Sources sharing a label, and a source whose label is another shown name, are shown
    as ``label (part)`` with the shortest part that tells all of them apart. A source no
    part tells apart keeps its own name, so no two texts are ever equal. The order of
    the sources changes nothing.

    Args:
        sources: The labelled sources, by the name each is shown by without a label.
        names: Every name the display shows (the nodes' labels), these included.

    Returns:
        The text, by the same keys as ``sources``.
    """
    groups: dict[str, list[str]] = {}
    for name, source in sources.items():
        groups.setdefault(source.label, []).append(name)
    texts: dict[str, str] = {}
    for label, members in groups.items():
        taken = set(names) - set(members)
        if len(members) == 1 and label not in taken:
            texts[members[0]] = label
            continue
        taken.update(groups)
        for level in zip(*(sources[m].parts for m in members), strict=True):
            shown = [f"{label} ({part})" for part in level]
            if all(level) and len(set(shown)) == len(shown) and not taken & set(shown):
                texts.update(zip(members, shown))
                break
        else:
            texts.update({m: f"{label} ({m})" for m in members})
    used = list(texts.values())
    return {
        n: t if used.count(t) == 1 and t not in set(names) - {n} else n
        for n, t in texts.items()
    }


def node_display_names(nodes: Iterable[Any]) -> dict[str, tuple[str, str]]:
    """Return the text and full source id of each source node shown by its source's label.

    Args:
        nodes: The nodes of one pipeline or job.

    Returns:
        ``(text, source id)`` by node label, for the nodes whose bound source has an
        assigned label; a node given a label of its own, an unbound slot and every other
        node is not listed (it is shown by its own label).
    """
    all_nodes = list(nodes)
    found: dict[str, LabelledSource] = {}
    for node in all_nodes:
        if node.node_type != "source" or node.has_assigned_label:
            continue
        source = labelled_source(getattr(node, "bound_source", None))
        if source is not None:
            found[node.label] = source
    texts = display_names(found, {node.label for node in all_nodes})
    return {name: (text, found[name].source_id) for name, text in texts.items()}
