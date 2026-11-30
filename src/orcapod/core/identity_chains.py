"""Compute structure, source and name chains for a stream or invocation."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections import Counter, defaultdict, deque
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import AbstractContextManager, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from functools import cached_property
from itertools import groupby
from typing import TYPE_CHECKING, ClassVar, Protocol, TypeVar, final
from weakref import WeakValueDictionary

from orcapod.core.output_bindings import identity_lock, require_current_outputs
from orcapod.errors import UnboundSourceError
from orcapod.protocols.hashing_protocols import IdentityChains
from orcapod.types import ContentHash
from orcapod.types.argument_groups import SymmetricGroup

if TYPE_CHECKING:
    from orcapod.protocols.core_protocols import (
        ArgumentGroup,
        PodProtocol,
        StreamProtocol,
    )
    from orcapod.protocols.hashing_protocols import (
        ContentIdentifiableProtocol,
        IdentityChainProtocol,
        IdentityWalkProtocol,
        SemanticHasherProtocol,
    )

SOURCE_CHAIN_HASH_LABEL = "source_chain_v1"
NAME_CHAIN_HASH_LABEL = "name_chain_v1"
CONTENT_HASH_LABEL = "content_hash_v1"
NODE_HASH_LABEL = "node_hash_v1"
_LEGACY_GRAPH_KEY_LABEL = "legacy_graph_key_v1"


class UndefinedIdentityError(ValueError):
    """A legacy pipeline element cannot supply its three-chain identity."""


class _GraphIdentity(Protocol):
    def node_hash(self) -> ContentHash: ...
    def pipeline_hash(self) -> ContentHash: ...


def graph_key(
    element: _GraphIdentity | None,
    *,
    legacy_key: str | None = None,
    use_published: bool = True,
) -> str:
    """Use the node hash or retain a separately namespaced legacy graph key."""
    if element is not None:
        if (
            use_published
            and isinstance(element, IdentityChainsMixin)
            and element._compiled_graph_key is not None
        ):
            return element._compiled_graph_key
        try:
            return element.node_hash().to_string()
        except UndefinedIdentityError:
            if legacy_key is None:
                legacy_key = (
                    element._legacy_graph_identity(use_published=use_published)
                    if isinstance(element, IdentityChainsMixin)
                    else element.pipeline_hash().to_string()
                )
    if legacy_key is None:
        raise ValueError("A graph entry without a node must have a saved key.")
    # The node hash method is always node_hash_v1, a disjoint namespace.
    return f"legacy:{legacy_key}"


def assign_graph_key(element: object, key: str) -> None:
    """Publish a compiled node's address for graph lookups."""
    if isinstance(element, IdentityChainsMixin):
        element._compiled_graph_key = key


_reading_chains: ContextVar[bool] = ContextVar("reading_identity_chains", default=False)


@contextmanager
def _identity_read() -> Iterator[None]:
    """Guard recursive identity evaluation against fetching or reading rows."""
    token = _reading_chains.set(True)
    try:
        yield
    finally:
        _reading_chains.reset(token)


def refuse_identity_io(reason: str = "this source requires a schema") -> None:
    """Report why an identity read would need rows or a source callback."""
    if reading_identity_chains():
        raise UndefinedIdentityError(f"Pipeline identity is undefined: {reason}.")


def reading_identity_chains() -> bool:
    """Whether a legacy hash is being resolved for a step 1 chain."""
    return _reading_chains.get()


def require_builtin_operator_identity(operator: object) -> None:
    """Refuse custom operators before resolving identity for a step 1 chain."""
    if reading_identity_chains():
        from orcapod.core.operators import BUILTIN_OPERATOR_TYPES

        if type(operator) not in BUILTIN_OPERATOR_TYPES:
            raise UndefinedIdentityError(
                "Pipeline identity is undefined for a custom operator in this step."
            )


_binding_hash_walk: ContextVar[IdentityWalk | None] = ContextVar(
    "binding_hash_walk", default=None
)


def track_binding_dependency(slot: IdentityChainsMixin) -> None:
    """Record a slot reached through a source wrapper's legacy identity."""
    walk = _binding_hash_walk.get()
    if walk is not None:
        walk.depend_on(slot)


def require_bound_identity_origin(origin: IdentityChainProtocol) -> None:
    """Check a plain derived origin when resolving a new source chain."""
    walk = _binding_hash_walk.get()
    if walk is not None and walk.visit(origin).sources is None:
        raise UnboundSourceError("The derived source has an unbound origin.")


def _hash(label: str, preimage: tuple[object, ...]) -> ContentHash:
    """Hash canonical semantic tuples under the label of the chain algorithm."""
    from orcapod.hashing.semantic_hashing.semantic_hasher import (
        SemanticAwarePythonHasher,
    )

    return SemanticAwarePythonHasher(hasher_id=label).hash_object(preimage)


class _UncachedIdentityChains(Exception):
    """Suspend a chain computation until its upstream chains are cached."""

    def __init__(self, element: IdentityChainsMixin) -> None:
        super().__init__()
        self.element = element


@final
class IdentityWalk:
    """Walk uncached inputs and connect their caches to their dependents."""

    def __init__(
        self,
        hasher: SemanticHasherProtocol,
        *,
        include_sources: bool,
    ) -> None:
        self.hasher = hasher
        self.include_sources = include_sources
        self._consumer: IdentityChainsMixin | None = None
        self._delegated_chains: dict[
            int, tuple[IdentityChainsMixin, IdentityChains]
        ] = {}

    def depend_on(self, element: IdentityChainsMixin) -> None:
        """Record a dependency for the node whose chains are being evaluated."""
        consumer = self._consumer
        if consumer is not None and consumer is not element:
            element._identity_dependents[id(consumer)] = consumer
            consumer._identity_dependencies[id(element)] = element

    def binding_hash(self, stream: ContentIdentifiableProtocol) -> ContentHash | None:
        """Resolve the legacy preimage with live slot bindings and a transient cache."""
        from orcapod.core.base import live_content_hashes

        token = _binding_hash_walk.set(self)
        try:
            with live_content_hashes():
                return stream.content_hash()
        except UnboundSourceError:
            return None
        finally:
            _binding_hash_walk.reset(token)

    def visit(self, element: IdentityChainProtocol) -> IdentityChains:
        """Reuse the node's cached chains, recording dependencies through wrappers."""
        if not isinstance(element, IdentityChainsMixin):
            return element._identity_chains(self)  # pyright: ignore[reportPrivateUsage]  # Transparent stream wrapper.

        if self._consumer is not None:
            self.depend_on(element)
            cached = element._cached_identity_chains(self)
            if cached is not None:
                return cached
            if (delegated := self._delegated_chains.get(id(element))) is not None:
                return delegated[1]
            raise _UncachedIdentityChains(element)

        from orcapod.core.streams.base import StreamBase

        if isinstance(element, StreamBase):
            require_current_outputs(element)
        else:
            require_current_outputs(*element._identity_inputs())

        pending = [element]
        active = {id(element)}
        try:
            while True:
                current = pending[-1]
                self._consumer = current
                try:
                    chains = current._identity_chains(self)
                except _UncachedIdentityChains as request:
                    upstream = request.element
                    if id(upstream) in active:
                        raise ValueError(
                            "Cycle in identity chain dependencies"
                        ) from None
                    active.add(id(upstream))
                    pending.append(upstream)
                else:
                    # A materialized view can delegate to its origin without
                    # writing its own persistent memo. Retain it for this walk.
                    if current._cached_identity_chains(self) is None:
                        self._delegated_chains[id(current)] = (current, chains)
                    active.remove(id(pending.pop()))
                    if not pending:
                        return chains
        finally:
            self._consumer = None
            self._delegated_chains.clear()


@dataclass(slots=True)
class _SymmetricInputs:
    """An unordered group of argument positions and nested groups."""

    children: list[InputSymmetry]


InputSymmetry = int | list["InputSymmetry"] | _SymmetricInputs
_ChainEntry = tuple[str, object] | None
_ChainHasher = Callable[[str, _ChainEntry, tuple[ContentHash, ...]], ContentHash]


_GroupValue = TypeVar("_GroupValue")


def _argument_children(group: ArgumentGroup) -> Iterable[ArgumentGroup] | None:
    """Return the immediate children of an argument group."""
    if isinstance(group, SymmetricGroup):
        return group.members
    if isinstance(group, (tuple, frozenset)):
        return group
    return None


def _transform_argument_group(
    group: ArgumentGroup,
    leaf: Callable[[ArgumentGroup], _GroupValue],
    combine: Callable[[ArgumentGroup, list[_GroupValue]], _GroupValue],
) -> _GroupValue:
    """Transform occurrences bottom-up, retaining the order of each group's children."""
    pending: list[tuple[ArgumentGroup, int | None]] = [(group, None)]
    values: list[_GroupValue] = []
    while pending:
        node, start = pending.pop()
        if start is not None:
            value = combine(node, values[start:])
            del values[start:]
            values.append(value)
            continue
        children = _argument_children(node)
        if children is None:
            values.append(leaf(node))
        else:
            pending.append((node, len(values)))
            pending.extend((child, None) for child in reversed(tuple(children)))
    return values[0]


def structural_argument_group(
    inputs: tuple[StreamProtocol, ...], group: ArgumentGroup
) -> ArgumentGroup:
    """Read a symmetry declaration without losing argument occurrences.

    A flat legacy set declares that all inputs commute. Nested declarations
    must express each occurrence explicitly, since a missing nested group
    cannot be reconstructed from the surviving members.
    """
    positions = Counter(map(id, inputs))
    if isinstance(group, frozenset) and all(
        id(member) in positions for member in group
    ):
        return SymmetricGroup(inputs)

    pending = [group]
    occurrences: Counter[int] = Counter()
    while pending:
        node = pending.pop()
        children = _argument_children(node)
        if children is None:
            occurrences[id(node)] += 1
        else:
            pending.extend(children)

    if occurrences != positions:
        raise ValueError("argument_symmetry must describe every argument occurrence")
    return group


def structural_argument_symmetry(
    pod: PodProtocol, inputs: tuple[StreamProtocol, ...]
) -> ArgumentGroup:
    """Read the argument occurrences used by all three identity chains."""
    from orcapod.core.function_pod import _FunctionPodBase
    from orcapod.core.operators.static_output_pod import StaticOutputOperatorPod

    if isinstance(pod, (StaticOutputOperatorPod, _FunctionPodBase)):
        return pod.structural_argument_symmetry(inputs)
    return pod.argument_symmetry(inputs)


def pipeline_argument_group(
    pod: PodProtocol, inputs: tuple[StreamProtocol, ...]
) -> ArgumentGroup:
    """Keep all input occurrences in the structural preimage."""

    def occurrence(group: InputSymmetry) -> ArgumentGroup:
        if isinstance(group, int):
            return inputs[group]
        if isinstance(group, _SymmetricInputs):
            return SymmetricGroup(tuple(map(occurrence, group.children)))
        return tuple(map(occurrence, group))

    return occurrence(
        encode_input_symmetry(inputs, structural_argument_symmetry(pod, inputs))
    )


def encode_input_symmetry(
    inputs: tuple[StreamProtocol, ...], group: ArgumentGroup
) -> InputSymmetry:
    """Encode each argument occurrence as a position in the symmetry tree."""
    group = structural_argument_group(inputs, group)
    remaining: dict[int, deque[int]] = defaultdict(deque)
    for index, stream in enumerate(inputs):
        remaining[id(stream)].append(index)

    def position(node: ArgumentGroup) -> InputSymmetry:
        return remaining[id(node)].popleft()

    def encode(node: ArgumentGroup, children: list[InputSymmetry]) -> InputSymmetry:
        return children if isinstance(node, tuple) else _SymmetricInputs(children)

    return _transform_argument_group(group, position, encode)


def _group_graph_keys(group: InputSymmetry, keys: tuple[str, ...]) -> object:
    """Replace argument positions with graph keys, sorting only symmetric groups."""
    if isinstance(group, int):
        return keys[group]
    if isinstance(group, _SymmetricInputs):
        members = (_group_graph_keys(child, keys) for child in group.children)
        return ("frozenset", tuple(sorted(members, key=repr)))
    return tuple(_group_graph_keys(child, keys) for child in group)


def _has_symmetric_group(group: InputSymmetry) -> bool:
    """Whether pooling needs structural keys anywhere in this grouping."""
    return isinstance(group, _SymmetricInputs) or (
        isinstance(group, list) and any(_has_symmetric_group(child) for child in group)
    )


@dataclass(frozen=True, slots=True)
class _GroupChains:
    """Chains and a structural sort key for an input or a nested symmetry group."""

    structure: Mapping[str, object] | None
    structure_key: str
    sources: ContentHash | None
    names: ContentHash


def _pool_group(
    group: InputSymmetry,
    inputs: tuple[_GroupChains, ...],
    hash_chain: _ChainHasher,
    source_entry: _ChainEntry = None,
    name_entry: _ChainEntry = None,
) -> _GroupChains:
    """Hash children in structural order, with null entries for nested groups."""
    from orcapod.hashing.semantic_hashing.semantic_hasher import canonical_json

    if isinstance(group, int):
        return inputs[group]

    symmetric = isinstance(group, _SymmetricInputs)
    group_children = group.children if isinstance(group, _SymmetricInputs) else group
    children = [_pool_group(child, inputs, hash_chain) for child in group_children]
    if symmetric:
        children.sort(key=lambda child: child.structure_key)
    structure = None
    if (
        symmetric
        or not children
        or any(child.structure is not None for child in children)
    ):
        structure = {
            "__type__": "frozenset" if symmetric else "tuple",
            "items": [child.structure for child in children],
        }

    names: list[ContentHash] = []
    sources: list[ContentHash] = []
    for _, group_members in groupby(children, key=lambda child: child.structure_key):
        members = list(group_members)
        group_names = [child.names for child in members]
        group_sources = [
            child.sources for child in members if child.sources is not None
        ]
        if symmetric and len(members) > 1:
            group_names.sort(key=ContentHash.to_string)
            group_sources.sort(key=ContentHash.to_string)
        names.extend(group_names)
        sources.extend(group_sources)
    return _GroupChains(
        structure,
        canonical_json(structure) if structure is not None else "",
        hash_chain(SOURCE_CHAIN_HASH_LABEL, source_entry, tuple(sources))
        if len(sources) == len(children)
        else None,
        hash_chain(NAME_CHAIN_HASH_LABEL, name_entry, tuple(names)),
    )


class IdentityChainsMixin(ABC):
    """Memoize chains per node and invalidate descendants of a changed slot."""

    # A walk spans arbitrary slots and wrappers, including bindings between jobs.
    # Guard its reverse edges and memo publication with the same lock as binding.
    _identity_lock: ClassVar[AbstractContextManager[object]] = identity_lock

    _compiled_graph_key: str | None = None

    def _legacy_graph_identity(self, *, use_published: bool = True) -> str:
        """Address a legacy node by structure, slot name and declared symmetry."""
        inputs = self._identity_inputs()
        keys = tuple(
            graph_key(stream, use_published=use_published) for stream in inputs
        )
        group = (
            encode_input_symmetry(inputs, self._identity_symmetry(inputs))
            if len(inputs) >= 2
            else list[InputSymmetry](range(len(inputs)))
        )
        return _hash(
            _LEGACY_GRAPH_KEY_LABEL,
            (
                self.pipeline_hash(),
                getattr(self, "name", None),
                _group_graph_keys(group, keys),
            ),
        ).to_string()

    # Defaults cover loaded stubs constructed without __init__.
    _identity_cache: dict[tuple[str, bool, bool], IdentityChains] | None = None
    _identity_name_hashes: dict[tuple[str, tuple[object, ...]], ContentHash] | None = (
        None
    )
    _identity_source_hashes: (
        dict[tuple[str, tuple[object, ...]], ContentHash] | None
    ) = None

    @cached_property
    def _identity_dependents(self) -> WeakValueDictionary[int, IdentityChainsMixin]:
        """Weak inverse edges of the computed identity graph."""
        return WeakValueDictionary()

    @cached_property
    def _identity_dependencies(self) -> WeakValueDictionary[int, IdentityChainsMixin]:
        """Inputs used by the cached chains, including a slot's current binding."""
        return WeakValueDictionary()

    def _invalidate_identity_chains(self, *, names: bool = False) -> None:
        """Invalidate cached chains below this node, keeping name hashes on bind."""
        with self._identity_lock:
            pending: list[IdentityChainsMixin] = [self]
            seen: set[int] = set()
            while pending:
                node = pending.pop()
                key = id(node)
                if key in seen:
                    continue
                seen.add(key)
                node._identity_cache = None
                node._identity_source_hashes = None
                if names:
                    node._identity_name_hashes = None
                pending.extend(node._identity_dependents.values())
                for dependency in list(node._identity_dependencies.values()):
                    _ = dependency._identity_dependents.pop(key, None)
                node._identity_dependencies.clear()

    def _identity_hash(
        self,
        label: str,
        key_parts: tuple[object, ...],
        *,
        preimage: tuple[object, ...] | None = None,
    ) -> ContentHash:
        """Reuse hashes across chain reads and unchanged name inputs."""
        if label in (SOURCE_CHAIN_HASH_LABEL, CONTENT_HASH_LABEL):
            if self._identity_source_hashes is None:
                self._identity_source_hashes = {}
            hashes = self._identity_source_hashes
        else:
            if self._identity_name_hashes is None:
                self._identity_name_hashes = {}
            hashes = self._identity_name_hashes
        key = (label, key_parts)
        cached = hashes.get(key)
        if cached is None:
            cached = hashes[key] = _hash(
                label, key_parts if preimage is None else preimage
            )
        return cached

    def _identity_chain_hash(
        self, label: str, entry: _ChainEntry, children: tuple[ContentHash, ...]
    ) -> ContentHash:
        """Hash the entry and ordered children of a node or symmetry group."""
        return self._identity_hash(
            label, (entry, children), preimage=(entry, list(children))
        )

    def _identity_pipeline_hash(self, hasher: SemanticHasherProtocol) -> ContentHash:
        """Use the legacy structure, evaluated only when a consumer needs it."""
        return self.pipeline_hash(hasher)

    @abstractmethod
    def pipeline_hash(
        self, hasher: SemanticHasherProtocol | None = None
    ) -> ContentHash:
        """Return the existing structure hash."""

    @property
    @abstractmethod
    def _identity_hasher(self) -> SemanticHasherProtocol:
        """Hasher used for the existing pipeline hash."""

    def _identity_inputs(self) -> tuple[StreamProtocol, ...]:
        """Inputs in argument order, including repeated streams."""
        return ()

    def _identity_symmetry(self, inputs: tuple[StreamProtocol, ...]) -> ArgumentGroup:
        """Group inputs according to the producer's argument symmetry."""
        return inputs

    def _identity_node_pipeline_hash(
        self, hasher: SemanticHasherProtocol
    ) -> ContentHash:
        """Return the structure term for a leaf's public node hash."""
        return self._identity_pipeline_hash(hasher)

    def _identity_leaf(
        self, walk: IdentityWalkProtocol
    ) -> tuple[str | None, ContentHash | None] | None:
        """Return a leaf's slot name and binding identity, if this is a leaf."""
        return None

    def _identity_entries(self) -> tuple[_ChainEntry, _ChainEntry]:
        """Return this element's tagged source and name entries, if any."""
        return None, None

    def _cached_identity_chains(
        self, walk: IdentityWalkProtocol
    ) -> IdentityChains | None:
        """Read the memo, allowing a full memo to satisfy a name-only walk."""
        if self._identity_cache is None:
            return None
        hasher_id = walk.hasher.hasher_id
        guarded = reading_identity_chains()
        return self._identity_cache.get(
            (hasher_id, True, guarded)
        ) or self._identity_cache.get((hasher_id, walk.include_sources, guarded))

    def _identity_chains(self, walk: IdentityWalkProtocol) -> IdentityChains:
        """Look up or publish chains for a walk holding the identity lock."""
        cached = self._cached_identity_chains(walk)
        if cached is not None:
            return cached
        chains = self._compute_identity_chains(walk)
        if self._identity_cache is None:
            self._identity_cache = {}
        key = (walk.hasher.hasher_id, walk.include_sources, reading_identity_chains())
        self._identity_cache[key] = chains
        return chains

    def _compute_identity_chains(self, walk: IdentityWalkProtocol) -> IdentityChains:
        """Compute this element's chains from its entries and upstream chains."""
        leaf = self._identity_leaf(walk)
        if leaf is not None:
            name, source = leaf
            return IdentityChains(
                self._identity_pipeline_hash,
                self._identity_chain_hash(
                    SOURCE_CHAIN_HASH_LABEL, ("source", source), ()
                )
                if source is not None
                else None,
                self._identity_chain_hash(NAME_CHAIN_HASH_LABEL, ("slot", name), ()),
                frozenset((name,))
                if walk.include_sources and name is not None and source is None
                else frozenset(),
                self._identity_node_pipeline_hash,
                leaf_source=source,
            )

        inputs = self._identity_inputs()
        source_entry, name_entry = self._identity_entries()
        if (
            name_entry is not None
            and name_entry[0] == "name"
            and isinstance(name_entry[1], str)
            and not name_entry[1]
        ):
            raise ValueError("A node name cannot be empty.")

        def hash_chain(
            label: str, entry: _ChainEntry, children: tuple[ContentHash, ...]
        ) -> ContentHash:
            if entry is None:
                return self._identity_chain_hash(label, entry, children)
            # Extension payloads can be unhashable or compare equal in Python while
            # encoding differently. The node memo caches the result of this walk.
            return _hash(label, (entry, list(children)))

        upstreams = tuple(walk.visit(stream) for stream in inputs)

        # Symmetric groups use structural ordering. Occurrences keep repeats.
        group = (
            encode_input_symmetry(inputs, self._identity_symmetry(inputs))
            if len(inputs) >= 2
            else list[InputSymmetry](range(len(inputs)))
        )
        from orcapod.hashing.semantic_hashing.semantic_hasher import (
            canonical_json,
            nested_hash,
        )

        sort_inputs = _has_symmetric_group(group)
        children: list[_GroupChains] = []
        for upstream in upstreams:
            structure = (
                nested_hash(upstream.pipeline_hash(walk.hasher))
                if sort_inputs
                else None
            )
            children.append(
                _GroupChains(
                    structure,
                    canonical_json(structure) if structure is not None else "",
                    upstream.sources,
                    upstream.names,
                )
            )
        pooled = _pool_group(
            group, tuple(children), hash_chain, source_entry, name_entry
        )
        return IdentityChains(
            self._identity_pipeline_hash,
            pooled.sources,
            pooled.names,
            frozenset(
                name for upstream in upstreams for name in upstream.unbound_slots
            ),
        )

    def source_chain(self) -> ContentHash:
        """Return the source chain.

        Raises:
            UnboundSourceError: If any contributing source slot is unbound.
        """
        with self._identity_lock, _identity_read():
            chains = IdentityWalk(self._identity_hasher, include_sources=True).visit(
                self
            )
            if chains.sources is None:
                names = ", ".join(repr(name) for name in sorted(chains.unbound_slots))
                detail = (
                    f"source slots {names} are unbound"
                    if names
                    else "an upstream source is unbound"
                )
                raise UnboundSourceError(f"Source chain is undefined because {detail}.")
            return chains.sources

    def name_chain(self) -> ContentHash:
        """Return the chain of source-slot names."""
        with self._identity_lock, _identity_read():
            return (
                IdentityWalk(self._identity_hasher, include_sources=False)
                .visit(self)
                .names
            )

    def content_hash(self, hasher: SemanticHasherProtocol | None = None) -> ContentHash:
        """Combine the pipeline hash and the bound source chain.

        Raises:
            UnboundSourceError: If any contributing source slot is unbound.
        """
        with self._identity_lock:
            walk = IdentityWalk(
                self._identity_hasher if hasher is None else hasher,
                include_sources=True,
            )
            chains = walk.visit(self)
            if chains.sources is None:
                names = ", ".join(repr(name) for name in sorted(chains.unbound_slots))
                detail = (
                    f"unbound source slots {names}"
                    if names
                    else "an upstream source is unbound"
                )
                raise UnboundSourceError(f"Content identity is undefined for {detail}.")
            return self._identity_hash(
                CONTENT_HASH_LABEL, (chains.pipeline_hash(walk.hasher), chains.sources)
            )

    def node_hash(self) -> ContentHash:
        """Combine structure and slot names."""
        with _identity_read():
            return self._name_based_hash()

    def _name_based_hash(self) -> ContentHash:
        """Combine structure and names using the current identity read policy."""
        with self._identity_lock:
            walk = IdentityWalk(self._identity_hasher, include_sources=False)
            chains = walk.visit(self)
            structure = chains.node_pipeline_hash or chains.pipeline_hash
            return self._identity_hash(
                NODE_HASH_LABEL, (structure(walk.hasher), chains.names)
            )


def graph_hash(element: IdentityChainProtocol) -> ContentHash:
    """Key a bound element by content and an unbound declaration by name."""
    try:
        return element.content_hash()
    except UnboundSourceError:
        if isinstance(element, IdentityChainsMixin):
            return element._name_based_hash()  # pyright: ignore[reportPrivateUsage]  # Graph building supports live operators.
        return element.node_hash()
