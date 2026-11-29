"""Hash strategy protocols for dependency injection."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Protocol, TypeVar, runtime_checkable

from orcapod.types import ContentHash, PathLike, Schema

if TYPE_CHECKING:
    from orcapod.protocols.core_protocols import StreamProtocol
    import pyarrow as pa


@dataclass(frozen=True, slots=True)
class IdentityChains:
    """The three chains of one element.

    An unbound slot leaves sources absent. Collapsed symmetry invalidates the
    combined hashes. A source leaf also holds its binding digest before chain hashing.
    """

    pipeline_hash: Callable[[SemanticHasherProtocol], ContentHash]
    sources: ContentHash | None
    names: ContentHash
    unbound_slots: frozenset[str] = frozenset()
    node_pipeline_hash: Callable[[SemanticHasherProtocol], ContentHash] | None = None
    collapsed_input_symmetry: bool = False
    leaf_source: ContentHash | None = None


class IdentityWalkProtocol(Protocol):
    """One traversal with a common structural hasher and live slot bindings."""

    hasher: SemanticHasherProtocol
    include_sources: bool
    capture_slots: bool

    def visit(self, element: IdentityChainProtocol) -> IdentityChains:
        """Compute the element's chains or reuse them from this walk."""
        ...

    def capture_slot_name(self, stream: StreamProtocol) -> str:
        """Return the implicit slot name for a captured raw stream."""
        ...

    def binding_hash(self, stream: ContentIdentifiableProtocol) -> ContentHash | None:
        """Read a binding's live content identity, or None for an unbound origin."""
        ...


class IdentityChainProtocol(Protocol):
    """Identity accessors shared by streams, nodes and recorded invocations."""

    def source_chain(self) -> ContentHash:
        """Return the source chain or raise if a contributing slot is unbound."""
        ...

    def name_chain(self) -> ContentHash:
        """Return the chain of source-slot names.

        Raises:
            ValueError: If legacy symmetry needs an unavailable input digest,
                such as for a Join over a cold polling source in step 1.
        """
        ...

    def _chain_content_hash(self) -> ContentHash:
        """Combine structure and sources.

        Raises:
            UnboundSourceError: If any contributing source slot is unbound.
            ValueError: If a commutative group dropped content-equal inputs
                (ITL-1590), such as a Join given the same stream twice.
        """
        ...

    def node_hash(self) -> ContentHash:
        """Combine structure and slot names.

        Raises:
            ValueError: If a commutative group dropped content-equal inputs
                (ITL-1590), which can also occur in an unbound pipeline, or
                legacy symmetry needs an unavailable input digest, such as for
                a Join over a cold polling source in step 1.
        """
        ...

    def _identity_chains(self, walk: IdentityWalkProtocol) -> IdentityChains:
        """Compute the three chains together in an existing walk."""
        ...


@runtime_checkable
class DataContextAwareProtocol(Protocol):
    """Protocol for objects aware of their data context."""

    @property
    def data_context_key(self) -> str:
        """Return the data context key associated with this object."""
        ...


@runtime_checkable
class PipelineElementProtocol(Protocol):
    """Protocol for objects that have a stable identity as an element in a pipeline graph."""

    def pipeline_identity_structure(self) -> Any:
        """Return a structure representing this element's pipeline identity."""
        ...

    def pipeline_hash(self, hasher=None) -> ContentHash:
        """Return the pipeline-level hash of this element."""
        ...


@runtime_checkable
class ContentIdentifiableProtocol(Protocol):
    """Protocol for objects that can express their semantic identity as a plain Python structure."""

    def identity_structure(self) -> Any:
        """Return a structure that represents the semantic identity of this object."""
        ...

    def content_hash(
        self, hasher: "SemanticHasherProtocol | None" = None
    ) -> ContentHash:
        """Returns the content hash."""
        ...


class PythonTypeHandlerProtocol(Protocol):
    """Protocol for type-specific semantic hashers used by ``SemanticAwarePythonHasher``.

    A ``PythonTypeHandlerProtocol`` converts a specific Python type into a
    representative Python structure that ``SemanticHasherProtocol.hash_object()``
    can then hash.  Implementations are registered with a
    ``HandlerRegistryProtocol`` and looked up via MRO-aware resolution.

    Each implementation receives the full ``SemanticHasherProtocol`` so it can
    delegate hashing of sub-values back to the outer hasher without coupling to a
    specific hasher instance.
    """

    def handle(self, obj: Any, hasher: "SemanticHasherProtocol") -> Any:
        """Return a representative Python structure for *obj*.

        The returned value is passed back into
        ``SemanticHasherProtocol.hash_object()`` for final hashing.  Returning
        a ``ContentHash`` short-circuits the process: the caller returns it as-is
        without re-hashing.  This is useful for handlers that compute content-based
        hashes from external data (e.g. file content, Arrow tables).

        Args:
            obj:    The object to hash. Always matches the registered type.
            hasher: The active ``SemanticHasherProtocol``. Use
                    ``hasher.hash_object(sub_value)`` to hash sub-values that
                    require type-specific treatment.

        Returns:
            A representative Python structure (primitive, dict, list, bytes, etc.)
            that will be passed into ``hash_object()`` for final hashing, or a
            ``ContentHash`` to terminate hashing immediately.
        """
        ...


class HandlerRegistryProtocol(Protocol):
    """Protocol for type handler registries used by ``SemanticHasherProtocol``.

    Abstracts over ``PythonTypeHandlerRegistry`` so that ``SemanticHasherProtocol``
    and its consumers do not depend on the concrete registry class.
    """

    def register(self, target_type: type, handler: "PythonTypeHandlerProtocol") -> None:
        """Register a handler for a specific Python type."""
        ...

    def get_handler(self, obj: Any) -> "PythonTypeHandlerProtocol | None":
        """Look up the handler for *obj* using MRO-aware resolution."""
        ...

    def get_handler_for_type(
        self, target_type: type
    ) -> "PythonTypeHandlerProtocol | None":
        """Look up the handler for a type object (rather than an instance)."""
        ...

    def has_handler(self, target_type: type) -> bool:
        """Return True if a handler is registered for *target_type* or any MRO ancestor."""
        ...

    def __len__(self) -> int:
        """Return the number of directly-registered types."""
        ...


class SemanticHasherProtocol(Protocol):
    """Protocol for the semantic content-based hasher."""

    def hash_object(
        self,
        obj: Any,
        resolver: Callable[[Any], ContentHash] | None = None,
    ) -> ContentHash:
        """Hash *obj* based on its semantic content."""
        ...

    @property
    def hasher_id(self) -> str:
        """Returns a unique identifier/name for this hasher instance."""
        ...

    @property
    def type_handler_registry(self) -> HandlerRegistryProtocol:
        """Return the handler registry used by this hasher."""
        ...


@runtime_checkable
class FileContentHasherProtocol(Protocol):
    """Protocol for file-related hashing."""

    @property
    def hash_algorithm(self) -> str:
        """The label of every hash ``hash_file`` returns (its ``ContentHash.method``).

        The label must be ``sha256``, the only file hash algorithm (ITL-1155).
        """
        ...

    def hash_file(self, file_path: PathLike) -> ContentHash: ...


@runtime_checkable
class DirectoryHasherProtocol(Protocol):
    """Protocol for directory tree hashing."""

    @property
    def algorithm(self) -> str:
        """Return the digest algorithm for entries and nodes, which must be SHA-256."""
        ...

    def hash_directory(
        self,
        directory_path: PathLike,
        ignore: "Callable | list[str] | None" = None,
    ) -> ContentHash:
        """Return the directory tree's ``directory_v1`` hash."""
        ...


@runtime_checkable
class ArrowHasherProtocol(Protocol):
    """Protocol for hashing arrow data."""

    @property
    def hasher_id(self) -> str: ...

    def hash_table(self, table: "pa.Table | pa.RecordBatch") -> ContentHash:
        """Hash a table Orcapod built, ignoring column order and struct field order
        (streams, rows), under Orcapod's float rule (-0.0 as 0.0, every NaN as one).
        """
        ...

    def hash_table_strict(self, table: "pa.Table | pa.RecordBatch") -> ContentHash:
        """Hash a pyarrow table given as a value: as ``hash_table``, every bit counting."""
        ...

    def hash_table_ordered(
        self, table: "pa.Table | pa.RecordBatch", *, struct_field_order: bool = True
    ) -> ContentHash:
        """Hash a table as a value: column order is part of it, and struct field order
        too unless ``struct_field_order`` is false. Every bit counts.
        """
        ...

    def hash_schema(self, schema: "pa.Schema") -> ContentHash:
        """Hash a schema: the hash of every schema that enters an identity (ITL-640)."""
        ...


K = TypeVar("K")
V = TypeVar("V")


class CacherProtocol(Protocol[K, V]):
    """Generic get/put caching protocol.

    A two-method protocol for caches keyed and valued by arbitrary types.
    Use typed specializations (e.g. ``CacherProtocol[FileHashKey, ContentHash]``)
    to constrain implementations.

    Type Parameters:
        K: The cache key type.
        V: The cached value type.
    """

    def get(self, key: K) -> V | None:
        """Return the cached value for ``key``, or ``None`` on miss."""
        ...

    def put(self, key: K, value: V) -> None:
        """Store ``value`` under ``key``."""
        ...


class StringCacherProtocol(Protocol):
    """Protocol for caching string key value pairs."""

    def get_cached(self, cache_key: str) -> str | None: ...
    def set_cached(self, cache_key: str, value: str) -> None: ...
    def clear_cache(self) -> None: ...


class FunctionInfoExtractorProtocol(Protocol):
    """Protocol for extracting function information."""

    def extract_function_info(
        self,
        func: Callable[..., Any],
        function_name: str | None = None,
        input_typespec: Schema | None = None,
        output_typespec: Schema | None = None,
        exclude_function_signature: bool = False,
        exclude_function_body: bool = False,
    ) -> dict[str, Any]:
        """Describe a function as a structure the semantic hasher can hash.

        An extractor that reports parameters returns them under ``"parameters"``
        as a list of entries, one per parameter. An entry's ``"default"`` that is a
        ``ParameterDefault`` is replaced by ``FunctionHandler`` with the semantic
        hasher's hash of the default value; the extractor itself has no hasher.

        Args:
            func: The function to describe.
            function_name: Name to use in place of the function's own name.
            input_typespec: Input schema of the function, when known.
            output_typespec: Output schema of the function, when known.
            exclude_function_signature: Whether to leave the signature out.
            exclude_function_body: Whether to leave the body out.

        Returns:
            The function's description.
        """
        ...


class SemanticTypeHasherProtocol(Protocol):
    """Abstract base class for semantic type-specific hashers."""

    @property
    def hasher_id(self) -> str:
        """Unique identifier for this semantic type hasher."""
        ...

    def hash_column(self, column: "pa.Array") -> "pa.Array":
        """Hash a column with this semantic type and return the hash bytes as an array."""
        ...

    def set_cacher(self, cacher: StringCacherProtocol) -> None:
        """Add a string cacher for caching hash values."""
        ...
