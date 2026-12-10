from __future__ import annotations

import asyncio
import itertools
import dataclasses
import logging
from abc import abstractmethod
from collections.abc import (
    Awaitable,
    Callable,
    Collection,
    Iterable,
    Iterator,
    Sequence,
)
from contextlib import AbstractContextManager, contextmanager, nullcontext
from contextvars import ContextVar
from functools import update_wrapper, wraps
from typing import TYPE_CHECKING, Any, Literal, Protocol, cast

import pyarrow as pa

from orcapod import contexts
from orcapod.channels import ReadableChannel, WritableChannel
from orcapod.config import OrcapodConfig
import orcapod.core.row_ids as row_ids
from orcapod.core.base import TraceableBase
from orcapod.core.data_function import CachedDataFunction, PythonDataFunction
from orcapod.core.datagrams import Data
from orcapod.core.data_tags import (
    materialization_diagnostic_off,
    data_tag_names,
    stream_data_tags,
)
from orcapod.core.output_bindings import (
    OutputBindings,
    bindings_changed,
    capture_output_bindings,
    require_current_bindings,
    require_current_outputs,
)
from orcapod.core.data_function_proxy import DataFunctionProxy
from orcapod.core.pod_result_databases import (
    result_cache_owners,
    result_databases_of_pods,
)
from orcapod.core.provisional_pods import CONTEXT_FUNCTION_POD, warn_provisional_pod
from orcapod.core.streams.base import (
    ZERO_ROW_INPUT_COLUMNS,
    StreamBase,
    check_head_size,
    schema_requires_io,
    typed_zero_row_input,
)
from orcapod.core.streams.view import (
    SCHEMA_NEEDS_POLL_NOTE,
    STALE_NOTE,
    ViewStatus,
    StreamView,
)
from orcapod.core.tracker import DEFAULT_TRACKER_MANAGER
from orcapod.errors import (
    InconsistentSourceError,
    InputValidationError,
    OrcapodDatabaseError,
    TypeIdentityError,
)
from orcapod.utils.database_errors import keep_run_error, note_callback_failure
from orcapod.protocols.core_protocols import (
    ArgumentGroup,
    FunctionPodProtocol,
    DataFunctionExecutorProtocol,
    DataFunctionProtocol,
    DataProtocol,
    PodProtocol,
    StreamProtocol,
    TagProtocol,
    TrackerManagerProtocol,
)
from orcapod.protocols.database_protocols import ArrowDatabaseProtocol
from orcapod.protocols.observability_protocols import DataExecutionLoggerProtocol
from orcapod.semantic_types import infer_python_schema_from_pylist_data
from orcapod.system_constants import constants
from orcapod.types import (
    ColumnConfig,
    PipelineConfig,
    PodConfig,
    Schema,
    resolve_concurrency,
)
from orcapod.utils import arrow_utils, schema_utils
from orcapod.utils.provisional import note_provisional_use

from datetime import datetime, timezone

from orcapod.hooks import (
    HookConfig,
    InvocationStatus,
    PodContext,
    PostRunHook,
    PostRunPayload,
    RunStats,
)

from orcapod.semantic_types._schema_conversion import struct_dicts_for_rows

logger = logging.getLogger(__name__)

if TYPE_CHECKING:
    from orcapod.protocols.observability_protocols import ExecutionObserverProtocol


class AsyncRowInvoker(Protocol):
    """Call a pod for one row of a streaming async execution."""

    def __call__(
        self,
        tag: TagProtocol,
        data: DataProtocol,
        *,
        logger: DataExecutionLoggerProtocol | None,
        run_id: str | None,
    ) -> Awaitable[tuple[TagProtocol, DataProtocol | None]]: ...


def _executor_supports_concurrent(
    data_function: DataFunctionProtocol,
) -> bool:
    """Return True if the data function's executor supports concurrent execution."""
    executor = data_function.executor
    return executor is not None and executor.supports_concurrent_execution


_dispatched_row_override: ContextVar[_FunctionPodBase | None] = ContextVar(
    "dispatched_row_override", default=None
)


def require_ephemeral_allowed(
    pod: object, ctx_arg_name: str | None, ephemeral: bool
) -> None:
    """Refuse an ephemeral step that something would keep beyond the session.

    Two kinds of function pod cannot be ephemeral (ITL-2184):

    - one whose function takes the invocation context: its stored results key the
      actions it delivered, so held for one session only, a later session would
      deliver them again;
    - one that declares its own result database (``@function_pod(result_database=...)``
      or ``pod_cache_database=...``): that database would store the step's results,
      while ephemeral means nothing of them persists (developer decision
      ITL-2184-FUNCTION-DB, December 10, 2026).

    Args:
        pod: The function pod of the step.
        ctx_arg_name: The pod's invocation-context parameter, or ``None``.
        ephemeral: The step's ``ephemeral`` flag.

    Raises:
        ValueError: If *ephemeral* is true and the pod is of either kind.
    """
    if not ephemeral:
        return
    if ctx_arg_name is not None:
        raise ValueError(
            f"A function pod that takes the invocation context ({ctx_arg_name!r}) "
            "cannot be ephemeral: its stored results record the actions it "
            "delivered, which a later session would deliver again."
        )
    if any(database is not None for database in result_databases_of_pods(pod)):
        raise ValueError(
            "A function pod that declares its own result database (result_database= "
            "or pod_cache_database=) cannot be ephemeral: ephemeral means nothing of "
            "the step's results persists, and that database would store them. Drop "
            "ephemeral=True, or build the function pod without its result database."
        )
    # A proxy bound later must not bring a database in either.
    for owner in result_cache_owners(pod):
        if isinstance(owner, DataFunctionProxy):
            owner.mark_used_in_ephemeral_step()


def require_ephemeral_recorded(
    tracker_manager: TrackerManagerProtocol, ephemeral: bool
) -> None:
    """Refuse ``ephemeral=True`` on a step no job or pipeline records (ITL-2184).

    A pod applied to a stream directly keeps nothing, so the flag would mean
    nothing: it is refused rather than ignored.

    Args:
        tracker_manager: The pod's tracker manager.
        ephemeral: The step's ``ephemeral`` flag.

    Raises:
        ValueError: If *ephemeral* is true and no active tracker records pipeline
            steps (no job or pipeline is recording).
    """
    if ephemeral and not any(
        tracker.records_pipeline_steps()
        for tracker in tracker_manager.get_active_trackers()
    ):
        raise ValueError(
            "ephemeral=True applies to a step recorded in a job or pipeline (inside "
            "'with job:' or 'with pipeline:'). A pod applied to a stream directly, "
            "or seen only by a tracker that records no pipeline steps, keeps "
            "nothing, so there is nothing to make ephemeral."
        )


class _FunctionPodBase(TraceableBase):
    """Base pod that applies a data function to each input data."""

    def __init__(
        self,
        data_function: DataFunctionProtocol,
        tracker_manager: TrackerManagerProtocol | None = None,
        label: str | None = None,
        data_context: str | contexts.DataContext | None = None,
        config: OrcapodConfig | None = None,
        ctx_arg_name: str | None = None,
    ) -> None:
        output_schema = data_function.output_data_schema
        schema_utils.require_names_not_system(output_schema.keys())

        super().__init__(
            label=label,
            data_context=data_context,
            config=config,
        )
        self.tracker_manager = tracker_manager or DEFAULT_TRACKER_MANAGER
        self._data_function = data_function
        self._post_run_hooks: list[PostRunHook] = []
        # ctx-injection support: ctx_arg_name is excluded from the pod's
        # exposed input schema and auto-injected per row at process_data time.
        if (
            ctx_arg_name is not None
            and ctx_arg_name not in data_function.input_data_schema
        ):
            raise ValueError(
                f"ctx_arg_name={ctx_arg_name!r} is not a parameter of the data function "
                f"(schema keys: {list(data_function.input_data_schema.keys())})"
            )
        self._ctx_arg_name: str | None = ctx_arg_name
        # Register types for schema validation, excluding ctx (not a data column).
        self.data_context.type_converter.ensure_types_registered_for_schemas(
            self.input_data_schema,
            output_schema,
        )
        if self._ctx_arg_name is not None:
            warn_provisional_pod(CONTEXT_FUNCTION_POD)

    def computed_label(self) -> str | None:
        """Use the data function's canonical name as the default label."""
        return self._data_function.canonical_function_name

    @property
    def canonical_function_name(self) -> str:
        """Canonical function name from the underlying data function."""
        return self._data_function.canonical_function_name

    @property
    def ctx_arg_name(self) -> str | None:
        """Parameter name auto-injected with ``InvocationContext``, or ``None``."""
        return self._ctx_arg_name

    @property
    def input_data_schema(self) -> "Schema":
        """Input schema as exposed to callers of this pod.

        When ``ctx_arg_name`` is set, the corresponding parameter is excluded
        from the schema — it is auto-provided by the pod and is not a data
        column that upstream streams need to supply.
        """
        schema = self._data_function.input_data_schema
        if self._ctx_arg_name is None or self._ctx_arg_name not in schema:
            return schema
        from orcapod.types import Schema

        items = {k: v for k, v in schema.items() if k != self._ctx_arg_name}
        opt = schema.optional_fields - {self._ctx_arg_name}
        return Schema(items, optional_fields=opt)

    @property
    def data_function(self) -> DataFunctionProtocol:
        return self._data_function

    @property
    def executor(self) -> DataFunctionExecutorProtocol | None:
        """The executor set on the underlying data function, or ``None``."""
        return self._data_function.executor

    @executor.setter
    def executor(self, executor: DataFunctionExecutorProtocol | None) -> None:
        """Set or clear the executor on the underlying data function."""
        self._data_function.executor = executor

    @property
    def pod_config(self) -> PodConfig:
        """Per-pod executor configuration. Defaults to no concurrency limits."""
        return PodConfig()

    def identity_structure(self) -> Any:
        if self._ctx_arg_name is not None:
            note_provisional_use(CONTEXT_FUNCTION_POD)
            return (self.data_function, self._ctx_arg_name)
        return self.data_function

    def pipeline_identity_structure(self) -> Any:
        """Include the parameter that receives the invocation context, when set."""
        if self._ctx_arg_name is not None:
            note_provisional_use(CONTEXT_FUNCTION_POD)
            return (self.data_function, self._ctx_arg_name)
        return self.data_function

    def _build_invocation_context(
        self,
        tag: TagProtocol,
        data: DataProtocol,
        *,
        run_id: str | None = None,
    ) -> Any:
        """Build a per-row ``InvocationContext`` for ctx-aware pods.

        The record-level component is the row's entry id (``row_ids.entry_id``:
        its tags, system tags and input data hash), the id a side-effect pod keys
        its deliveries by. The row's source-info tokens are no part of it, so a
        row that arrives again with other tokens has the same invocation hash
        (ITL-1471). ``NODE_CONTENT_HASH_COL`` is intentionally excluded — it is
        redundant, fully determined by the table path (``pipeline_hash()``) plus
        system tags.

        Args:
            tag: The input tag for this row.
            data: The input data for this row.
            run_id: Pipeline run identifier, or ``None`` in standalone mode.

        Returns:
            An ``InvocationContext`` instance.
        """
        from orcapod.invocation import InvocationContext, InvocationHashConfig

        entry_id = row_ids.entry_id(self.data_context.arrow_hasher, tag, data)

        return InvocationContext(
            pod_name=self.label,
            pipeline_run_id=run_id,
            _pipeline_hash_ch=self.pipeline_hash(),
            _entry_id_hash_ch=entry_id,
            _hash_config=InvocationHashConfig(),
            _track_completion=True,
        )

    @property
    def uri(self) -> tuple[str, ...]:
        """Canonical URI, prefixed with ``"side_effect_function"`` when ctx is set."""
        base = self.data_function.uri
        if self._ctx_arg_name is not None:
            return ("side_effect_function",) + base
        return base

    def multi_stream_handler(self) -> PodProtocol:
        from orcapod.core.operators import Join

        return Join()

    def validate_inputs(self, *streams: StreamProtocol) -> None:
        """Validate input streams, raising exceptions if invalid.

        Args:
            *streams: Input streams to validate.

        Raises:
            ValueError: If inputs are incompatible with the data function schema.
        """
        input_stream = self.handle_input_streams(*streams)
        self._validate_input(*input_stream.output_schema())

    def _validate_input(self, tag_schema: Schema, data_schema: Schema) -> None:
        """Validate a (joined) input's schemas against the function.

        Its data must fit the function's parameters (``_validate_input_schema``) and no
        output key may be one of its tags (``_validate_output_keys``). When the data
        does not fit and the input has data-tags the function does not read,
        the error says so and names the ways out: this is the exact form, which hands
        every data column to the function (ITL-1022).

        Args:
            tag_schema: The input's tag schema.
            data_schema: The input's data schema.

        Raises:
            ValueError: If the data does not fit the function's parameters.
            InputValidationError: If an output key of the function is a tag name.
        """
        try:
            self._validate_input_schema(data_schema)
        except ValueError as error:
            parameters = self.input_data_schema
            unread = [
                name
                for name in data_tag_names(tag_schema, data_schema)
                if name not in parameters
            ]
            if not unread:
                raise
            # Name only the ways out that can work for this input. Only a plain
            # ``FunctionPod``'s call lets data-tags fall through (``__call__``),
            # whatever the other columns. A wrapper pod's call drops their data
            # columns, and keeping them plain removes them: either leaves the
            # function a column to read only when a parameter column remains.
            has_parameter_column = any(name in parameters for name in data_schema)
            remedies: list[str] = []
            if isinstance(self, FunctionPod):
                remedies.append(
                    "call the pod as pod(stream) to let them pass through as data-tags"
                )
            elif has_parameter_column:
                remedies.append(
                    "call the pod as pod(stream), which keeps them as plain tags"
                )
            if has_parameter_column:
                remedies.append(
                    f"add {unread} to the tag_only_columns of the source that "
                    "declares them (tag_only_columns=True keeps every tag plain)"
                )
            way_out = (
                ", or ".join(remedies)
                if remedies
                else "no data column of the input is a parameter of the function, "
                "so neither calling the pod nor keeping them plain leaves it one"
            )
            raise ValueError(
                f"{error}. {unread} are data-tags of the input (each a tag "
                "and a data column of one name) that the function does not read, and "
                "the exact form, pod.process(stream) or pod(stream, strict_columns=True), "
                f"hands every data column to the function: {way_out}"
            ) from error
        self._validate_output_keys(tag_schema.keys())

    def _validate_output_keys(self, tag_names: Collection[str]) -> None:
        """Reject an output key that is also a tag column of the input.

        Args:
            tag_names: The tag column names of the pod's (joined) input.

        Raises:
            InputValidationError: If an output key of the function is a tag name.
        """
        schema_utils.require_output_keys_not_tags(
            tag_names, self.data_function.output_data_schema.keys()
        )

    def _validate_input_schema(self, input_schema: Schema) -> None:
        expected_data_schema = self.input_data_schema
        # When expected_data_schema contains a union type (e.g. str | Path),
        # check_schema_compatibility uses beartype.door.is_subhint which accepts
        # any concrete branch: is_subhint(str, str | Path) → True,
        # is_subhint(int, str | Path) → False.
        reason = schema_utils.schema_incompatibility(input_schema, expected_data_schema)
        if reason is not None:
            # TODO: use custom exception type for better error handling
            raise ValueError(
                f"Incoming data schema {input_schema} is not compatible with "
                f"expected input schema {expected_data_schema}: {reason}"
            )

    def process_data(
        self,
        tag: TagProtocol,
        data: DataProtocol,
        *,
        logger: DataExecutionLoggerProtocol | None = None,
        run_id: str | None = None,
    ) -> tuple[TagProtocol, DataProtocol | None]:
        """Process one row, sharing the invocation when a dispatched override delegates."""
        with self._row_writes():
            return self._process_data(tag, data, logger=logger, run_id=run_id)

    def _process_data(
        self,
        tag: TagProtocol,
        data: DataProtocol,
        *,
        logger: DataExecutionLoggerProtocol | None = None,
        run_id: str | None = None,
    ) -> tuple[TagProtocol, DataProtocol | None]:
        """Process a single data using the pod's data function.

        When ``ctx_arg_name`` is set, builds a per-row ``InvocationContext``
        and injects it as an extra kwarg to the original function.

        Args:
            tag: The tag associated with the data.
            data: The input data to process.
            logger: Optional ``DataExecutionLoggerProtocol`` for I/O capture.
            run_id: Pipeline run identifier forwarded to ``InvocationContext``.
                Only used when ``ctx_arg_name`` is set.

        Returns:
            A ``(tag, output_data)`` tuple; ``output_data`` is ``None`` if
            the function filters the data out.

        Raises:
            InputValidationError: If a returned data column uses a reserved name.
        """
        extra: dict[str, Any] = {}
        if self._ctx_arg_name is not None:
            extra[self._ctx_arg_name] = self._build_invocation_context(
                tag, data, run_id=run_id
            )
        output = self.data_function.call(data, logger=logger, **extra)
        if output is not None:
            schema_utils.require_names_not_system(output.keys())
        return tag, output

    async def async_process_data(
        self,
        tag: TagProtocol,
        data: DataProtocol,
        *,
        logger: DataExecutionLoggerProtocol | None = None,
        run_id: str | None = None,
    ) -> tuple[TagProtocol, DataProtocol | None]:
        """Process one async row, sharing a dispatched override's invocation."""
        with self._row_writes():
            return await self._async_process_data(
                tag, data, logger=logger, run_id=run_id
            )

    def _standalone_writes(self) -> AbstractContextManager[None]:
        """Give this standalone execution its own writable dataset scopes."""
        from orcapod.databases.spiraldb_keyed.write_scope import database_writes

        return database_writes(result_databases_of_pods(self))

    @contextmanager
    def _row_writes(self) -> Iterator[None]:
        """Reuse the engine's scope for a call through the dispatched override."""
        delegated = _dispatched_row_override.get()
        if delegated is None:
            with self._standalone_writes():
                yield
            return
        # Consume the delegation before running user code. A direct call from
        # that code starts its own execution, including on this same pod.
        token = _dispatched_row_override.set(None)
        try:
            with nullcontext() if delegated is self else self._standalone_writes():
                yield
        finally:
            _dispatched_row_override.reset(token)

    @property
    def _row_processor(
        self,
    ) -> Callable[..., tuple[TagProtocol, DataProtocol | None]]:
        """Use a custom row processor when the pod overrides the public method."""
        process = self.process_data
        if getattr(process, "__func__", None) is _FunctionPodBase.process_data:
            return self._process_data

        def invoke(
            tag: TagProtocol,
            data: DataProtocol,
            *,
            logger: DataExecutionLoggerProtocol | None = None,
            run_id: str | None = None,
        ) -> tuple[TagProtocol, DataProtocol | None]:
            token = _dispatched_row_override.set(self)
            try:
                return process(tag, data, logger=logger, run_id=run_id)
            finally:
                _dispatched_row_override.reset(token)

        return invoke

    @property
    def _async_row_processor(self) -> AsyncRowInvoker:
        """Use a custom async row processor when the pod overrides the public method."""
        process = self.async_process_data
        if getattr(process, "__func__", None) is _FunctionPodBase.async_process_data:
            return self._async_process_data

        async def invoke(
            tag: TagProtocol,
            data: DataProtocol,
            *,
            logger: DataExecutionLoggerProtocol | None = None,
            run_id: str | None = None,
        ) -> tuple[TagProtocol, DataProtocol | None]:
            token = _dispatched_row_override.set(self)
            try:
                return await process(tag, data, logger=logger, run_id=run_id)
            finally:
                _dispatched_row_override.reset(token)

        return invoke

    async def _async_process_data(
        self,
        tag: TagProtocol,
        data: DataProtocol,
        *,
        logger: DataExecutionLoggerProtocol | None = None,
        run_id: str | None = None,
    ) -> tuple[TagProtocol, DataProtocol | None]:
        """Async counterpart of ``process_data``.

        When ``ctx_arg_name`` is set, builds a per-row ``InvocationContext``
        and injects it as an extra kwarg to the original function.

        Args:
            tag: The tag associated with the data.
            data: The input data to process.
            logger: Optional ``DataExecutionLoggerProtocol`` for I/O capture.
            run_id: Pipeline run identifier forwarded to ``InvocationContext``.
                Only used when ``ctx_arg_name`` is set.

        Returns:
            A ``(tag, output_data)`` tuple; ``output_data`` is ``None`` if
            the function filters the data out.

        Raises:
            InputValidationError: If a returned data column uses a reserved name.
        """
        extra: dict[str, Any] = {}
        if self._ctx_arg_name is not None:
            extra[self._ctx_arg_name] = self._build_invocation_context(
                tag, data, run_id=run_id
            )
        output = await self.data_function.async_call(data, logger=logger, **extra)
        if output is not None:
            schema_utils.require_names_not_system(output.keys())
        return tag, output

    def add_post_run_hook(self, hook: PostRunHook) -> None:
        """Register a post-run hook on this pod.

        Hooks fire after every invocation (computed, cache hit, or error), in
        registration order, before the result is emitted downstream.

        A plain callable defaults to fail-loud (exceptions propagate, stopping
        the pod run). Wrap in ``HookConfig(fn=..., on_error="log")`` to log and
        continue on hook failure.

        Args:
            hook: A callable ``(PostRunPayload) -> None``, or a ``HookConfig``
                wrapping such a callable with explicit error handling.
        """
        self._post_run_hooks.append(hook)

    def _fire_post_run_hooks(self, payload: PostRunPayload) -> None:
        """Fire all registered hooks with payload in registration order.

        When the invocation failed with a ``OrcapodDatabaseError`` or a ``TypeIdentityError``
        (both fail the run under every error policy), a fail-loud hook that
        raises does not replace it: its failure is logged and noted on the database
        error, the remaining hooks are skipped as for any fail-loud failure, and the
        caller re-raises the database error.

        Args:
            payload: The post-run payload to pass to each hook.
        """
        error = payload.stats.error
        database_error = (
            error
            if isinstance(error, (OrcapodDatabaseError, TypeIdentityError))
            else None
        )
        for hook in self._post_run_hooks:
            fn = hook.fn if isinstance(hook, HookConfig) else hook
            on_error = hook.on_error if isinstance(hook, HookConfig) else "raise"
            try:
                fn(payload)
            except Exception as exc:
                if on_error == "raise":
                    if database_error is not None:
                        note_callback_failure(
                            database_error, f"Post-run hook {fn!r}", exc
                        )
                        return
                    raise
                logger.warning(
                    "Post-run hook %r raised and was suppressed: %s",
                    fn,
                    exc,
                    exc_info=True,
                )

    def _build_post_run_payload(
        self,
        tag: TagProtocol,
        data: DataProtocol,
        output_data: DataProtocol | None,
        started_at: datetime,
        finished_at: datetime,
        status: InvocationStatus,
        exc: Exception | None,
        run_id: str | None = None,
    ) -> PostRunPayload:
        """Build a ``PostRunPayload`` from invocation results.

        Args:
            tag: The input tag.
            data: The input data.
            output_data: The output data, or ``None`` if filtered or errored.
            started_at: UTC timestamp when the invocation started.
            finished_at: UTC timestamp when compute-or-lookup completed.
            status: Invocation status (``COMPUTED``, ``HIT``, or ``ERROR``).
            exc: The exception raised, if ``status == ERROR``; ``None`` otherwise.
            run_id: Pipeline run identifier, or ``None`` in standalone mode.
                Forwarded to ``InvocationContext.pipeline_run_id``.

        Returns:
            A ``PostRunPayload`` ready to pass to registered hooks.
        """
        result_id = str(output_data.datagram_uuid) if output_data is not None else None
        invocation_context = self._build_invocation_context(tag, data, run_id=run_id)
        return PostRunPayload(
            result_id=result_id,
            tag=tag,
            input=data,
            output=output_data,
            stats=RunStats(
                duration_ms=(finished_at - started_at).total_seconds() * 1000,
                status=status,
                started_at=started_at,
                finished_at=finished_at,
                error=exc,
            ),
            pod=PodContext(
                label=self.label,
                pod_hash=self.content_hash().to_string(),
            ),
            invocation_context=invocation_context,
        )

    def _invoke_with_hooks(
        self,
        tag: TagProtocol,
        data: DataProtocol,
        *,
        logger: DataExecutionLoggerProtocol | None = None,
        run_id: str | None = None,
    ) -> tuple[TagProtocol, DataProtocol | None]:
        """Call ``process_data``, time it, and fire post-run hooks.

        When ``_post_run_hooks`` is empty, delegates directly to
        ``process_data`` with zero overhead. Override in subclasses (e.g.
        ``CachedFunctionPod``) to supply a different ``InvocationStatus``.

        Args:
            tag: The tag associated with the data.
            data: The input data to process.
            logger: Optional data execution logger forwarded to ``process_data``.
            run_id: Pipeline run identifier forwarded to ``process_data`` and
                ``PostRunPayload.invocation_context``.

        Returns:
            A ``(tag, output_data)`` tuple.
        """
        if not self._post_run_hooks:
            return self._row_processor(tag, data, logger=logger, run_id=run_id)

        started_at = datetime.now(timezone.utc)
        out_tag = tag
        output_data: DataProtocol | None = None

        try:
            out_tag, output_data = self._row_processor(
                tag, data, logger=logger, run_id=run_id
            )
        except Exception as exc:
            finished_at = datetime.now(timezone.utc)
            self._fire_post_run_hooks(
                self._build_post_run_payload(
                    tag,
                    data,
                    None,
                    started_at,
                    finished_at,
                    InvocationStatus.ERROR,
                    exc,
                    run_id=run_id,
                )
            )
            raise  # bare raise — preserves the original traceback exactly

        finished_at = datetime.now(timezone.utc)
        self._fire_post_run_hooks(
            self._build_post_run_payload(
                tag,
                data,
                output_data,
                started_at,
                finished_at,
                InvocationStatus.COMPUTED,
                None,
                run_id=run_id,
            )
        )
        return out_tag, output_data

    async def _async_invoke_with_hooks(
        self,
        tag: TagProtocol,
        data: DataProtocol,
        *,
        logger: DataExecutionLoggerProtocol | None = None,
        run_id: str | None = None,
    ) -> tuple[TagProtocol, DataProtocol | None]:
        """Async counterpart of ``_invoke_with_hooks``.

        When ``_post_run_hooks`` is empty, delegates directly to
        ``async_process_data`` with zero overhead.

        Args:
            tag: The tag associated with the data.
            data: The input data to process.
            logger: Optional data execution logger forwarded to
                ``async_process_data``.
            run_id: Pipeline run identifier forwarded to ``async_process_data``
                and ``PostRunPayload.invocation_context``.

        Returns:
            A ``(tag, output_data)`` tuple.
        """
        if not self._post_run_hooks:
            return await self._async_row_processor(
                tag, data, logger=logger, run_id=run_id
            )

        started_at = datetime.now(timezone.utc)
        out_tag = tag
        output_data: DataProtocol | None = None

        try:
            out_tag, output_data = await self._async_row_processor(
                tag, data, logger=logger, run_id=run_id
            )
        except Exception as exc:
            finished_at = datetime.now(timezone.utc)
            self._fire_post_run_hooks(
                self._build_post_run_payload(
                    tag,
                    data,
                    None,
                    started_at,
                    finished_at,
                    InvocationStatus.ERROR,
                    exc,
                    run_id=run_id,
                )
            )
            raise  # bare raise — preserves the original traceback exactly

        finished_at = datetime.now(timezone.utc)
        self._fire_post_run_hooks(
            self._build_post_run_payload(
                tag,
                data,
                output_data,
                started_at,
                finished_at,
                InvocationStatus.COMPUTED,
                None,
                run_id=run_id,
            )
        )
        return out_tag, output_data

    def handle_input_streams(self, *streams: StreamProtocol) -> StreamProtocol:
        """Handle multiple input streams by joining them if necessary.

        Args:
            *streams: Input streams to handle.
        """
        # handle multiple input streams
        require_current_outputs(*streams)
        if len(streams) == 0:
            raise ValueError("At least one input stream is required")
        elif len(streams) > 1:
            # TODO: simplify the multi-stream handling logic
            multi_stream_handler = self.multi_stream_handler()
            joined_stream = multi_stream_handler.process(*streams)
            return joined_stream
        return streams[0]

    def _async_row_invoker(self) -> AsyncRowInvoker:
        """Create the per-row invoker for one streaming async execution."""
        return self._async_invoke_with_hooks

    async def async_execute(
        self,
        inputs: Sequence[ReadableChannel[tuple[TagProtocol, DataProtocol]]],
        output: WritableChannel[tuple[TagProtocol, DataProtocol]],
        pipeline_config: PipelineConfig | None = None,
        *,
        observer: ExecutionObserverProtocol | None = None,
        error_policy: Literal["continue", "fail_fast"] = "continue",
        run_id: str | None = None,
    ) -> None:
        """Streaming async execution with per-data concurrency control.

        Each input (tag, data) is dispatched as an independent async task.
        A semaphore limits in-flight tasks unless the effective limit is ``None``.
        Observer hooks fire per item: ``on_data_start`` before processing,
        ``on_data_end(cached=False)`` on success, ``on_data_crash`` on error.

        Args:
            inputs: Single-element sequence containing the input channel.
            output: Writable channel for output (tag, data) pairs.
            pipeline_config: Optional pipeline-level concurrency config.
            observer: Optional observer for per-item lifecycle hooks.
            error_policy: What a row whose function raised does, as for a node's
                ``execute``: ``"continue"`` skips the row; ``"fail_fast"`` raises its
                exception, which cancels the rows still in flight. Rows run
                concurrently, so the row raised is the first to fail, which is the
                first in input order only with one row at a time.
            run_id: Pipeline run identifier forwarded to per-row processing.

        Raises:
            Exception: Under ``"fail_fast"``, the exception of the first row whose
                function raised, inside the ``ExceptionGroup`` of the pod's task group.
            OrcapodDatabaseError: A failed database read or write, whatever ``error_policy`` is.
        """
        await self._async_execute(
            inputs,
            output,
            pipeline_config,
            observer=observer,
            error_policy=error_policy,
            run_id=run_id,
            standalone=True,
        )

    async def _async_execute(
        self,
        inputs: Sequence[ReadableChannel[tuple[TagProtocol, DataProtocol]]],
        output: WritableChannel[tuple[TagProtocol, DataProtocol]],
        pipeline_config: PipelineConfig | None = None,
        *,
        observer: ExecutionObserverProtocol | None = None,
        error_policy: Literal["continue", "fail_fast"] = "continue",
        run_id: str | None = None,
        standalone: bool = False,
    ) -> None:
        """Stream rows in a new execution or as work delegated by a job node."""
        from orcapod.databases.spiraldb_keyed.write_scope import invocation_writes
        from orcapod.pipeline.observer import NoOpObserver

        try:
            pipeline_config = pipeline_config or PipelineConfig()
            max_concurrency = resolve_concurrency(self.pod_config, pipeline_config)
            obs = observer if observer is not None else NoOpObserver()
            pod_label = self.label
            invoke = self._async_row_invoker()

            sem = (
                asyncio.Semaphore(max_concurrency)
                if max_concurrency is not None
                else None
            )

            async def process_one(tag: TagProtocol, data: DataProtocol) -> None:
                obs.on_data_start(pod_label, tag, data)
                pkt_logger = obs.create_data_logger(tag, data)
                try:
                    out_tag, result_data = await invoke(
                        tag, data, logger=pkt_logger, run_id=run_id
                    )
                except OrcapodDatabaseError as exc:
                    # A failed database read or write fails the run; only rows whose
                    # function raised are skipped.
                    exc.add_context(tag=tag.as_dict())
                    with keep_run_error(exc, "Observer on_data_crash"):
                        obs.on_data_crash(pod_label, tag, data, exc)
                    raise
                except TypeIdentityError as exc:
                    # A stored row that cannot be decoded as its class is never
                    # skipped as a row failure (ITL-881).
                    with keep_run_error(exc, "Observer on_data_crash"):
                        obs.on_data_crash(pod_label, tag, data, exc)
                    raise
                except Exception as exc:
                    logger.debug(
                        "Data processing failed, skipping: %s", exc, exc_info=True
                    )
                    with keep_run_error(
                        exc if error_policy == "fail_fast" else None,
                        "Observer on_data_crash",
                    ):
                        obs.on_data_crash(pod_label, tag, data, exc)
                    if error_policy == "fail_fast":
                        raise
                else:
                    obs.on_data_end(pod_label, tag, data, result_data, cached=False)
                    if result_data is not None:
                        await output.send((out_tag, result_data))
                finally:
                    if sem is not None:
                        sem.release()

            with (
                self._standalone_writes()
                if standalone
                else invocation_writes(result_databases_of_pods(self))
            ):
                async with asyncio.TaskGroup() as tg:
                    first_row = True
                    async for tag, data in inputs[0]:
                        if first_row:
                            # The sync path checks the input's schema; here the first
                            # tag is the schema. Raised outside process_one, whose
                            # handler would skip the row silently.
                            first_row = False
                            self._validate_output_keys(tag.keys())
                        if sem is not None:
                            await sem.acquire()
                        tg.create_task(process_one(tag, data))
        finally:
            await output.close()

    @abstractmethod
    def process(
        self,
        *streams: StreamProtocol,
        label: str | None = None,
        ephemeral: bool = False,
    ) -> StreamProtocol:
        """Invoke the data processor on the input stream(s).

        If multiple streams are passed in, they are joined before processing.

        Args:
            *streams: Input streams to process.
            label: Optional label for tracking.
            ephemeral: Hold the step's new results for the session only, in the
                job's ephemeral database (ITL-2184). Only for a step recorded in a
                job or pipeline; part of no identity.

        Returns:
            The resulting output stream.
        """
        ...

    def __call__(
        self,
        *streams: StreamProtocol,
        label: str | None = None,
        strict_columns: bool = False,
        ephemeral: bool = False,
    ) -> StreamProtocol:
        """Apply the pod, dropping the data columns its function does not take.

        This is the convenient form of ``process``. The inputs are joined as
        ``process`` joins them. When the joined stream carries data columns that
        are not parameters of the function, one ``SelectDataColumns`` keeping the
        parameter columns is applied to it, and the result is handed to
        ``process``. The select is an ordinary operator step: the pipeline is the
        one in which the caller wrote that select by hand. When nothing would be
        dropped no step is added, and the call is ``process``. Tag columns are
        never dropped.

        Args:
            *streams: Input streams to process.
            label: Optional label for tracking.
            strict_columns: If ``True``, an extra data column is an error, as in
                ``process``. It decides only that; it is part of no identity.
            ephemeral: Hold the step's new results for the session only, in the
                job's ephemeral database, instead of storing them (ITL-2184). Only
                for a step recorded in a job or pipeline; part of no identity.

        Returns:
            The resulting output stream.

        Raises:
            ValueError: If a parameter without a default has no column, a column's
                type is incompatible with its parameter, (``strict_columns=True``) the
                input carries a data column that is not a parameter, or
                ``ephemeral=True`` is given outside a recording job or pipeline or
                for a function that takes the invocation context.
        """
        # Checked before an automatic select is recorded (ITL-2184).
        require_ephemeral_recorded(self.tracker_manager, ephemeral)
        require_ephemeral_allowed(self, self.ctx_arg_name, ephemeral)
        logger.debug("Invoking pod %s on streams through __call__: %s", self, streams)
        # A function that accepts arbitrary keywords takes every column, so
        # nothing is unused and no select is added (developer, November 12, 2026,
        # ITL-807). No data function kind accepts them today.
        if strict_columns or self.data_function.accepts_arbitrary_keywords:
            return self.process(*streams, label=label, ephemeral=ephemeral)

        input_stream = self.handle_input_streams(*streams)
        _, data_schema = input_stream.output_schema()
        parameters = self.input_data_schema
        # Data-tags of the input fall through the pod (developer decision,
        # November 12, 2026, ITL-1023): their columns are kept for that, and the
        # pod is the fall-through variant of this one.
        # Only a plain ``FunctionPod`` has a fall-through variant: a wrapper pod (a
        # ``CachedFunctionPod`` used directly) keeps its plain behaviour, its
        # ``process`` being its inner pod's. A fall-through pod itself (one rebuilt
        # from a saved job) keeps the data-tags it was built with.
        fall_through_pod = self if isinstance(self, FunctionPod) else None
        if isinstance(self, FallThroughPod):
            data_tags = self.fall_through_tags
        elif fall_through_pod is not None:
            data_tags = stream_data_tags(input_stream)
        else:
            data_tags = ()
        dropped = [
            name
            for name in data_schema
            if name not in parameters and name not in data_tags
        ]
        kept = [name for name in data_schema if name in parameters or name in data_tags]
        # With no parameter column left there is nothing to select: a stream has
        # at least one data column. ``process`` then raises its own error.
        if dropped and kept:
            # A missing column or a type mismatch is raised before a step is added.
            # A fall-through pod checks its fall-through tags too, which its
            # validation requires (CodeRabbit on PR #342); a plain pod checks the
            # parameters only, its data-tags being added by its fall-through variant.
            checked = (
                kept
                if isinstance(self, FallThroughPod)
                else [name for name in kept if name in parameters]
            )
            self._validate_input_schema(
                Schema({name: data_schema[name] for name in checked})
            )
            from orcapod.core.operators import SelectDataColumns

            logger.info(
                "Function pod %r: dropped data columns %s, which are not "
                "parameters of the function",
                self.label,
                dropped,
            )
            # The select is Orcapod's own step: the data-tags it turns into
            # plain tags are not reported (ITL-1023).
            with materialization_diagnostic_off():
                try:
                    input_stream = SelectDataColumns(columns=kept)(input_stream)
                except InconsistentSourceError as exc:
                    raise InconsistentSourceError(
                        f"While capturing step {label or self.label!r}: {exc}"
                    ) from exc
        if fall_through_pod is not None and data_tags:
            return FallThroughPod(fall_through_pod, data_tags).process(
                input_stream, label=label, ephemeral=ephemeral
            )
        return self.process(input_stream, label=label, ephemeral=ephemeral)

    def argument_symmetry(self, streams: Collection[StreamProtocol]) -> ArgumentGroup:
        return self.multi_stream_handler().argument_symmetry(streams)

    def output_schema(
        self,
        *streams: StreamProtocol,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> tuple[Schema, Schema]:
        tag_schema, incoming_data_schema = self.multi_stream_handler().output_schema(
            *streams, columns=columns, all_info=all_info
        )
        self._validate_input(tag_schema, incoming_data_schema)
        # The output schema of the FunctionPodProtocol is determined by the data function
        # TODO: handle and extend to include additional columns
        # Namely, the source columns
        # A pod's output data is the function's outputs only, so every data-tag
        # of the input is a plain tag of the output, with the same values (developer,
        # November 12, 2026, ITL-1023).
        return tag_schema, self.data_function.output_data_schema


class FunctionPod(_FunctionPodBase):
    def __init__(
        self,
        data_function: DataFunctionProtocol,
        pod_config: PodConfig | None = None,
        ctx_arg_name: str | None = None,
        **kwargs,
    ) -> None:
        super().__init__(
            data_function,
            ctx_arg_name=ctx_arg_name,
            **kwargs,
        )
        self._pod_config = pod_config or PodConfig()

    @classmethod
    def from_fn(
        cls,
        fn: Callable,
        output_keys: list[str] | str,
        *,
        ctx_arg_name: str | None = None,
        name: str | None = None,
        version: str = "v0.0",
        pod_config: PodConfig | None = None,
        label: str | None = None,
        data_context: str | contexts.DataContext | None = None,
        **kwargs: Any,
    ) -> "FunctionPod":
        """Construct a ``FunctionPod`` directly from a callable.

        When ``ctx_arg_name`` is set, the named parameter is excluded from the
        pod's exposed ``input_data_schema`` and auto-injected with a per-row
        ``InvocationContext`` at ``process_data`` time.  The full function
        signature (including ``ctx_arg_name``) is retained in the underlying
        ``PythonDataFunction`` for correct identity hashing.

        Args:
            fn: The user function.
            output_keys: Output column key(s).
            ctx_arg_name: If set, exclude this parameter from the exposed input
                schema and inject an ``InvocationContext`` per row under this name.
            name: Optional canonical function name override.
            version: Version string (default ``"v0.0"``, as for every entry point).
            pod_config: Optional per-pod config.
            label: Optional display label.
            data_context: Context for both the pod and its data function.
            **kwargs: Forwarded to ``_FunctionPodBase.__init__``.

        Returns:
            A new ``FunctionPod``.
        """
        data_function = PythonDataFunction(
            fn,
            output_keys=output_keys,
            function_name=name or getattr(fn, "__name__", "unknown"),
            version=version,
            label=label,
            data_context=data_context,
            _ctx_arg_name=ctx_arg_name,
        )
        return cls(
            data_function=data_function,
            pod_config=pod_config,
            ctx_arg_name=ctx_arg_name,
            label=label,
            data_context=data_context,
            **kwargs,
        )

    @property
    def pod_config(self) -> PodConfig:
        """Per-pod executor configuration."""
        return self._pod_config

    def process(
        self,
        *streams: StreamProtocol,
        label: str | None = None,
        ephemeral: bool = False,
    ) -> FunctionPodStream:
        """Invoke the data processor on the input stream(s).

        Args:
            *streams: Input streams to process.
            label: Optional label for tracking.
            ephemeral: Hold the step's new results for the session only (ITL-2184);
                see ``__call__``.

        Returns:
            A ``FunctionPodStream`` wrapping the computation.

        Raises:
            ValueError: If ``ephemeral=True`` is given outside a recording job or
                pipeline, or for a function that takes the invocation context.
        """
        require_ephemeral_recorded(self.tracker_manager, ephemeral)
        require_ephemeral_allowed(self, self.ctx_arg_name, ephemeral)
        if self._ctx_arg_name is not None:
            note_provisional_use(CONTEXT_FUNCTION_POD)
        logger.debug("Invoking kernel %s on streams: %s", self, streams)

        input_stream = self.handle_input_streams(*streams)

        # perform input stream schema validation
        self._validate_input(*input_stream.output_schema())
        self.tracker_manager.record_function_pod_invocation(
            self, input_stream, label=label, ephemeral=ephemeral
        )
        output_stream = FunctionPodStream(
            function_pod=self,
            input_stream=input_stream,
            label=label,
        )
        return output_stream._mark_recorded(self.tracker_manager)

    def __call__(
        self,
        *streams: StreamProtocol,
        label: str | None = None,
        strict_columns: bool = False,
        ephemeral: bool = False,
    ) -> FunctionPodStream:
        """Apply the pod, dropping the data columns its function does not take.

        See ``_FunctionPodBase.__call__``; this override only narrows the return
        type to the ``FunctionPodStream`` that ``process`` returns.

        Args:
            *streams: Input streams to process.
            label: Optional label for tracking.
            strict_columns: If ``True``, an extra data column is an error, as in ``process``.
            ephemeral: Hold the step's new results for the session only (ITL-2184).

        Returns:
            A ``FunctionPodStream`` wrapping the computation.
        """
        return cast(
            FunctionPodStream,
            super().__call__(
                *streams,
                label=label,
                strict_columns=strict_columns,
                ephemeral=ephemeral,
            ),
        )

    def to_config(self) -> dict[str, Any]:
        """Serialize this function pod to a JSON-compatible config dict.

        Returns:
            A JSON-serializable dict containing the URI, data function config,
            and pod config for this function pod.
        """
        config: dict[str, Any] = {
            "uri": list(self.uri),
            "data_function": self.data_function.to_config(),
            "pod_config": None,
            "ctx_arg_name": self.ctx_arg_name,
        }
        if self._pod_config.max_concurrency != "inherit":
            config["pod_config"] = {
                "max_concurrency": self._pod_config.max_concurrency,
            }
        return config

    @classmethod
    def from_config(
        cls,
        config: dict[str, Any],
        *,
        fallback_to_proxy: bool = False,
        data_context: contexts.DataContext | None = None,
    ) -> "FunctionPod":
        """Reconstruct a ``FunctionPod`` from a config dict.

        Args:
            config: A dict as produced by ``to_config``.
            fallback_to_proxy: If ``True`` and the data function cannot be
                resolved, use a ``DataFunctionProxy`` instead of raising.
            data_context: The saved node's data context, when restoring a node.

        Returns:
            A new ``FunctionPod`` instance.

        Note:
            Ctx-aware pods (where ``ctx_arg_name`` is set in config) are reconstructed
            from the serialized data function config. If the underlying function cannot
            be resolved, a ``DataFunctionProxy`` is used and calling ``process_data``
            will raise ``RuntimeError``. These stubs can only serve cached results via
            ``FunctionJobNode``.
        """
        from orcapod.pipeline.serialization import resolve_data_function_from_config

        pf_config = config["data_function"]
        data_function = resolve_data_function_from_config(
            pf_config, fallback_to_proxy=fallback_to_proxy, data_context=data_context
        )

        pod_config = None
        if config.get("pod_config") is not None:
            pod_config = PodConfig(**config["pod_config"])

        return cls(
            data_function=data_function,
            pod_config=pod_config,
            ctx_arg_name=config.get("ctx_arg_name"),
            data_context=data_context,
        )


def function_zero_row_table(
    input_stream: StreamProtocol,
    output_schema: Schema,
    data_context: contexts.DataContext,
    meta_python_schema: Schema | None = None,
    output_arrow_schema: pa.Schema | None = None,
) -> pa.Table | None:
    """The table a function pod's output rows give over ``input_stream``, with no row.

    A function pod passes its input's tags through untouched, so the user tags and
    system tags are the input's zero-row table's (``typed_zero_row_table``). The data
    columns are those of the ``Data`` the data function returns, with no row
    (``Data.function_output_zero_row_table``): the declared output types, the data
    context column and the source-info columns. Nothing is computed and the function
    is not called (ITL-912). This is the zero-row form of the table the function pod's
    stream and node build from computed rows. A data-tag that falls through
    the pod (ITL-1023) is one column, the tag's.

    Args:
        input_stream: The function pod's input.
        output_schema: The function's declared output schema.
        data_context: The data context the output rows are typed in.
        meta_python_schema: The meta columns every output row carries, if any.
        output_arrow_schema: The output columns' Arrow types when known apart from
            ``output_schema`` (a loaded node's saved types, ITL-640).

    Returns:
        User tags, system tags, data, ``_context_key``, meta and source-info columns, or
        ``None`` when the input cannot say its Arrow types without rows.
    """
    from orcapod.core.datagrams.tag_data import Data

    input_table = typed_zero_row_input(input_stream)
    if input_table is None:
        return None
    system_tags = [
        name
        for name in input_table.column_names
        if name.startswith(constants.SYSTEM_TAG_PREFIX)
    ]
    tag_keys = input_stream.keys()[0]
    tags = input_table.select([*tag_keys, *system_tags])
    data = Data.function_output_zero_row_table(
        output_schema, data_context, meta_python_schema, output_arrow_schema
    )
    # A data-tag that falls through the pod is one column, laid out from the
    # tags with its source info in the data, as rows lay it out (ITL-1023).
    if fall_through := [name for name in tag_keys if name in data.column_names]:
        data = data.drop_columns(fall_through)
        # Its source info is the input's, of the input's type (a list after
        # ``Batch``), not a function output's scalar token (CodeRabbit on PR #342).
        for name in fall_through:
            source = f"{constants.SOURCE_PREFIX}{name}"
            if source in data.column_names and source in input_table.column_names:
                index = data.column_names.index(source)
                field = data.schema.field(source)
                data = data.set_column(
                    index,
                    field.with_type(input_table.schema.field(source).type),
                    input_table.column(source),
                )
    return arrow_utils.hstack_tables(tags, data)


def _no_content_hashes() -> pa.Array[Any]:
    """The content hashes of no row."""
    return pa.array([], type=pa.large_string())


def _token_rows(rows: "Sequence[pa.Table]") -> pa.Table:
    """Put the one-row source-info tables of a stream's rows under one another.

    Every column keeps the Arrow type its rows carry. A row that has no column for
    a token another row has (a row built from values without that token) gets a
    null there.

    Args:
        rows: One table of ``_source_*`` columns per row, in row order.

    Returns:
        The table of every row's source-info columns, in first-seen column order,
        every field nullable.

    Raises:
        InputValidationError: If any two rows declare different types for a token,
            including the metadata or nullability of any nested item field.
    """
    types: dict[str, pa.DataType] = {}
    for row in rows:
        for field in row.schema:
            expected = types.setdefault(field.name, field.type)
            if not expected.equals(field.type, check_metadata=True):
                raise InputValidationError(
                    f"Function output rows disagree on token {field.name!r}: "
                    f"{arrow_utils.describe_arrow_type(expected)} vs "
                    f"{arrow_utils.describe_arrow_type(field.type)}."
                )
    schema = pa.schema(
        [arrow_utils.source_info_field(name, kind) for name, kind in types.items()]
    )
    tables = []
    for row in rows:
        if row.schema.equals(schema, check_metadata=True):
            tables.append(row)
            continue
        columns = dict(zip(row.column_names, row.columns, strict=True))
        tables.append(
            pa.Table.from_arrays(
                [
                    columns[name] if name in columns else pa.nulls(row.num_rows, kind)  # pyright: ignore[reportCallIssue, reportArgumentType]  # pyarrow takes any type; the stubs say an extension type
                    for name, kind in types.items()
                ],
                schema=schema,
            )
        )
    return pa.concat_tables(tables)


class FunctionPodStream(StreamBase):
    """Recomputable stream wrapping a data function."""

    def __init__(
        self, function_pod: FunctionPodProtocol, input_stream: StreamProtocol, **kwargs
    ) -> None:
        self._function_pod = function_pod
        self._input_stream = input_stream
        super().__init__(**kwargs)

        # Iterator acquired lazily on first use to avoid triggering upstream
        # computation during construction. Each input row carries its index, attached
        # once when the input is first read: an iteration that resumes the input after
        # a partial one keeps counting from where the input is, never from 0 (ITL-1039).
        self._cached_input_iterator: (
            Iterator[tuple[int, tuple[TagProtocol, DataProtocol]]] | None
        ) = None
        self._needs_iterator = True
        # The input raised while it was being read: its iterator is closed, so the next
        # read opens the input again and skips the rows already cached.
        self._input_interrupted = False

        # DataProtocol-level caching (for the output data)
        self._cached_output_datas: dict[
            int, tuple[TagProtocol, DataProtocol | None]
        ] = {}
        self._cached_output_table: pa.Table | None = None
        self._cached_content_hash_column: pa.Array | None = None

        # Staleness bookkeeping, in memory only (never hashed, saved or stored). The
        # stream stamps its modified time when its input is read to the end, if its
        # input did not change while it was read (ITL-1042, ITL-1052): every reset
        # bumps the generation, and the state of the input taken when the first row
        # arrived is compared at the end.
        self._reset_generation = 0
        self._input_state: tuple[object, ...] | None = None
        self._input_bindings: OutputBindings = ()

    @property
    def producer(self) -> PodProtocol:
        return self._function_pod

    @property
    def executor(self) -> DataFunctionExecutorProtocol | None:
        """The executor set on the underlying data function."""
        return self._function_pod.data_function.executor

    @executor.setter
    def executor(self, executor: DataFunctionExecutorProtocol | None) -> None:
        """Set or clear the executor on the underlying data function."""
        self._function_pod.data_function.executor = executor

    @property
    def upstreams(self) -> tuple[StreamProtocol, ...]:
        return (self._input_stream,)

    def identity_structure(self) -> Any:
        require_current_outputs(self._input_stream)
        return (
            self._function_pod,
            self._function_pod.argument_symmetry((self._input_stream,)),
        )

    def pipeline_identity_structure(self) -> Any:
        return self.identity_structure()

    def keys(
        self,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> tuple[tuple[str, ...], tuple[str, ...]]:
        tag_schema, data_schema = self.output_schema(columns=columns, all_info=all_info)

        return tuple(tag_schema.keys()), tuple(data_schema.keys())

    def output_schema(
        self,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> tuple[Schema, Schema]:
        # Memoized (ITL-1111). The prediction depends on the function pod (its declared
        # output types) and on the input stream's schema, both fixed for the life of
        # this stream; never on rows.
        return self._memoized_output_schema(
            columns,
            all_info,
            lambda: self._function_pod.output_schema(
                self._input_stream, columns=columns, all_info=all_info
            ),
        )

    def _ensure_iterator(self) -> None:
        """Lazily acquire the upstream iterator on first use, or again after it raised.

        An input opened again after it raised yields its rows from the first, with the
        same indices; the rows this stream already cached are skipped. Opening it again
        is not a change of this stream's content, so its modified time stays.
        """
        if self._needs_iterator:
            self._input_bindings = capture_output_bindings(self._input_stream)
            self._cached_input_iterator = enumerate(self._input_stream.iter_data())
            self._needs_iterator = False
        elif self._input_interrupted:
            self._cached_input_iterator = enumerate(self._input_stream.iter_data())
            self._input_interrupted = False

    def _input_raised(self) -> None:
        """Record that the input raised while being read: it is opened again next read."""
        self._cached_input_iterator = None
        self._input_interrupted = True

    @property
    def last_modified(self) -> datetime | None:
        """When this stream's results were completed; ``None`` while they are not current.

        ``None`` (modification time unknown) while the stream is stale, that is while its
        input or its pod changed after its results were completed, or while those results
        may mix two states of its input. A stream reading this one then sees an unknown
        time and is stale as well, however far down the chain it is.
        """
        require_current_outputs(self._input_stream)
        own_time = self._modified_time
        if own_time is None or bindings_changed(self._input_bindings):
            return None
        for upstream_time in (
            self._input_stream.last_modified,
            self._function_pod.last_modified,
        ):
            if upstream_time is None or upstream_time > own_time:
                return None
        return own_time

    def _current_input_state(self) -> tuple[object, ...]:
        """What tells a change of the input: its reset generation, else its modified time.

        A pod stream's modified time moves when it finishes its own read, which happens
        while this stream reads it; only its resets are changes. Any other input
        (operator stream, source, node) is computed or fixed by the time it yields.
        """
        upstream = self._input_stream
        if isinstance(upstream, FunctionPodStream):
            return (upstream._reset_generation,)
        return (upstream.last_modified,)

    def _note_input_state(self) -> None:
        """Remember the input's state when its first row (or its end) arrives."""
        if self._input_state is None:
            self._input_state = self._current_input_state()

    def _input_read_to_end(self) -> None:
        """Stamp the completed result, or mark it stale if the input changed during the read.

        A stream stamps its modified time when its results are complete, before its
        reader sees the end, so it is newer than its input and older than its readers.
        If the input was reset while it was read, or is itself not current (no modified
        time), the result may mix two states of the input: the modified time is cleared
        instead, which makes this stream, and every stream reading it, stale.
        """
        self._note_input_state()
        changed = self._input_state != self._current_input_state()
        if changed or self._input_stream.last_modified is None:
            self._set_modified_time(None)
        else:
            self._update_modified_time()
        # The read is complete: from now on the stream is judged by its modified time.
        self._input_state = None

    @property
    def is_stale(self) -> bool:
        """Whether the stream's results must be discarded before it is read again.

        Results in progress (a read has noted its input's state and not reached the
        input's end) stay current while that state is unchanged, the input is not
        stale itself and the pod did not change: an upstream completing or computing for
        the first time while the stream is read is not a change of its input (ITL-1065).
        A pod-stream input is asked whether it is stale because its noted state, the
        reset generation, does not move when a stream further up is reset; any other
        input's modified time already reflects its upstreams. Otherwise the stream is
        stale when it, an upstream or its pod has no modified time or an upstream or its
        pod is newer (``StreamBase.is_stale``).
        """
        if bindings_changed(self._input_bindings):
            return True
        if self._input_state is None:
            return super().is_stale
        current = self._current_input_state()
        if current != self._input_state or None in current:
            return True
        upstream = self._input_stream
        if isinstance(upstream, FunctionPodStream) and upstream.is_stale:
            return True
        own_time = self._modified_time
        pod_time = self._function_pod.last_modified
        return own_time is None or pod_time is None or pod_time > own_time

    def clear_cache(self) -> None:
        """Discard all in-memory cached state."""
        self._reset_generation += 1
        self._input_bindings = ()
        self._input_state = None
        self._cached_input_iterator = None
        self._needs_iterator = True
        self._input_interrupted = False
        self._cached_output_datas.clear()
        self._cached_output_table = None
        self._cached_content_hash_column = None
        self._update_modified_time()

    def __iter__(self) -> Iterator[tuple[TagProtocol, DataProtocol]]:
        return self.iter_data()

    def iter_data(self) -> Iterator[tuple[TagProtocol, DataProtocol]]:
        require_current_outputs(self._input_stream)
        if self.is_stale:
            self.clear_cache()
        self._ensure_iterator()
        bindings = self._input_bindings
        rows = self._iter_cached_and_pending()
        if not bindings:
            yield from rows
            return
        for row in rows:
            require_current_bindings(bindings)
            yield row
        require_current_bindings(bindings)

    def _iter_cached_and_pending(self) -> Iterator[tuple[TagProtocol, DataProtocol]]:
        """Compute any pending input or read the complete cache."""
        if self._cached_input_iterator is not None:
            if _executor_supports_concurrent(self._function_pod.data_function):
                yield from self._iter_data_concurrent()
            else:
                yield from self._iter_data_sequential()
        else:
            # Yield from snapshot of complete cache
            for i in range(len(self._cached_output_datas)):
                tag, data = self._cached_output_datas[i]
                if data is not None:
                    yield tag, data

    def _pod_base(self) -> "_FunctionPodBase":
        """The stream's pod, with its row hooks: every function pod is a ``_FunctionPodBase``."""
        pod = self._function_pod
        assert isinstance(pod, _FunctionPodBase), type(pod)
        return pod

    def _write_scope(self, pod: _FunctionPodBase) -> AbstractContextManager[None]:
        """Use the job's scope for a delegated source stream."""
        from orcapod.databases.spiraldb_keyed.write_scope import stream_writes

        return stream_writes(self, result_databases_of_pods(pod))

    def _iter_data_sequential(
        self,
    ) -> Iterator[tuple[TagProtocol, DataProtocol]]:
        """Yield every row in input order, computing each uncached one as it is reached.

        Rows an earlier (possibly partial, possibly interleaved) iteration computed are
        yielded from the cache under their own input index; the next uncached index is
        always the next row of the shared input, which is computed, cached under its own
        index, and yielded.
        """
        index = 0
        while True:
            if index in self._cached_output_datas:
                tag, data = self._cached_output_datas[index]
                if data is not None:
                    yield tag, data
                index += 1
                continue
            if self._cached_input_iterator is None and self._input_interrupted:
                # Another iteration saw the input raise: open it again.
                self._ensure_iterator()
            input_iter = self._cached_input_iterator
            if input_iter is None:
                # The input was read to its end, by this or another iteration.
                return
            try:
                input_index, (tag, data) = next(input_iter)
            except StopIteration:
                # Mark completion by releasing the iterator, and stamp the result
                # before the reader sees the end.
                self._cached_input_iterator = None
                self._input_read_to_end()
                return
            except BaseException:
                # The input itself raised; its iterator is closed. Open it again on
                # the next read instead of taking it as exhausted.
                self._input_raised()
                raise
            self._note_input_state()
            if input_index in self._cached_output_datas:
                # An input opened again yields the rows this stream already cached.
                continue
            try:
                pod = self._pod_base()
                with self._write_scope(pod):
                    out_tag, output_data = pod._invoke_with_hooks(tag, data)
            except BaseException:
                # The row was taken from the input but not computed: put it back, so
                # the next read computes it instead of skipping it.
                self._cached_input_iterator = itertools.chain(
                    [(input_index, (tag, data))], input_iter
                )
                raise
            tag = out_tag
            self._cached_output_datas[input_index] = (tag, output_data)
            if output_data is not None:
                yield tag, output_data
            index = input_index + 1

    def _iter_data_concurrent(
        self,
    ) -> Iterator[tuple[TagProtocol, DataProtocol]]:
        """Collect remaining inputs, execute concurrently, and yield every row in order."""
        input_iter = self._cached_input_iterator
        assert input_iter is not None

        # Materialise the rest of the input, each row with its own input index; the rows
        # before it were cached by an earlier iteration.
        try:
            to_compute: list[tuple[int, TagProtocol, DataProtocol]] = [
                (i, tag, data)
                for i, (tag, data) in input_iter
                if i not in self._cached_output_datas
            ]
        except BaseException:
            # The input itself raised; its iterator is closed. The rows read so far are
            # not computed yet, so nothing is lost: the next read opens the input again
            # and reads them anew (an upstream stream yields its cached rows).
            self._input_raised()
            raise
        # The input has delivered its rows (after its own refresh, if it had one): note
        # its state now, before computing, so a reset during the computation is seen.
        self._note_input_state()
        # Submit uncached data concurrently via async_process_data. Every row that
        # returns is cached; a row whose function raised stays in the input, so the
        # next read computes it again, and the first error is raised after the others
        # are cached.
        try:
            if to_compute:
                try:
                    loop = asyncio.get_running_loop()
                except RuntimeError:
                    loop = None

                pod = self._pod_base()
                if loop is not None:
                    # Already in event loop — fall back to sequential sync
                    for i, tag, pkt in to_compute:
                        with self._write_scope(pod):
                            self._cached_output_datas[i] = pod._invoke_with_hooks(
                                tag, pkt
                            )
                else:

                    async def _gather() -> list[
                        tuple[TagProtocol, DataProtocol | None] | BaseException
                    ]:
                        return list(
                            await asyncio.gather(
                                *[
                                    pod._async_invoke_with_hooks(tag, pkt)
                                    for _, tag, pkt in to_compute
                                ],
                                return_exceptions=True,
                            )
                        )

                    with self._write_scope(pod):
                        first_error: BaseException | None = None
                        for (i, _, _), result in zip(
                            to_compute, asyncio.run(_gather()), strict=True
                        ):
                            if isinstance(result, BaseException):
                                first_error = first_error or result
                            else:
                                self._cached_output_datas[i] = result
                        if first_error is not None:
                            raise first_error
        finally:
            remaining = [
                (i, (tag, pkt))
                for i, tag, pkt in to_compute
                if i not in self._cached_output_datas
            ]
            self._cached_input_iterator = iter(remaining) if remaining else None
        # Every row is computed: stamp the result before the reader sees any row.
        self._input_read_to_end()

        # Yield every row in input order, those an earlier iteration computed included.
        for i in range(len(self._cached_output_datas)):
            tag, data = self._cached_output_datas[i]
            if data is not None:
                yield tag, data

    def _zero_row_output_table(self) -> pa.Table | None:
        """This stream's rows' table with no row; see ``function_zero_row_table``.

        A cached data function's rows carry the result cache's ``__computed`` meta
        column, so its zero-row table does too.
        """
        meta = None
        if isinstance(self._function_pod.data_function, CachedDataFunction):
            from orcapod.core.result_cache import ResultCache

            meta = Schema({ResultCache.RESULT_COMPUTED_FLAG: bool})
        return function_zero_row_table(
            self._input_stream, self.output_schema()[1], self.data_context, meta
        )

    def _typed_zero_row_table(self) -> pa.Table | None:
        """This stream's zero-row table, without calling the function (ITL-912)."""
        return self._zero_row_table(ZERO_ROW_INPUT_COLUMNS)

    def _zero_row_table(self, config: ColumnConfig) -> pa.Table | None:
        """``as_table(columns=config)`` with no rows, shaped as ``as_table`` shapes it."""
        table = self._zero_row_output_table()
        if table is None:
            return None
        return self._shape_table(table, config, _no_content_hashes)

    def _table_from_pairs(
        self, pairs: list[tuple[TagProtocol, DataProtocol]]
    ) -> pa.Table:
        """Return the output rows ``pairs`` as one table with every column group.

        With no rows the table is ``function_zero_row_table``: the input's tags and
        system tags and the declared data, context and source-info columns, with the
        types computed rows have (ITL-912). Only when the input cannot say its Arrow
        types without rows is it built from the declared Python schema.
        """
        if not pairs:
            typed = self._zero_row_output_table()
            if typed is not None:
                return typed
            # The input cannot say its Arrow types without rows: the declared schema.
            tag_schema, data_schema = self.output_schema(all_info=True)
            return arrow_utils.make_empty_table(
                {**tag_schema, **data_schema}, self.data_context.type_converter
            )
        tag_tables: list[pa.Table] = []
        token_tables: list[pa.Table] = []
        all_data = []
        data_schema = None
        # A data-tag that falls through the pod is one column: it is laid
        # out from the tags, with its exact Arrow type, never converted from its
        # Python value (ITL-1023).
        shared: set[str] = set()
        source_prefix = constants.SOURCE_PREFIX
        for tag, data in pairs:
            if data_schema is None:
                shared = set(tag.keys()) & set(data.keys())
                data_schema = data.arrow_schema(all_info=True)
                data_schema = pa.schema(
                    f
                    for f in data_schema
                    if f.name not in shared and not f.name.startswith(source_prefix)
                )
            # Tags are passed through untouched: each row's own Arrow table keeps
            # the input's tag types, a logical type included (ITL-928).
            tag_tables.append(tag.as_table(columns={"system_tags": True}))
            # So are the source-info tokens: each row's own token columns, with
            # the types the row carries, never converted from their Python
            # values (ITL-1491).
            row_table = data.as_table(columns={"source": True})
            token_tables.append(
                row_table.select(
                    [n for n in row_table.column_names if n.startswith(source_prefix)]
                )
            )
            row = data.as_dict(all_info=True)
            all_data.append(
                {
                    k: v
                    for k, v in row.items()
                    if k not in shared and not k.startswith(source_prefix)
                }
            )

        # TODO: re-verify the implemetation of this conversion
        converter = self.data_context.type_converter

        # The data columns have declared types: convert each value as its column's
        # type, never as the type the value happens to have. A subclass instance
        # returned for a base-class column is then refused instead of being stored
        # as the base without its own fields (ITL-972). Only the meta columns are
        # typed from their values.
        python_schema = dict(infer_python_schema_from_pylist_data(all_data))
        python_schema.update(self.output_schema()[1])
        struct_data = struct_dicts_for_rows(
            converter, all_data, python_schema=python_schema
        )
        all_tags_as_tables = arrow_utils.concat_tables_by_name(tag_tables)
        all_data_as_tables: pa.Table = pa.Table.from_pylist(
            struct_data, schema=data_schema
        )
        return arrow_utils.hstack_tables(
            all_tags_as_tables, all_data_as_tables, _token_rows(token_tables)
        )

    def as_table(
        self,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> pa.Table:
        require_current_outputs(self._input_stream)
        # A stale cache is cleared before any of it is used: the table and the content
        # hashes are then built from the same rows, and they are the current ones
        # (ITL-1045). ``iter_data`` clears a stale cache too, but only after the
        # cached table would already have been read.
        if self.is_stale:
            self.clear_cache()
        if self._cached_output_table is None:
            self._cached_output_table = self._table_from_pairs(list(self.iter_data()))
        assert self._cached_output_table is not None, (
            "_cached_output_table should not be None here."
        )

        column_config = ColumnConfig.handle_config(columns, all_info=all_info)

        def all_content_hashes() -> pa.Array[Any]:
            if self._cached_content_hash_column is None:
                # TODO: verify that order will be preserved
                self._cached_content_hash_column = pa.array(
                    [data.content_hash().to_string() for _, data in self.iter_data()],
                    type=pa.large_string(),
                )
            return self._cached_content_hash_column

        return self._shape_table(
            self._cached_output_table, column_config, all_content_hashes
        )

    def head(
        self,
        n: int = 10,
        *,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> StreamView:
        """Return the first rows already computed; never calls the function.

        After a complete computation (``as_table``, or iteration to the end) the rows are
        the first of the result. After an iteration that stopped part way they are the
        rows computed so far (``PARTIAL``). Before any computation, or once an input
        changed, there are none. A ``CachedFunctionPod``'s result database is not looked
        up: that needs the input rows' hashes, i.e. reading the input. With
        ``sort_by_tags`` (or ``all_info``) the rows held are sorted by tag and the first
        ``n`` of those returned: after a complete computation that is
        ``as_table(...).slice(0, n)``; after a partial one, the rows computed so far in
        tag order ("the rows it has", not the first ``n`` of the whole result in tag
        order). See ``StreamBase.head``.
        """
        require_current_outputs(self._input_stream)
        check_head_size(n)
        config = ColumnConfig.handle_config(columns, all_info=all_info)
        # Sorting needs every row held, not only the first n: read them all (in memory).
        wanted = len(self._cached_output_datas) if config.sort_by_tags else n
        has_results = bool(self._cached_output_datas) or (
            self._cached_output_table is not None
        )
        if has_results and self.is_stale:
            return self._head_without_rows(
                config, ViewStatus.NOT_COMPUTED, note=STALE_NOTE
            )
        if has_results and schema_requires_io(self, config):
            # The input gave no rows, so its columns are still known only by polling
            # it: show the result as computed, without columns.
            finished = (
                not self._needs_iterator
                and not self._input_interrupted
                and self._cached_input_iterator is None
            )
            return dataclasses.replace(
                StreamView.without_rows(
                    self,
                    ViewStatus.ROWS if finished else ViewStatus.PARTIAL,
                    pa.table({}),
                    tag_columns=(),
                    note=SCHEMA_NEEDS_POLL_NOTE,
                ),
                total_rows=0,
                origin="computed",
            )
        tag_columns = self.keys(columns=config)[0] if has_results else ()
        if self._cached_output_table is not None:
            return StreamView.of_rows(
                self,
                self._shape_head_table(
                    self._cached_output_table,
                    n,
                    config,
                    lambda: self._computed_prefix(
                        wanted, contiguous=not config.sort_by_tags
                    )[0],
                ),
                tag_columns=tag_columns,
                total_rows=self._cached_output_table.num_rows,
                origin="computed",
            )
        finished = (
            not self._needs_iterator
            and not self._input_interrupted
            and self._cached_input_iterator is None
        )
        if not finished and not self._cached_output_datas:
            return self._head_without_rows(config, ViewStatus.NOT_COMPUTED)
        shown, total = self._computed_prefix(wanted, contiguous=not config.sort_by_tags)
        status = ViewStatus.ROWS if finished else ViewStatus.PARTIAL
        return StreamView.of_rows(
            self,
            self._shape_head_table(
                self._table_from_pairs(shown), n, config, lambda: shown
            ),
            tag_columns=tag_columns,
            total_rows=total,
            status=status,
            origin="computed",
        )

    def _shape_head_table(
        self,
        table: pa.Table,
        n: int,
        config: ColumnConfig,
        pairs: Callable[[], list[tuple[TagProtocol, DataProtocol]]],
    ) -> pa.Table:
        """Shape a window and hash only the original data rows it displays."""
        window, indices = arrow_utils.head_table_window(
            table, n, self.keys()[0] if config.sort_by_tags else ()
        )

        def hashes() -> pa.Array[Any]:
            held = pairs() if indices else []
            return pa.array(
                [held[i][1].content_hash().to_string() for i in indices],
                type=pa.large_string(),
            )

        return self._shape_table(
            window, dataclasses.replace(config, sort_by_tags=False), hashes
        )

    def _computed_prefix(
        self, limit: int, contiguous: bool = True
    ) -> tuple[list[tuple[TagProtocol, DataProtocol]], int]:
        """Return the first ``limit`` output rows computed so far, and how many there are.

        By default the rows are the contiguous run of computed inputs from the first, in
        the order iteration yields them; an input whose output is ``None`` (filtered out)
        is skipped, as iteration skips it. Only the first ``limit`` rows are collected.
        With ``contiguous=False`` the rows are every computed output, in input order,
        also those after an input that has no output (a failure): a sorted head sorts the
        rows it has.

        Args:
            limit: The largest number of rows to return.
            contiguous: Stop at the first input with no cached output.

        Returns:
            The rows, and the number of output rows counted.
        """
        shown: list[tuple[TagProtocol, DataProtocol]] = []
        total = 0
        indexes = (
            iter(range(len(self._cached_output_datas) + 1))
            if contiguous
            else iter(sorted(self._cached_output_datas))
        )
        for index in indexes:
            if index not in self._cached_output_datas:
                break
            tag, data = self._cached_output_datas[index]
            if data is not None:
                if total < limit:
                    shown.append((tag, data))
                total += 1
        return shown, total

    def _shape_table(
        self,
        table: pa.Table,
        column_config: ColumnConfig,
        content_hashes: Callable[[], pa.Array[Any]],
    ) -> pa.Table:
        """Return ``table`` with the column groups of ``column_config``.

        Args:
            table: Output rows with every column group (``_table_from_pairs``).
            column_config: The column groups to keep, and whether to sort by tags.
            content_hashes: Returns the content hash of each row of ``table``; called
                only when ``column_config`` asks for them.
        """

        def shape(carried: pa.Table) -> pa.Table:
            if column_config.sort_by_tags and self.keys()[0]:
                # Before the system tags are dropped: they break ties between equal tags.
                carried = arrow_utils.sort_by_tag_columns(carried, self.keys()[0])
            drop_columns = []
            if not column_config.system_tags:
                drop_columns.extend(
                    c
                    for c in carried.column_names
                    if c.startswith(constants.SYSTEM_TAG_PREFIX)
                )
            if not column_config.source:
                drop_columns.extend(
                    f"{constants.SOURCE_PREFIX}{c}" for c in self.keys()[1]
                )
            if not column_config.context:
                drop_columns.append(constants.CONTEXT_KEY)
            return carried.drop([c for c in drop_columns if c in carried.column_names])

        return arrow_utils.with_content_hash_column(
            table, column_config.content_hash, content_hashes, shape
        )


class CallableWithPodProtocol(Protocol):
    @property
    def pod(self) -> _FunctionPodBase:
        """Return the associated function pod."""
        ...

    def __call__(self, *args, **kwargs):
        """Call the underlying function."""
        ...


def function_pod(
    output_keys: str | Sequence[str] | None = None,
    function_name: str | None = None,
    version: str = "v0.0",
    label: str | None = None,
    ctx_arg: str | None = None,
    result_database: ArrowDatabaseProtocol | None = None,
    pod_cache_database: ArrowDatabaseProtocol | None = None,
    executor: DataFunctionExecutorProtocol | None = None,
    post_run_hooks: Sequence[PostRunHook] | None = None,
    **kwargs: Any,
) -> Callable[..., CallableWithPodProtocol]:
    """Decorator that attaches a ``FunctionPod`` as a ``pod`` attribute.

    Args:
        output_keys: Keys for the function output(s).
        function_name: Name of the function pod; defaults to ``func.__name__``.
        version: Version string for the data function.
        label: Optional label for tracking.
        ctx_arg: Name of the invocation context parameter. The pod uses this
            name for injection and the decorator cache uses it to scope results.
        result_database: Optional database for data-level caching
            (wraps the data function in ``CachedDataFunction``).
        pod_cache_database: Optional database for pod-level caching
            (wraps the pod in ``CachedFunctionPod``, which caches at the
            ``process_data`` level using input data content hash).
        executor: Optional executor for running the data function.
        post_run_hooks: Optional list of post-run hooks to register on the
            pod after construction. Each entry is either a plain callable
            ``(PostRunPayload) -> None`` or a ``HookConfig``.
        **kwargs: Forwarded to ``PythonDataFunction``.

    Returns:
        A decorator that adds a ``pod`` attribute to the wrapped function.
    """

    def decorator(func: Callable) -> CallableWithPodProtocol:
        """Build the pod and give its decorator cache the same context parameter."""
        if func.__name__ == "<lambda>":
            raise ValueError("Lambda functions cannot be used with function_pod")

        data_function = PythonDataFunction(
            func,
            output_keys=output_keys,
            function_name=function_name or func.__name__,
            version=version,
            label=label,
            executor=executor,
            _ctx_arg_name=ctx_arg,
            **kwargs,
        )

        # if database is provided, wrap in CachedDataFunction
        if result_database is not None:
            data_function = CachedDataFunction(
                data_function,
                result_database=result_database,
                context_parameter=ctx_arg,
            )

        # Create a simple typed function pod
        pod: _FunctionPodBase = FunctionPod(
            data_function=data_function,
            ctx_arg_name=ctx_arg,
        )

        # if pod_cache_database is provided, wrap in CachedFunctionPod
        if pod_cache_database is not None:
            from orcapod.core.cached_function_pod import CachedFunctionPod

            pod = CachedFunctionPod(
                function_pod=pod,
                result_database=pod_cache_database,
            )

        if post_run_hooks:
            for hook in post_run_hooks:
                pod.add_post_run_hook(hook)

        @wraps(func)
        def wrapper(*args, **kwargs):
            return func(*args, **kwargs)

        setattr(wrapper, "pod", pod)
        return cast(CallableWithPodProtocol, wrapper)

    return decorator


class WrappedFunctionPod(_FunctionPodBase):
    """Wrapper for a function pod, delegating call logic to the inner pod."""

    def __init__(
        self,
        function_pod: FunctionPodProtocol,
        data_context: str | contexts.DataContext | None = None,
        **kwargs,
    ) -> None:
        # if data_context is not explicitly given, use that of the contained pod
        if data_context is None:
            data_context = function_pod.data_context_key
        super().__init__(
            data_function=function_pod.data_function,
            data_context=data_context,
            # Propagate ctx_arg_name so input_data_schema filters ctx correctly.
            ctx_arg_name=function_pod.ctx_arg_name,
            **kwargs,
        )
        self._function_pod = function_pod

    def computed_label(self) -> str | None:
        return self._function_pod.label

    @property
    def pod_config(self) -> PodConfig:
        """Delegate to the inner pod's config so CachedFunctionPod respects limits."""
        return self._function_pod.pod_config

    @property
    def uri(self) -> tuple[str, ...]:
        return self._function_pod.uri

    def validate_inputs(self, *streams: StreamProtocol) -> None:
        try:
            self._function_pod.validate_inputs(*streams)
        except ValueError:
            self._refuse_as_this_pod(*streams)
            raise

    def _refuse_as_this_pod(self, *streams: StreamProtocol) -> None:
        """Validate ``streams`` as this pod, so a refusal names this pod's call.

        The inner pod words a data-tag refusal for its own call, which may let
        data-tags fall through where this pod's does not (ITL-1022). Called only when
        the inner pod refused; when this check passes, the caller re-raises the inner
        pod's error.

        Raises:
            ValueError: If the input does not fit this pod, with this pod's advice.
        """
        self._validate_input(*self.handle_input_streams(*streams).output_schema())

    def argument_symmetry(self, streams: Collection[StreamProtocol]) -> ArgumentGroup:
        return self._function_pod.argument_symmetry(streams)

    def output_schema(
        self,
        *streams: StreamProtocol,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> tuple[Schema, Schema]:
        try:
            return self._function_pod.output_schema(
                *streams, columns=columns, all_info=all_info
            )
        except ValueError:
            self._refuse_as_this_pod(*streams)
            raise

    # TODO: reconsider whether to return FunctionPodStream here in the signature
    def process(
        self,
        *streams: StreamProtocol,
        label: str | None = None,
        ephemeral: bool = False,
    ) -> StreamProtocol:
        return self._function_pod.process(*streams, label=label, ephemeral=ephemeral)


class FallThroughPod(WrappedFunctionPod):
    """A function pod whose input's data-tags stay data-tags (ITL-1023).

    Developer decision, November 12, 2026: ``pod(stream)`` (the call form) on a stream
    with data-tags lets those tags fall through the pod. Per row, the function is
    called exactly as the plain pod calls it, on the row's parameter columns (same
    inputs, same result identity, same result database); the row's tag is emitted
    unchanged and, as data, the function's outputs plus the row's own data-tag
    columns, so the data-tags survive.

    It abbreviates a legal composition: give each row a unique temporary tag, send one
    copy through the plain pod, join the pod's output back to the input on that tag,
    keep the data-tag columns and drop the temporary tag. No join runs here, no
    system tag is renamed, and rows and their order are the pod's. Only the data-tag
    columns fall through; other input data columns do not (a full append is ITL-1025).

    ``pod.process(stream)`` is the plain pod: there a data-tag becomes a plain
    tag at the pod boundary.

    The data-tags are a set (developer, November 18, 2026, ITL-1246): the pod holds
    their sorted names, and its identity, pipeline identity and config hold that
    tuple, so the order of the input's tag columns never changes the pod's hashes or
    a job's table paths. Its output lists the data-tags first in the input's own order
    (its data-tags first, in tag order, ITL-1205): column order is presentation only.

    Args:
        function_pod: The plain pod.
        fall_through_tags: The data-tags of the pod's input that fall through, in any
            order.
    """

    def __init__(
        self, function_pod: FunctionPod, fall_through_tags: Collection[str]
    ) -> None:
        # The plain pod's tracker manager: the pipeline step is recorded where the
        # plain pod would record it.
        super().__init__(function_pod, tracker_manager=function_pod.tracker_manager)
        self._plain_pod = function_pod
        # A set of names: sorted, so their order never forms identity (ITL-1246).
        self._fall_through_tags = tuple(sorted(set(fall_through_tags)))
        # The plain pod's hooks, the same list: a hook registered on it fires here.
        self._post_run_hooks = function_pod._post_run_hooks  # pyright: ignore[reportPrivateUsage]  # one pod family

    @property
    def fall_through_tags(self) -> tuple[str, ...]:
        """The data-tags that fall through the pod, sorted by name."""
        return self._fall_through_tags

    def _in_input_order(self, names: Iterable[str]) -> list[str]:
        """The fall-through tags among ``names``, in the order of ``names``.

        ``names`` are the input's data columns, which list its data-tags first in tag
        order (ITL-1205), so the output keeps the input's presentation.
        """
        return [name for name in names if name in self._fall_through_tags]

    @property
    def plain_pod(self) -> FunctionPod:
        """The plain pod: its function, result identity and result database are these."""
        return self._plain_pod

    def to_config(self) -> dict[str, Any]:
        """Serialize this pod: the plain pod's config and the fall-through tags (ITL-1019).

        Returns:
            The plain pod's config with ``fall_through_tags``, the data-tags that fall through.
        """
        from orcapod.pipeline.serialization import FALL_THROUGH_TAGS_KEY

        return {
            **self._plain_pod.to_config(),
            FALL_THROUGH_TAGS_KEY: list(self._fall_through_tags),
        }

    @classmethod
    def from_config(
        cls,
        config: dict[str, Any],
        *,
        fallback_to_proxy: bool = False,
        data_context: contexts.DataContext | None = None,
    ) -> "FallThroughPod":
        """Rebuild the pod from ``to_config``'s output.

        Args:
            config: A config written by ``to_config``.
            fallback_to_proxy: Passed to ``FunctionPod.from_config``.
            data_context: The saved node's data context, when restoring a node.

        Returns:
            The fall-through pod over the rebuilt plain pod.

        Raises:
            ValueError: If the config names no ``fall_through_tags``.
        """
        from orcapod.pipeline.serialization import FALL_THROUGH_TAGS_KEY

        if FALL_THROUGH_TAGS_KEY not in config:
            raise ValueError(
                f"a fall-through pod config names {FALL_THROUGH_TAGS_KEY}; "
                "this one does not"
            )
        plain = {k: v for k, v in config.items() if k != FALL_THROUGH_TAGS_KEY}
        return cls(
            FunctionPod.from_config(
                plain, fallback_to_proxy=fallback_to_proxy, data_context=data_context
            ),
            config[FALL_THROUGH_TAGS_KEY],
        )

    def identity_structure(self) -> Any:
        return (self._plain_pod, ("fall_through_tags", self._fall_through_tags))

    def pipeline_identity_structure(self) -> Any:
        return (self._plain_pod, ("fall_through_tags", self._fall_through_tags))

    def function_input(self, data: DataProtocol) -> DataProtocol:
        """Return the columns of ``data`` the function takes: all but fall-through ones.

        Args:
            data: An input row's data.

        Returns:
            The data without the data-tag columns the function does not take.
        """
        parameters = self.input_data_schema
        passed = [
            k
            for k in data.keys()
            if k not in self._fall_through_tags or k in parameters
        ]
        if len(passed) == len(data.keys()):
            return data
        return data.select(*passed)

    def with_fall_through(
        self, input_data: DataProtocol, output: DataProtocol | None
    ) -> DataProtocol | None:
        """Return the function's output with the row's data-tag columns first.

        The data-tag columns keep their values, Arrow fields and source info.

        Args:
            input_data: The input row's data, data-tag columns included.
            output: The function's output, or ``None`` when it filtered the row.

        Returns:
            The output with the data-tag columns, or ``None``.
        """
        if output is None:
            return None
        if not isinstance(output, Data):
            raise TypeError(
                f"A fall-through pod needs its function's output as Data, got "
                f"{type(output).__name__}"
            )
        return output.with_columns_of(
            input_data, self._in_input_order(input_data.keys())
        )

    def function_input_schema(self, input_schema: Schema) -> Schema:
        """The part of an input data schema the function takes (see ``function_input``)."""
        parameters = self.input_data_schema
        return Schema(
            {
                k: v
                for k, v in input_schema.items()
                if k not in self._fall_through_tags or k in parameters
            },
            optional_fields=input_schema.optional_fields - set(self._fall_through_tags),
        )

    def _validate_input_schema(self, input_schema: Schema) -> None:
        if missing := [
            name for name in self._fall_through_tags if name not in input_schema
        ]:
            raise ValueError(
                f"The input has no data column for the data-tags {missing} "
                f"that fall through this pod (it lets {list(self._fall_through_tags)} fall "
                "through)"
            )
        super()._validate_input_schema(self.function_input_schema(input_schema))

    def validate_inputs(self, *streams: StreamProtocol) -> None:
        input_stream = self.handle_input_streams(*streams)
        self._validate_input_schema(input_stream.output_schema()[1])

    def output_schema(
        self,
        *streams: StreamProtocol,
        columns: ColumnConfig | dict[str, Any] | None = None,
        all_info: bool = False,
    ) -> tuple[Schema, Schema]:
        tag_schema, incoming = self.multi_stream_handler().output_schema(
            *streams, columns=columns, all_info=all_info
        )
        self._validate_input_schema(incoming)
        self._validate_output_keys(tag_schema.keys())
        return tag_schema, Schema(
            {
                **{name: incoming[name] for name in self._in_input_order(incoming)},
                **self.data_function.output_data_schema,
            },
            optional_fields=(incoming.optional_fields & set(self._fall_through_tags))
            | self.data_function.output_data_schema.optional_fields,
        )

    def process(
        self,
        *streams: StreamProtocol,
        label: str | None = None,
        ephemeral: bool = False,
    ) -> FunctionPodStream:
        require_ephemeral_recorded(self.tracker_manager, ephemeral)
        require_ephemeral_allowed(self, self.ctx_arg_name, ephemeral)
        input_stream = self.handle_input_streams(*streams)
        tag_keys, _ = input_stream.keys()
        self._validate_input_schema(input_stream.output_schema()[1])
        self._validate_output_keys(tag_keys)
        self.tracker_manager.record_function_pod_invocation(
            self, input_stream, label=label, ephemeral=ephemeral
        )
        return FunctionPodStream(
            function_pod=self, input_stream=input_stream, label=label
        )._mark_recorded(self.tracker_manager)

    def _process_data(
        self,
        tag: TagProtocol,
        data: DataProtocol,
        *,
        logger: DataExecutionLoggerProtocol | None = None,
        run_id: str | None = None,
    ) -> tuple[TagProtocol, DataProtocol | None]:
        tag, output = self._plain_pod._row_processor(  # pyright: ignore[reportPrivateUsage]  # delegated work in the same execution
            tag, self.function_input(data), logger=logger, run_id=run_id
        )
        return tag, self.with_fall_through(data, output)

    async def _async_process_data(
        self,
        tag: TagProtocol,
        data: DataProtocol,
        *,
        logger: DataExecutionLoggerProtocol | None = None,
        run_id: str | None = None,
    ) -> tuple[TagProtocol, DataProtocol | None]:
        tag, output = await self._plain_pod._async_row_processor(  # pyright: ignore[reportPrivateUsage]  # delegated work in the same execution
            tag, self.function_input(data), logger=logger, run_id=run_id
        )
        return tag, self.with_fall_through(data, output)

    def _invoke_with_hooks(
        self,
        tag: TagProtocol,
        data: DataProtocol,
        *,
        logger: DataExecutionLoggerProtocol | None = None,
        run_id: str | None = None,
    ) -> tuple[TagProtocol, DataProtocol | None]:
        """Call the plain pod with its hooks on the function's input, then fall through.

        The hooks see the invocation the function sees: the plain pod's invocation
        context, built from the same input, so their ``invocation_hash`` is the
        function's.
        """
        tag, output = self._plain_pod._invoke_with_hooks(  # pyright: ignore[reportPrivateUsage]  # one pod family
            tag, self.function_input(data), logger=logger, run_id=run_id
        )
        return tag, self.with_fall_through(data, output)

    async def _async_invoke_with_hooks(
        self,
        tag: TagProtocol,
        data: DataProtocol,
        *,
        logger: DataExecutionLoggerProtocol | None = None,
        run_id: str | None = None,
    ) -> tuple[TagProtocol, DataProtocol | None]:
        """Async counterpart of ``_invoke_with_hooks``."""
        tag, output = await self._plain_pod._async_invoke_with_hooks(  # pyright: ignore[reportPrivateUsage]  # one pod family
            tag, self.function_input(data), logger=logger, run_id=run_id
        )
        return tag, self.with_fall_through(data, output)


# One place for the fall-through rule as a function node applies it: a plain pod has
# no fall-through, and these return what the plain pod does.


def fall_through_tags(pod: object) -> tuple[str, ...]:
    """The data-tags that fall through ``pod`` (none for a plain pod)."""
    return pod.fall_through_tags if isinstance(pod, FallThroughPod) else ()


def result_pod(pod: FunctionPodProtocol) -> FunctionPodProtocol:
    """The pod whose results a result database holds for ``pod``: its plain pod."""
    return pod.plain_pod if isinstance(pod, FallThroughPod) else pod


def function_input(pod: object, data: DataProtocol) -> DataProtocol:
    """The part of a row's data that ``pod``'s function takes."""
    return pod.function_input(data) if isinstance(pod, FallThroughPod) else data


def with_fall_through(
    pod: object, input_data: DataProtocol, output: DataProtocol | None
) -> DataProtocol | None:
    """``output`` with the data-tag columns of ``input_data`` that fall through ``pod``."""
    if isinstance(pod, FallThroughPod):
        return pod.with_fall_through(input_data, output)
    return output


def function_input_schema(pod: object, input_schema: Schema) -> Schema:
    """The part of an input data schema that ``pod``'s function takes."""
    if isinstance(pod, FallThroughPod):
        return pod.function_input_schema(input_schema)
    return input_schema


def result_data_schema(pod: FunctionPodProtocol, input_schema: Schema) -> Schema:
    """The data schema of ``pod``'s output for an input with ``input_schema``."""
    outputs = pod.data_function.output_data_schema
    data_tags = fall_through_tags(pod)
    if not data_tags:
        return outputs
    # The data-tags in the input's order (data-tags first, in tag order, ITL-1205).
    return Schema(
        {
            **{name: input_schema[name] for name in input_schema if name in data_tags},
            **outputs,
        },
        optional_fields=(input_schema.optional_fields & set(data_tags))
        | outputs.optional_fields,
    )


def side_effect_function_pod(
    fn: Callable | None = None,
    *,
    output_keys: list[str] | str,
    ctx_arg_name: str = "ctx",
    name: str | None = None,
    version: str = "v0.0",
    pod_config: PodConfig | None = None,
) -> "FunctionPod | Callable":
    """Decorator wrapping a callable as a ctx-aware ``FunctionPod``.

    Note:
        This decorator is superseded by ``@function_pod(ctx_arg=<arg_name>)``,
        which is now the preferred way to author side-effect pods. The two
        forms are equivalent in computational behaviour but differ in the type
        of the decorated object: ``@function_pod(...)`` returns a plain callable
        with a ``.pod`` attribute, whereas this decorator returns the
        ``FunctionPod`` directly.

        Preferred form (use this instead)::

            @function_pod(output_keys=["result"], ctx_arg="ctx")
            def my_fn(value: int, ctx: InvocationContext) -> str:
                ...

            assert callable(my_fn)          # still a plain callable
            assert isinstance(my_fn.pod, FunctionPod)

        Legacy form (this decorator)::

            @side_effect_function_pod(output_keys=["result"])
            def my_fn(value: int, ctx: InvocationContext) -> str:
                ...

            assert isinstance(my_fn, FunctionPod)  # decorated object IS the pod

        Full removal of this decorator is tracked separately.

    Equivalent to ``FunctionPod.from_fn(fn, output_keys=..., ctx_arg_name=...)``.
    The decorated object is the ``FunctionPod`` itself (not a wrapper function),
    so it can be called directly as a pod.

    Args:
        fn: Optional function — if provided, decorates immediately.
        output_keys: Output column key(s).
        ctx_arg_name: Name of the ``InvocationContext`` parameter (default ``"ctx"``).
        name: Optional canonical function name override.
        version: Version string for the data function (default ``"v0.0"``, as for every entry point).
        pod_config: Optional per-pod configuration.

    Returns:
        A ``FunctionPod`` with ``ctx_arg_name`` set, or a decorator if ``fn``
        is not provided.

    Raises:
        ValueError: If ``ctx_arg_name`` is not in ``fn``'s signature.
    """

    def decorator(func: Callable) -> FunctionPod:
        pod = FunctionPod.from_fn(
            func,
            output_keys=output_keys,
            ctx_arg_name=ctx_arg_name,
            name=name,
            version=version,
            pod_config=pod_config,
        )
        update_wrapper(pod, func)
        return pod

    if fn is not None:
        return decorator(fn)
    return decorator
