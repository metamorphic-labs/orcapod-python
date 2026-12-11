from __future__ import annotations

import asyncio
import threading
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, cast

from orcapod.core.data_function import PYTHON_FUNCTION
from orcapod.core.executors.base import PythonFunctionExecutorBase
from orcapod.types import Schema
from orcapod.core.executors.capture_wrapper import CaptureResponse, make_capture_wrapper
from orcapod.utils.output_containers import UnexpectedOutputContainer

if TYPE_CHECKING:
    from orcapod.protocols.observability_protocols import DataExecutionLoggerProtocol

# Guard flag: cloudpickle Logger dispatch is registered at most once per process.
_cloudpickle_dispatch_registered = False

_NATIVE_THREAD_ENV_VARS = (
    "OMP_NUM_THREADS",
    "OPENBLAS_NUM_THREADS",
    "MKL_NUM_THREADS",
    "BLIS_NUM_THREADS",
    "VECLIB_MAXIMUM_THREADS",
    "NUMEXPR_NUM_THREADS",
)


class RayExecutor(PythonFunctionExecutorBase):
    """Executor that dispatches Python data functions to a Ray cluster.

    Only supports the Python function type (``python.function.v1``).

    If Ray has not been initialized yet, this executor will call
    ``ray.init()`` lazily on first use, passing ``ray_address`` and
    ``runtime_env`` if provided.  Callers can also call ``ray.init()``
    themselves before creating the executor — in that case the executor
    will detect the existing session and skip initialization.

    Note:
        ``ray`` is an optional dependency.  Import errors surface at
        construction time so callers get a clear message.

        With Ray 2.54 or later, a driver started with ``uv run`` from a
        project whose version comes from version control (such as an
        Orcapod source checkout) hangs: Ray rebuilds the project on its
        workers without ``.git``, and the workers never start. Set
        ``RAY_ENABLE_UV_RUN_RUNTIME_ENV=0`` or start the driver with
        ``python``. See "A job with ``RayExecutor`` hangs and its tasks
        never start" in the troubleshooting page.
    """

    SUPPORTED_TYPES: frozenset[str] = frozenset({PYTHON_FUNCTION.type_id})

    def __init__(
        self,
        *,
        ray_address: str | None = None,
        runtime_env: dict[str, Any] | None = None,
        num_cpus: int | None = None,
        num_gpus: int | None = None,
        resources: dict[str, float] | None = None,
        native_threads_per_worker: int | None = None,
        **ray_remote_opts: Any,
    ) -> None:
        """Create a RayExecutor.

        Args:
            ray_address: Address of the Ray cluster to connect to (e.g.
                ``"ray://host:10001"``).  If ``None`` and Ray is not yet
                initialised, ``ray.init()`` is called without an address,
                which starts a local cluster.
            runtime_env: Runtime environment configuration passed to
                ``ray.init()``.  Supports ``py_modules`` (as module
                objects or paths), ``pip``, ``working_dir``, ``env_vars``,
                etc. Applied to the Ray job at initialization.
            num_cpus: Number of CPUs to request per remote task.  Passed
                directly to ``ray.remote(num_cpus=...)``.
            num_gpus: Number of GPUs to request per remote task.  Passed
                directly to ``ray.remote(num_gpus=...)``.
            resources: Custom resource requirements dict forwarded to
                ``ray.remote(resources=...)``.
            native_threads_per_worker: Positive thread limit supplied to native
                libraries in Ray workers through their startup environment.
                Overrides the corresponding job environment variables for this
                executor's tasks. ``None`` uses Ray's existing behavior.
            **ray_remote_opts: Any additional keyword arguments accepted by
                ``ray.remote()`` (e.g. ``memory``, ``max_calls``,
                ``accelerator_type``).
        """
        if native_threads_per_worker is not None and (
            type(native_threads_per_worker) is not int or native_threads_per_worker < 1
        ):
            raise ValueError(
                "native_threads_per_worker must be a positive integer or None"
            )

        try:
            import ray  # noqa: F401
        except ImportError as exc:
            raise ImportError(
                "RayExecutor requires the 'ray' package. "
                "Install it with: pip install ray"
            ) from exc

        self._ray_address = ray_address
        self._runtime_env = runtime_env
        self._native_threads_per_worker: int | None = native_threads_per_worker

        # Collect all remote opts into a single dict so that arbitrary Ray
        # options (memory, max_calls, accelerator_type, label_selector, …)
        # can be passed through without hardcoding each one.
        self._remote_opts: dict[str, Any] = {}
        if num_cpus is not None:
            self._remote_opts["num_cpus"] = num_cpus
        if num_gpus is not None:
            self._remote_opts["num_gpus"] = num_gpus
        if resources is not None:
            self._remote_opts["resources"] = resources
        self._remote_opts.update(ray_remote_opts)

        # Cache for Ray remote-function objects keyed by normalised remote opts.
        # The capture wrapper closure has identical bytecode for every call, so
        # it only needs to be remotized once per distinct option set.
        self._remote_fn_cache: dict[Any, Any] = {}
        # Lock guards cache population under concurrent execute_callable() calls
        # (supports_concurrent_execution = True, so callers may use threads).
        self._remote_fn_cache_lock = threading.Lock()

    def _ensure_ray_initialized(self) -> None:
        """Initialize Ray if it has not been initialized yet.

        Also registers a cloudpickle dispatch for ``logging.Logger`` so that
        user functions referencing loggers can be sent to Ray workers that
        do not have orcapod installed.

        By default cloudpickle serializes Logger instances by value, which
        traverses the parent chain to the root logger.  After
        ``install_capture_streams()`` the root logger has a
        ``ContextVarLoggingHandler`` from ``orcapod``.  Workers without
        orcapod cannot deserialize that class.

        Registering loggers as ``(logging.getLogger, (name,))`` is the
        correct semantic — loggers are name-keyed singletons — and produces
        no orcapod dependency in the pickled bytes.
        """
        import logging
        import ray

        global _cloudpickle_dispatch_registered
        if not _cloudpickle_dispatch_registered:
            try:
                import cloudpickle

                def _pickle_logger(lgr: logging.Logger) -> tuple:
                    # Root logger has name "root" but must be fetched as ""
                    name = "" if isinstance(lgr, logging.RootLogger) else lgr.name
                    return logging.getLogger, (name,)

                if logging.Logger not in cloudpickle.CloudPickler.dispatch:
                    cloudpickle.CloudPickler.dispatch[logging.Logger] = _pickle_logger
                if logging.RootLogger not in cloudpickle.CloudPickler.dispatch:
                    cloudpickle.CloudPickler.dispatch[logging.RootLogger] = (
                        _pickle_logger
                    )
                _cloudpickle_dispatch_registered = True
            except (ImportError, AttributeError, KeyError):
                pass  # cloudpickle not available or API changed — best effort

        if not ray.is_initialized():
            init_kwargs: dict[str, Any] = {}
            if self._ray_address is not None:
                init_kwargs["address"] = self._ray_address
            if self._runtime_env is not None:
                init_kwargs["runtime_env"] = self._runtime_env
            ray.init(**init_kwargs)

    @property
    def executor_type_id(self) -> str:
        return "ray.v0"

    def supported_function_type_ids(self) -> frozenset[str]:
        return self.SUPPORTED_TYPES

    @property
    def supports_concurrent_execution(self) -> bool:
        return True

    def _build_remote_opts(self) -> dict[str, Any]:
        """Return Ray task options including the worker environment overrides."""
        opts = dict(self._remote_opts)
        if self._native_threads_per_worker is not None:
            limit = str(self._native_threads_per_worker)
            # Ray merges task env_vars key by key into the job runtime environment.
            opts["runtime_env"] = {
                "env_vars": dict.fromkeys(_NATIVE_THREAD_ENV_VARS, limit)
            }
        return opts

    def return_container_options(self, container: type) -> dict[str, object]:
        """Request that the Ray worker check the output container before transport."""
        return {"return_container": container}

    def execute_callable(
        self,
        fn: Callable[..., Any],
        kwargs: dict[str, Any],
        executor_options: dict[str, Any] | None = None,
        *,
        logger: DataExecutionLoggerProtocol | None = None,
    ) -> Any:
        """Execute *fn* on the Ray cluster with fd-level I/O capture.

        The capture wrapper is serialized by bytecode (not module reference) so
        the Ray cluster workers do not need ``orcapod`` installed.

        On success, returns the raw result and records captured I/O to *logger*.
        On failure, the worker raises a ``_CapturedTaskError`` which Ray
        propagates via ``RayTaskError``.  The driver extracts the captured I/O,
        records it to *logger*, and re-raises the **original** user exception
        so that Ray's error handling (retries, etc.) is not disrupted.

        If the executor options request a container check, the worker checks
        the result before serializing it and the driver reports a mismatch.
        """
        import ray

        ref = self._submit_callable(ray, fn, kwargs, executor_options)

        try:
            # This is one reference to a capture-wrapper response.
            response = cast(CaptureResponse, cast(object, ray.get(ref)))
        except Exception as exc:
            handled = self._handle_worker_error(exc, logger)
            if handled is exc:
                raise
            raise handled from exc

        return self._read_response(response, logger)

    async def async_execute_callable(
        self,
        fn: Callable[..., Any],
        kwargs: dict[str, Any],
        executor_options: dict[str, Any] | None = None,
        *,
        logger: DataExecutionLoggerProtocol | None = None,
    ) -> Any:
        """Async counterpart of `execute_callable`."""
        import ray

        ref = self._submit_callable(ray, fn, kwargs, executor_options)

        try:
            # In Ray client mode (ray://) ClientObjectRef.future() returns a
            # concurrent.futures.Future which cannot be directly awaited.
            # asyncio.wrap_future() handles both Future types correctly.
            response = await asyncio.wrap_future(ref.future())
        except Exception as exc:
            handled = self._handle_worker_error(exc, logger)
            if handled is exc:
                raise
            raise handled from exc

        return self._read_response(response, logger)

    def _submit_callable(
        self,
        ray: Any,
        fn: Callable[..., Any],
        kwargs: dict[str, Any],
        executor_options: dict[str, Any] | None,
    ) -> Any:
        """Dispatch the capture wrapper with the optional return check."""
        self._ensure_ray_initialized()
        remote_fn = self._get_remote_fn(ray, fn.__name__).options(name=fn.__name__)
        return_container = (executor_options or {}).get("return_container")
        if return_container is None:
            return remote_fn.remote(fn, kwargs)
        return remote_fn.remote(fn, kwargs, return_container)

    def _read_response(
        self, response: CaptureResponse, logger: DataExecutionLoggerProtocol | None
    ) -> Any:
        """Record captured I/O and decode the worker's result or container mismatch."""
        raw, stdout_log, stderr_log, python_logs, *mismatch = response
        self._record_success(stdout_log, stderr_log, python_logs, logger)
        if mismatch:
            raise UnexpectedOutputContainer(mismatch[0])
        return raw

    def _get_remote_fn(self, ray: Any, fn_name: str) -> Any:
        """Return a cached Ray remote wrapper for the capture closure.

        The capture wrapper is created with ``fn_name`` so that Ray's
        metrics and dashboard report the original function name instead
        of the generic ``_capture``.  Wrappers are cached per distinct
        ``(remote_opts, fn_name)`` pair.

        A ``threading.Lock`` guards population so that concurrent calls
        (``supports_concurrent_execution = True``) never redundantly call
        ``ray.remote()`` for the same option set.
        """
        opts = self._build_remote_opts()
        cache_key = (self._normalize_opts(opts), fn_name)
        if cache_key not in self._remote_fn_cache:
            with self._remote_fn_cache_lock:
                # Double-checked: another thread may have filled the slot
                # while we waited for the lock.
                if cache_key not in self._remote_fn_cache:
                    wrapper = make_capture_wrapper(name=fn_name)
                    self._remote_fn_cache[cache_key] = (
                        ray.remote(**opts)(wrapper) if opts else ray.remote(wrapper)
                    )
        return self._remote_fn_cache[cache_key]

    @staticmethod
    def _normalize_opts(value: Any) -> Any:
        """Recursively normalize option values to produce stable cache keys.

        Dicts with different insertion orders but identical contents
        (common for ``resources`` / ``runtime_env``) produce the same key.
        """
        if isinstance(value, dict):
            return tuple(
                (k, RayExecutor._normalize_opts(v)) for k, v in sorted(value.items())
            )
        if isinstance(value, (list, tuple)):
            return tuple(RayExecutor._normalize_opts(v) for v in value)
        if isinstance(value, set):
            return tuple(
                sorted((RayExecutor._normalize_opts(v) for v in value), key=repr)
            )
        return value

    @staticmethod
    def _record_success(
        stdout_log: str,
        stderr_log: str,
        python_logs: str,
        logger: DataExecutionLoggerProtocol | None,
    ) -> None:
        """Record a successful execution to the logger."""
        if logger is None:
            return
        logger.record(
            stdout_log=stdout_log,
            stderr_log=stderr_log,
            python_logs=python_logs,
            traceback=None,
            success=True,
        )

    @staticmethod
    def _handle_worker_error(
        exc: Exception,
        logger: DataExecutionLoggerProtocol | None,
    ) -> Exception:
        """Extract captured I/O from a worker error, record it, and return the exception to raise.

        The worker's ``_CapturedTaskError`` is wrapped by Ray in a
        ``RayTaskError``.  We reach through to get the captured output
        and the original user exception, then return it so the caller
        can raise with proper chaining.

        If the exception is not from our wrapper (e.g. a Ray system error),
        it is returned as-is.
        """
        # Ray wraps worker exceptions: exc.cause is the _CapturedTaskError
        task_err = getattr(exc, "cause", None)
        if task_err is not None and hasattr(task_err, "captured_stdout_log"):
            if logger is not None:
                logger.record(
                    stdout_log=task_err.captured_stdout_log,
                    stderr_log=task_err.captured_stderr_log,
                    python_logs=task_err.captured_python_logs,
                    traceback=task_err.captured_traceback,
                    success=False,
                )
            return task_err.cause
        # Not our wrapper error (Ray system error, etc.) — return as-is
        return exc

    def with_options(self, **opts: Any) -> RayExecutor:
        """Return a new ``RayExecutor`` with the given options merged in.

        The returned executor inherits ``ray_address``, ``runtime_env``, and
        ``native_threads_per_worker`` unless overridden. Other opts are passed
        through to Ray (e.g. ``num_cpus``, ``memory``, ``label_selector``).
        Node-level opts override pipeline-level defaults.
        """
        merged = {**self._remote_opts, **opts}
        _ = merged.setdefault(
            "native_threads_per_worker", self._native_threads_per_worker
        )
        # Pop constructor-level keys so they don't collide with the explicit
        # keyword arguments below.
        ray_address = merged.pop("ray_address", self._ray_address)
        runtime_env = merged.pop("runtime_env", self._runtime_env)
        return RayExecutor(
            ray_address=ray_address,
            runtime_env=runtime_env,
            **merged,
        )

    def get_executor_data(self) -> dict[str, Any]:
        executor_data = super().get_executor_data()
        executor_data.update(
            {
                "ray_address": self._ray_address or "auto",
                "remote_opts": self._remote_opts,
                "runtime_env": self._runtime_env is not None,
            }
        )
        return executor_data

    def get_executor_data_schema(self) -> Schema:
        """Schema reflecting actual return types of ``get_executor_data``.

        Note: ``remote_opts`` values are ``Any`` (ints, nested dicts, etc.)
        but the DataFunction layer stringifies them into ``dict[str, str]``
        before storage. The schema here describes the pre-stringification
        executor output.
        """
        return Schema(
            {
                "executor_type": str,
                "ray_address": str,
                "remote_opts": dict[str, Any],
                "runtime_env": bool,
            }
        )
