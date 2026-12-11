"""Test native thread settings through the public Ray executor interface."""

import asyncio
import os

import pytest

from orcapod.core.executors.ray import RayExecutor

THREAD_VARIABLES = (
    "OMP_NUM_THREADS",
    "OPENBLAS_NUM_THREADS",
    "MKL_NUM_THREADS",
    "BLIS_NUM_THREADS",
    "VECLIB_MAXIMUM_THREADS",
    "NUMEXPR_NUM_THREADS",
)
JOB_VARIABLE = "ORCAPOD_TEST_RAY_JOB_ENV"


@pytest.mark.integration
def test_ray_worker_sees_the_executor_thread_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Both calls apply the limit at worker startup in an existing Ray session."""
    pytest.importorskip("ray")
    import ray
    from ray._private import ray_constants

    # Ray reads the opt-out at import time. Disable uv propagation just for this
    # cluster so workers use the test venv and do not rebuild a copy without .git.
    monkeypatch.setattr(ray_constants, "RAY_ENABLE_UV_RUN_RUNTIME_ENV", False)
    monkeypatch.setenv("OPENBLAS_NUM_THREADS", "9")
    _ = ray.init(
        address="local",
        num_cpus=2,
        include_dashboard=False,
        object_store_memory=100 * 1024**2,
        runtime_env={
            "env_vars": {**dict.fromkeys(THREAD_VARIABLES, "8"), JOB_VARIABLE: "kept"}
        },
    )

    def read_environment(names: tuple[str, ...]) -> dict[str, str | None]:
        """Read the requested environment variables inside the worker process."""
        return {name: os.environ.get(name) for name in names}

    try:
        limited = RayExecutor(native_threads_per_worker=1)
        for executor, expected_limit in (
            (limited, "1"),
            (limited.with_options(num_cpus=2), "1"),
            (limited.with_options(native_threads_per_worker=2), "2"),
            (limited.with_options(native_threads_per_worker=None), "8"),
            (RayExecutor(), "8"),
        ):
            expected = {
                **dict.fromkeys(THREAD_VARIABLES, expected_limit),
                JOB_VARIABLE: "kept",
            }
            assert (
                executor.execute_callable(
                    read_environment, {"names": (JOB_VARIABLE, *THREAD_VARIABLES)}
                )
                == expected
            )
            assert (
                asyncio.run(
                    executor.async_execute_callable(
                        read_environment,
                        {"names": (*reversed(THREAD_VARIABLES), JOB_VARIABLE)},
                    )
                )
                == expected
            )
        assert os.environ["OPENBLAS_NUM_THREADS"] == "9"
    finally:
        ray.shutdown()


@pytest.mark.parametrize("invalid_limit", [0, -1, True])
def test_ray_refuses_invalid_native_thread_limits(invalid_limit: int) -> None:
    """Reject invalid limits before submitting any work."""
    pytest.importorskip("ray")
    with pytest.raises(ValueError, match="native_threads_per_worker"):
        _ = RayExecutor(native_threads_per_worker=invalid_limit)
