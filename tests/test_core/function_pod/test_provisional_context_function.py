"""Only function pods configured to receive the invocation context are provisional."""

from __future__ import annotations

import subprocess
import sys
import warnings
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

from orcapod import PipelineJob, function_pod, side_effect_function_pod
from orcapod.core.data_function import CachedDataFunction, PythonDataFunction
from orcapod.core.function_pod import FunctionPod
from orcapod.databases import DeltaTableDatabase
from orcapod.errors import ProvisionalHashWarning
from orcapod.invocation import InvocationContext
from orcapod.pipeline import Pipeline
from orcapod.sources import DictSource
from orcapod.utils.provisional import (
    recording_provisional_uses,
    reset_provisional_use_warnings,
)

NAME = "FunctionPod with a context argument"
WARNING = (
    "A function pod with a context argument is provisional. Its identity, when it is "
    "called, and where its results are stored may change in a later version. Stored "
    "tables at this pod and downstream may move, and a side effect may be repeated "
    "once after an upgrade."
)


def _compute(x: int, ctx: InvocationContext) -> int:
    """A function whose context can be supplied by the pod."""
    assert isinstance(ctx, InvocationContext)
    return x + 1


def _plain(x: int) -> int:
    """A function without a context parameter."""
    return x + 1


@pytest.fixture
def fresh_process() -> Iterator[None]:
    reset_provisional_use_warnings()
    yield
    reset_provisional_use_warnings()


def _save(root: Path, *, contextual: bool) -> tuple[Path, Path]:
    root.mkdir()
    job = PipelineJob(name="example", database=DeltaTableDatabase(root / "store"))
    pod = (
        FunctionPod.from_fn(_compute, output_keys="y", ctx_arg_name="ctx")
        if contextual
        else FunctionPod.from_fn(_plain, output_keys="y")
    )
    with job:
        _ = pod(DictSource([{"x": 1}], source_id="input"), label="step")
    job_path, blueprint_path = root / "job.json", root / "blueprint.json"
    job.save(job_path)
    job.compiled_pipeline.save(blueprint_path)
    return job_path, blueprint_path


@pytest.mark.filterwarnings(
    "ignore:A function pod with a context argument is provisional:orcapod.errors.ProvisionalHashWarning"
)
@pytest.mark.usefixtures("fresh_process")
@pytest.mark.parametrize(
    "first",
    [
        "constructor",
        "from_fn",
        "decorator",
        "legacy_decorator",
        "data_function",
        "job",
        "blueprint",
    ],
)
def test_context_function_routes_share_a_once_per_process_warning(
    tmp_path: Path, first: str
) -> None:
    job_path, blueprint_path = _save(tmp_path / "contextual", contextual=True)
    data_function = PythonDataFunction(_compute, output_keys="y")
    routes: dict[str, Callable[[], object]] = {
        "constructor": lambda: FunctionPod(
            data_function,  # pyright: ignore[reportArgumentType]  # PythonDataFunction works at runtime; its protocol typing is incomplete.
            ctx_arg_name="ctx",
        ),
        "from_fn": lambda: FunctionPod.from_fn(
            _compute, output_keys="y", ctx_arg_name="ctx"
        ),
        "decorator": lambda: function_pod(output_keys="y", ctx_arg="ctx")(_compute),
        "legacy_decorator": lambda: side_effect_function_pod(_compute, output_keys="y"),
        "data_function": lambda: CachedDataFunction(
            data_function,  # pyright: ignore[reportArgumentType]  # PythonDataFunction works at runtime; its protocol typing is incomplete.
            DeltaTableDatabase(tmp_path / "result"),
            context_parameter="ctx",
        ),
        "job": lambda: PipelineJob.load(job_path),
        "blueprint": lambda: Pipeline.load(blueprint_path),
    }
    reset_provisional_use_warnings()
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", ProvisionalHashWarning)
        with recording_provisional_uses() as used:
            _ = routes[first]()
        assert used == {NAME}
        assert len(caught) == 1
        assert caught[0].filename == __file__
        for route in routes.values():
            with recording_provisional_uses() as used:
                _ = route()
            assert used == {NAME}
    assert [str(w.message) for w in caught] == [WARNING]


@pytest.mark.usefixtures("fresh_process")
def test_ordinary_functions_and_saved_graphs_are_not_provisional(
    tmp_path: Path,
) -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("error", ProvisionalHashWarning)
        with recording_provisional_uses() as used:
            _ = function_pod(output_keys="y")(_plain)
            job_path, blueprint_path = _save(tmp_path / "plain", contextual=False)
            _ = PipelineJob.load(job_path)
            _ = Pipeline.load(blueprint_path)
    assert used == set()


def test_importing_orcapod_does_not_warn() -> None:
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "import warnings; warnings.simplefilter('error'); import orcapod",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
