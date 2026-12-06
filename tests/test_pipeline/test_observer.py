"""Tests for ExecutionObserverProtocol, NoOpObserver, and NoOpLogger."""

from __future__ import annotations

import pytest

from orcapod.pipeline.observer import NoOpLogger, NoOpObserver, _NOOP_LOGGER
from orcapod.protocols.observability_protocols import (
    ExecutionObserverProtocol,
    DataExecutionLoggerProtocol,
)


class TestNoOpObserver:
    """NoOpObserver satisfies the protocol and does nothing."""

    def test_satisfies_protocol(self):
        observer = NoOpObserver()
        assert isinstance(observer, ExecutionObserverProtocol)

    def test_on_run_start_noop(self):
        NoOpObserver().on_run_start("run-123")

    def test_on_run_end_noop(self):
        NoOpObserver().on_run_end("run-123")

    def test_on_node_start_noop(self):
        NoOpObserver().on_node_start("label", "hash")

    def test_on_node_end_noop(self):
        NoOpObserver().on_node_end("label", "hash")

    def test_on_data_start_noop(self):
        NoOpObserver().on_data_start("label", None, None)  # type: ignore[arg-type]

    def test_on_data_end_noop(self):
        NoOpObserver().on_data_end("label", None, None, None, cached=False)  # type: ignore[arg-type]

    def test_on_data_crash_noop(self):
        NoOpObserver().on_data_crash("label", None, None, RuntimeError("boom"))  # type: ignore[arg-type]

    def test_create_data_logger_returns_noop(self):
        logger = NoOpObserver().create_data_logger(None, None)  # type: ignore[arg-type]
        assert logger is _NOOP_LOGGER

    def test_create_data_logger_satisfies_protocol(self):
        logger = NoOpObserver().create_data_logger(None, None)  # type: ignore[arg-type]
        assert isinstance(logger, DataExecutionLoggerProtocol)

    def test_contextualize_returns_self(self):
        obs = NoOpObserver()
        assert obs.contextualize("hash", "label") is obs


class TestNoOpLogger:
    """NoOpLogger satisfies the protocol and discards everything."""

    def test_satisfies_protocol(self):
        assert isinstance(NoOpLogger(), DataExecutionLoggerProtocol)

    def test_record_noop(self):
        NoOpLogger().record(stdout="hello", success=True)

    def test_noop_logger_singleton_identity(self):
        # The singleton returned by create_data_logger is always the same object.
        obs = NoOpObserver()
        l1 = obs.create_data_logger(None, None)  # type: ignore[arg-type]
        l2 = obs.create_data_logger(None, None)  # type: ignore[arg-type]
        assert l1 is l2


@pytest.mark.parametrize("orchestrator", ["sync", "async"])
def test_fail_fast_keeps_the_row_error_when_crash_and_run_end_observers_interrupt(
    orchestrator: str,
) -> None:
    """Preserve one row error through both the crash and run-end hooks."""
    from orcapod import PipelineJob, function_pod
    from orcapod.databases import InMemoryArrowDatabase
    from orcapod.pipeline import AsyncPipelineOrchestrator, SyncPipelineOrchestrator
    from orcapod.protocols.core_protocols import DataProtocol, TagProtocol
    from orcapod.sources import DictSource

    original = ValueError("function failed")
    observed: list[str] = []

    class ObserverInterrupt(BaseException):
        """A cleanup observer failure outside the Exception hierarchy."""

    class Observer(NoOpObserver):
        def on_data_crash(
            self,
            node_label: str,
            tag: TagProtocol,
            data: DataProtocol,
            error: Exception,
        ) -> None:
            """Interrupt the crash report while the row error is propagating."""
            observed.append("crash")
            raise ObserverInterrupt("crash observer interrupted")

        def on_run_end(self, run_id: str) -> None:
            """Interrupt run-end reporting after the node failed."""
            observed.append("run end")
            raise ObserverInterrupt("run-end observer interrupted")

    @function_pod(output_keys="result")
    def fail(value: int) -> int:
        """Fail with the original exception on the only input."""
        raise original

    job = PipelineJob(name="observer-cascade", database=InMemoryArrowDatabase())
    with job:
        fail.pod(DictSource([{"value": 1}]), label="fail")
    cls = (
        AsyncPipelineOrchestrator
        if orchestrator == "async"
        else SyncPipelineOrchestrator
    )
    with pytest.raises(ValueError) as raised:
        job.run(orchestrator=cls(error_policy="fail_fast"), observer=Observer())
    assert raised.value is original
    assert observed == ["crash", "run end"]
    assert any("crash observer interrupted" in note for note in original.__notes__)
    assert any("run-end observer interrupted" in note for note in original.__notes__)


@pytest.mark.parametrize("orchestrator", ["sync", "async"])
def test_successful_run_reports_its_end_observer_error_inside_a_caller_except(
    orchestrator: str,
) -> None:
    """Keep a caller's unrelated exception outside the run's failure handling."""
    from orcapod import PipelineJob, function_pod
    from orcapod.databases import InMemoryArrowDatabase
    from orcapod.pipeline import AsyncPipelineOrchestrator, SyncPipelineOrchestrator
    from orcapod.sources import DictSource

    observer_error = RuntimeError("run end failed")

    class Observer(NoOpObserver):
        def on_run_end(self, run_id: str) -> None:
            """Fail after an otherwise successful run."""
            raise observer_error

    @function_pod(output_keys="result")
    def identity(value: int) -> int:
        """Complete the job's only row."""
        return value

    job = PipelineJob(name="observer-end", database=InMemoryArrowDatabase())
    with job:
        identity.pod(DictSource([{"value": 1}]), label="identity")
    cls = (
        AsyncPipelineOrchestrator
        if orchestrator == "async"
        else SyncPipelineOrchestrator
    )
    try:
        raise ValueError("handled by caller")
    except ValueError:
        with pytest.raises(RuntimeError) as raised:
            job.run(orchestrator=cls(), observer=Observer())
    assert raised.value is observer_error
