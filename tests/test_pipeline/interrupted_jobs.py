"""Shared checks for a job an interrupted operation left marked (ITL-2210).

Developer decision INTERRUPT-B: an operation that changes a job (a bind, a compile,
a setter, a template import, a recording) sets the job's mark before its first
change and clears it only when it completes. A marked job refuses every operation
for good; it is rebuilt with ``PipelineJob.load`` or by running its script again.
"""

from __future__ import annotations

import asyncio
import dis
import re
import tempfile
import threading
from contextlib import AbstractContextManager
from functools import cache
from pathlib import Path
from types import CodeType, FrameType

import pytest

from orcapod import PipelineJob
from orcapod.core.nodes.source_node import SourceJobNode
from orcapod.core.output_bindings import identity_lock
from orcapod.core.operators import SelectDataColumns
from orcapod.databases import InMemoryArrowDatabase
from orcapod.pipeline import PipelineRepository
from orcapod.types import NodeConfig


@cache
def _with_exits(code: CodeType) -> frozenset[int]:
    """The offsets where ``code`` leaves a ``with`` block normally.

    The exit loads ``None`` three times, then calls ``__exit__`` (Python 3.11 to
    3.13); the line event there is on the ``with`` line.
    """
    instructions = list(dis.get_instructions(code))
    return frozenset(
        first.offset
        for first, *rest in zip(instructions, instructions[1:], instructions[2:])
        if all(i.opname == "LOAD_CONST" and i.argval is None for i in (first, *rest))
    )


def can_stop_here(frame: FrameType) -> bool:
    """Whether a sweep may raise ``KeyboardInterrupt`` at ``frame``'s line event.

    Not where a ``with`` block is left normally: that line event comes after the
    body and before ``__exit__`` is called, outside the block's protected range,
    so an exception raised there skips ``__exit__`` and leaves, for one, a lock
    held (the process-wide ``identity_lock``, which then hangs the async
    orchestrator's thread). A ``KeyboardInterrupt`` from a signal cannot arrive
    there: Python checks for signals at calls and backward jumps only.
    """
    return frame.f_lasti not in _with_exits(frame.f_code)


def assert_no_lock_left_held() -> None:
    """Another thread can take ``identity_lock``: a stop left it free."""
    taken: list[bool] = []

    def take() -> None:
        taken.append(identity_lock.acquire(timeout=5))
        if taken[0]:
            identity_lock.release()

    thread = threading.Thread(target=take)
    thread.start()
    thread.join()
    assert taken == [True], "a stop left the identity lock held"


# Every operation that changes or uses a job, by the action its refusal names.
ACTIONS = (
    "compile",
    "bind",
    "record steps into",
    "record a step into",
    "apply a node config to",
    "change a slot binding of",
    "add a template to",
    "save",
    "publish",
    "run",
)


def refused(action: str, operation: str | None = None) -> str:
    """The refusal of ``action`` on a job interrupted while ``operation``.

    Args:
        action: The refused action, as the message says it ("compile", "run").
        operation: The interrupted operation ("compiling"); any when ``None``.

    Returns:
        A pattern for ``pytest.raises(..., match=...)``.
    """
    interrupted = ".+" if operation is None else re.escape(operation)
    return (
        f"Cannot {re.escape(action)} job .*: it was interrupted while "
        f"{interrupted}, so its graph, bindings or databases may be partly changed\\. "
        "Rebuild it \\(PipelineJob\\.load\\(\\.\\.\\.\\) or run the script again\\); "
        "stored results are unaffected\\."
    )


def marked(job: PipelineJob) -> bool:
    """Whether an interrupted operation marks ``job``.

    No public member reports the mark; a test reads it to tell a stop that fell
    before the operation's first change (no mark) from one after it.
    """
    return job._interrupted is not None  # pyright: ignore[reportPrivateUsage]  # the state under test


def refuses_every_operation(job: PipelineJob, operation: str | None = None) -> None:
    """Every operation on ``job`` refuses, naming ``operation``; nothing is written.

    Compile, bind, entering a recording block, recording a step, applying a node
    config, every slot's ``bound_source`` setter, a template import, save,
    publish, every run kind (``job.run``, ``run_async``, load-only) and every
    node's ``run`` (load-only too) are refused, and ``is_runnable`` is false for
    every node.

    Args:
        job: The interrupted job.
        operation: The interrupted operation the refusals name; any when ``None``.
    """

    def refuses(action: str) -> AbstractContextManager[object]:
        return pytest.raises(RuntimeError, match=refused(action, operation))

    assert marked(job)
    with refuses("compile"):
        job.compile()
    with refuses("bind"):
        job.bind()
    with refuses("bind"):
        job.bind(database=InMemoryArrowDatabase())
    with refuses("record steps into"):
        with job:
            pass
    nodes = list(job.nodes.values())
    if nodes:
        with refuses("record a step into"):
            job.record_operator_pod_invocation(
                SelectDataColumns(["unused"]), (nodes[0],)
            )
    with refuses("apply a node config to"):
        job.apply_node_config(NodeConfig())
    for node in nodes:
        if isinstance(node, SourceJobNode):
            with refuses("change a slot binding of"):
                node.bound_source = node.bound_source
    with tempfile.TemporaryDirectory() as folder:
        saved = Path(folder) / "job.json"
        with refuses("add a template to"):
            job.add_from_template(saved)
        with refuses("save"):
            job.save(saved)
        assert not saved.exists()
    repository = PipelineRepository(InMemoryArrowDatabase())
    with refuses("publish"):
        repository.publish(job)
    assert repository.list_pipelines() == []
    with refuses("run"):
        job.run()
    with refuses("run"):
        job.run(load_only=True)
    with refuses("run"):
        asyncio.run(job.run_async())
    for label, node in job.nodes.items():
        assert not job.is_runnable(label), label
        for load_only in (False, True):
            with refuses("run"):
                node.run(load_only=load_only)
    assert marked(job)
