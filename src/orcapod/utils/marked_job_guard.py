"""The check every public member of a job node asks first (ITL-2210).

Developer decision INTERRUPT-B (ITL-2210): an operation that changes a job (a bind,
a compile, a setter, a template import, a recording) and is interrupted leaves the
job marked, and a marked job is unusable: it is rebuilt. Each public method and
property setter of a job node calls ``_refuse_if_job_marked`` as its first
statement (in an ``async def`` or a generator, the first statement of its body, so
the check runs when the work starts). The stream bases answer it with nothing
(``JobMarkCheck``); the job node bases ask their job (``RefusesWhenJobMarked``).
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Protocol

# Whether the calling context answers an inspection member (``marked_job_inspection``).
_INSPECTING: ContextVar[bool] = ContextVar(
    "orcapod_marked_job_inspection", default=False
)


@contextmanager
def marked_job_inspection() -> Iterator[None]:
    """A block in which a marked job's mark refuses no use (ITL-2210).

    The inspection members of a job and its nodes (schemas, identities, labels, the
    in-memory run flags, the diagram) read no data and change nothing, so a marked
    job still answers them; what they reach on the way (a slot's binding, the live
    binding walk) runs in this block. Operations (``_refuse_if_interrupted``)
    refuse in it as anywhere.

    Yields:
        Nothing.
    """
    token = _INSPECTING.set(True)
    try:
        yield
    finally:
        _INSPECTING.reset(token)


def inspecting_marked_job() -> bool:
    """Whether the calling context is inside ``marked_job_inspection``."""
    return _INSPECTING.get()


class MarkableJobProtocol(Protocol):
    """A job whose interrupted operations mark it unusable (ITL-2210).

    The job nodes reach their owning job through this protocol, so a node module
    imports no pipeline module to refuse a use of a marked job. It is defined
    here, in a module that imports nothing of Orcapod: the package
    ``orcapod.protocols`` imports the side-effect module, which mixes in the
    node check.
    """

    def _refuse_if_interrupted(self, action: str) -> None:
        """Refuse ``action`` once an interruption marked the job.

        Args:
            action: What is refused, as the message says it ("run").

        Raises:
            RuntimeError: If the job is marked.
        """
        ...

    def _refuse_use_if_interrupted(self, action: str) -> None:
        """Refuse ``action`` on the job's nodes once an interruption marked the job.

        Args:
            action: What is refused, as the message says it ("read a node of").

        Raises:
            RuntimeError: If the job is marked, unless the calling thread is running
                one of the job's operations that has not been interrupted.
        """
        ...


class JobMark:
    """A job's mark: the operation an interruption marked it in, while it stands.

    One per job. An operation that marks the unmarked job sets ``operation``
    (a new ``episode``) and clears it when it completes. The job's nodes and slots
    hold the mark itself, not only a weak reference to the job, so they keep
    refusing once the job is gone; a slot an operation released holds the mark
    and that operation's episode, and refuses while that episode's mark stands
    (ITL-2210). The mark answers the refusals itself then
    (``MarkableJobProtocol``): no operation of a job that is gone is in progress.
    """

    __slots__ = ("episode", "job_name", "operation")

    def __init__(self, job_name: object) -> None:
        """Make the unmarked mark of the job named ``job_name``.

        Args:
            job_name: The name of the job, as a refusal names it.
        """
        self.job_name: object = job_name
        self.operation: str | None = None
        self.episode = 0

    def stands(self, episode: int | None = None) -> bool:
        """Whether the job is marked, by the operation of ``episode`` when given.

        Args:
            episode: An ``episode`` read while an operation ran, or ``None`` for any.

        Returns:
            Whether the mark stands (for that operation).
        """
        return self.operation is not None and episode in (None, self.episode)

    def _refuse_if_interrupted(self, action: str) -> None:
        """Refuse ``action`` while the mark stands.

        Args:
            action: What is refused, as the message says it ("compile", "run").

        Raises:
            RuntimeError: If the mark stands, naming the interrupted operation.
        """
        if self.operation is None:
            return
        raise RuntimeError(
            f"Cannot {action} job {self.job_name!r}: it was interrupted while "
            f"{self.operation}, so its graph, bindings or databases may be partly "
            "changed. Rebuild it (PipelineJob.load(...) or run the script again); "
            "stored results are unaffected."
        )

    def _refuse_use_if_interrupted(self, action: str) -> None:
        """As ``_refuse_if_interrupted``: no operation of the job is in progress.

        Args:
            action: What is refused, as the message says it ("read a node of").

        Raises:
            RuntimeError: If the mark stands, naming the interrupted operation,
                outside ``marked_job_inspection``.
        """
        if not inspecting_marked_job():
            self._refuse_if_interrupted(action)


class JobMarkCheck:
    """The check a public member of a stream, source slot or node asks first.

    Outside a job there is nothing to refuse; a job node base overrides it
    (``core.nodes.marked_job_refusal.RefusesWhenJobMarked``).
    """

    def _refuse_if_job_marked(self, action: str) -> None:
        """Refuse ``action`` when this belongs to a job an interruption marked.

        Args:
            action: What is refused, as the message says it ("read a node of").
        """
