"""A job node refuses every use once its job is marked (ITL-2210).

``RefusesWhenJobMarked`` is mixed into every job node base (``SourceJobNode``
and ``RunHoldingNode``, which ``FunctionJobNode``, ``OperatorJobNode`` and
``SideEffectJobNode`` mix in). Each subclass has every public method and property
setter guarded (``utils.marked_job_guard.refuse_public_members``): runs,
executions, reads, stored-record reads, attachments, setters and the stream
conveniences all refuse while the node's job is marked. Only
``JOB_NODE_INSPECTION`` is left unguarded: members that read no data and change
nothing.
"""

from __future__ import annotations

from typing import Any, ClassVar

from orcapod.utils.marked_job_guard import MarkableJobProtocol, refuse_public_members

# The public members of a job node that a marked job still answers: identity,
# schema, labels and in-memory run flags. They read no data and change nothing.
# Property getters are attribute reads and are not guarded either; property
# setters always are. Class and static methods use no node and are not guarded.
JOB_NODE_INSPECTION: frozenset[str] = frozenset(
    {
        "arrow_schema",
        "computed_label",
        "content_hash",
        "declared_data_tags",
        "held_row_count",
        "holds_current_run",
        "identity_structure",
        "keys",
        "name_chain",
        "node_hash",
        "output_schema",
        "pipeline_hash",
        "pipeline_identity_structure",
        "saved_type_texts",
        "source_chain",
        "updated_since",
    }
)

READ = "read a node of"
CHANGE = "change a node of"
RUN = "run"

# Methods that change a node, or run or execute it; every other guarded method
# reads it (its rows, its stored records, or streams built over it).
_CHANGES = frozenset(
    {"add_pipeline_record", "attach_databases", "clear_cache", "set_ephemeral_database"}
)
_RUNS = frozenset(
    {"async_execute", "async_execute_batches", "execute", "execute_data", "run"}
)


def job_node_action(name: str) -> str:
    """The action a refused job node method's message names.

    Args:
        name: The method's name.

    Returns:
        "run", "change a node of" or "read a node of".
    """
    if name in _RUNS:
        return RUN
    if name in _CHANGES:
        return CHANGE
    return READ


def job_node_setter_action(name: str) -> str:
    """The action a refused job node property setter's message names.

    Args:
        name: The property's name.

    Returns:
        "change a slot binding of" for a slot's ``bound_source``, as the job's own
        binding transaction says it; "change a node of" otherwise.
    """
    return "change a slot binding of" if name == "bound_source" else CHANGE


def refuse_if_job_marked(node: RefusesWhenJobMarked, action: str) -> None:
    """Refuse ``action`` on ``node`` when its owning job is marked.

    Args:
        node: A job node.
        action: What is refused, as the message says it.

    Raises:
        RuntimeError: If the node's job is marked (``MarkableJobProtocol``).
    """
    job = node._owning_job()  # pyright: ignore[reportPrivateUsage]  # the guard's one lookup
    if job is not None:
        job._refuse_use_if_interrupted(action)  # pyright: ignore[reportPrivateUsage]  # the job's one mark


class RefusesWhenJobMarked:
    """Mixin of the job node bases: every public use refuses on a marked job.

    A subclass answers ``_owning_job``; ``__init_subclass__`` guards its public
    members, inherited ones included, except ``_INSPECTION``.
    """

    _INSPECTION: ClassVar[frozenset[str]] = JOB_NODE_INSPECTION

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        refuse_public_members(
            cls,
            inspection=cls._INSPECTION,
            action_of=job_node_action,
            setter_action_of=job_node_setter_action,
            guard=refuse_if_job_marked,
        )

    def _owning_job(self) -> MarkableJobProtocol | None:
        """The job that owns this node, or ``None`` outside any job."""
        raise NotImplementedError
