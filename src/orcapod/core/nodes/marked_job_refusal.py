"""A job node refuses every use once its job is marked (ITL-2210).

``RefusesWhenJobMarked`` is mixed into every job node base (``SourceJobNode``
and ``RunHoldingNode``, which ``FunctionJobNode``, ``OperatorJobNode`` and
``SideEffectJobNode`` mix in). Every public method and property setter of these
nodes, the inherited stream conveniences included, calls
``_refuse_if_job_marked`` as its first statement: runs, executions, reads,
stored-record reads, attachments, setters and the stream conveniences all refuse
while the node's job is marked. Only ``JOB_NODE_INSPECTION`` does not: members
that read no data and change nothing. A test calls every public member of every
library job node class on a marked job, so a member added without the check
fails it. A user subclass that adds its own public methods calls the check in
them itself.
"""

from __future__ import annotations

from orcapod.utils.marked_job_guard import JobMarkCheck, MarkableJobProtocol

# The public members of a job node that a marked job still answers: identity,
# schema, labels and in-memory run flags. They read no data and change nothing.
# Property getters are attribute reads and are not checked either; property
# setters always are. Class and static methods use no node and are not checked.
JOB_NODE_INSPECTION: frozenset[str] = frozenset(
    {
        "arrow_schema",
        "compute_instance_id",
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


class RefusesWhenJobMarked(JobMarkCheck):
    """Mixin of the job node bases: every public use refuses on a marked job.

    A subclass answers ``_owning_job``. Each public method and property setter of
    a job node calls ``_refuse_if_job_marked`` first, except
    ``JOB_NODE_INSPECTION``; a user subclass adding public methods is responsible
    for calling it in them.
    """

    def _refuse_if_job_marked(self, action: str) -> None:
        """Refuse ``action`` on this node when its owning job is marked.

        Args:
            action: What is refused, as the message says it.

        Raises:
            RuntimeError: If the node's job is marked (``MarkableJobProtocol``),
                unless the calling thread runs an uninterrupted operation of it.
        """
        job = self._owning_job()
        if job is not None:
            job._refuse_use_if_interrupted(action)  # pyright: ignore[reportPrivateUsage]  # the job's one mark

    def _owning_job(self) -> MarkableJobProtocol | None:
        """The job that owns this node, or ``None`` outside any job."""
        raise NotImplementedError
