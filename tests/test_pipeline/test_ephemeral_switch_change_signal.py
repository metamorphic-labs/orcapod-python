"""Every switch of the ephemeral database moves the node's change signal (ITL-2184).

Review item on PR 745 (ITL-2184), CodeRabbit review of 525c701: a switch cleared the
node with ``clear_cache()``, which sets its modified time to ``None``. A second
switch set it to ``None`` again, so a stored-result source that had already seen
``None`` took the node as unchanged and kept the rows it read before. Warmed on A,
switched to an empty B, back to A, then to B again: the source still presented A's
rows. A switch now moves the node's modified time to a new time, every time; the
same database changes nothing.
"""

from __future__ import annotations

import pytest

from orcapod.databases import InMemoryArrowDatabase

from .test_ephemeral_switch_drops_held_runs import EPHEMERAL, _switch, _warmed_job
from .test_result_reuse_itl_1503 import (
    _Counted,
    _ephemeral_node,
    _input,
    _result_ids,
    _run,
    _seed,
)


@pytest.mark.parametrize("setter", ["job", "node"])
@pytest.mark.parametrize("how", ["sync", "async"])
def test_a_stored_result_source_follows_three_switches(how: str, setter: str) -> None:
    """A, then B, then A, then B: after each check the source presents the rows of
    the database the node is on."""
    job, first = _warmed_job(how)
    second = InMemoryArrowDatabase()
    sources = {label: job.nodes[label].stored_source() for label in EPHEMERAL}
    for source in sources.values():
        assert source.as_table().num_rows == 3
    for database, rows in ((second, 0), (first, 3), (second, 0)):
        _switch(job, database, setter)
        for label, source in sources.items():
            source.check_for_new_data()
            assert source.as_table().num_rows == rows, (label, rows)


def test_each_switch_moves_the_modified_time() -> None:
    """Every change of database gives the node a new modified time, never ``None``;
    the same database keeps it."""
    job, first = _warmed_job("sync")
    second = InMemoryArrowDatabase()
    node = job.nodes["total"]
    seen = [node.last_modified]
    for database in (second, first, second):
        job.set_ephemeral_database(database)
        assert node.last_modified is not None
        assert node.last_modified not in seen
        seen.append(node.last_modified)
    job.set_ephemeral_database(second)
    assert node.last_modified == seen[-1]


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
def test_after_a_switch_the_job_s_own_result_database_still_serves(
    use_async: bool,
) -> None:
    """Review item on PR 745 (ITL-2184), CodeRabbit review of 525c701: the docs
    said a switched node loads from the new database only. A result the job's own
    result database holds is still served; only the previous ephemeral database
    is never read."""
    counted = _Counted()
    source = _input({"a": 1, "b": 2, "c": 3})
    persistent, first, second = (
        InMemoryArrowDatabase(),
        InMemoryArrowDatabase(),
        InMemoryArrowDatabase(),
    )
    _seed(persistent, counted, source, {"a", "b"})
    counted.calls.clear()
    node = _ephemeral_node(
        counted,
        source,
        pipeline=InMemoryArrowDatabase(),
        persistent=persistent,
        ephemeral=first,
    )
    assert len(_run(node, source, use_async)) == 3
    assert counted.calls == [3]
    node.set_ephemeral_database(second)
    counted.calls.clear()
    assert len(_run(node, source, use_async)) == 3
    # "a" and "b" come from the job's own result database; "c", held only by
    # the previous ephemeral database, is computed again into the new one.
    assert counted.calls == [3]
    assert len(_result_ids(second)) == 1
    assert len(_result_ids(first)) == 1
