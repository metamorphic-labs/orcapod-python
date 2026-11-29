"""Python equality and hashing for the streams and nodes used by golden jobs."""

from itertools import combinations

import pytest

from orcapod import PipelineJob
from orcapod.core.nodes.source_node import SourceJobNode
from orcapod.protocols.core_protocols import StreamProtocol
from tests.test_hashing.golden import cases


def test_equal_streams_in_golden_jobs_have_equal_python_hashes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Check job nodes, their original streams, and every upstream by occurrence."""
    jobs: list[PipelineJob] = []
    original_init = PipelineJob.__init__

    def record_job(self, *args, **kwargs) -> None:
        original_init(self, *args, **kwargs)
        jobs.append(self)

    streams: dict[int, StreamProtocol] = {}

    def collect(stream: StreamProtocol) -> None:
        if id(stream) in streams:
            return
        streams[id(stream)] = stream
        for upstream in stream.upstreams:
            collect(upstream)
        if isinstance(stream, SourceJobNode) and stream.bound_source is not None:
            collect(stream.bound_source)

    monkeypatch.setattr(PipelineJob, "__init__", record_job)
    cases.compute_group("pipeline")
    assert jobs
    for job in jobs:
        for node in job.nodes.values():
            collect(node)
    assert streams
    for a, b in combinations(streams.values(), 2):
        if a == b:
            assert hash(a) == hash(b), (a, b)
