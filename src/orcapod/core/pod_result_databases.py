"""The result databases a function node's own pods write on a cache miss.

A leaf module, read by the run's write scope (``pipeline.node_run``) and by a function
node that acquires its write locks before its function is called.
"""

from __future__ import annotations

from typing import Any


def pod_result_databases(node: Any) -> list[Any]:  # pyright: ignore[reportExplicitAny]  # any node kind
    """The result databases a function node's own pod writes on a cache miss.

    The result database of each pod the node's function pod is or wraps
    (``@function_pod(pod_cache_database=...)``), of each data function under them
    (``@function_pod(result_database=...)``), and the node's ephemeral result database
    (``set_ephemeral_database``, through the pod that writes it). Not the job's result
    database (``_databases``); not committed at the end of a run, only included in the write scope.
    """
    found: list[Any] = []
    pods: list[Any] = [
        getattr(node, "_function_pod", None),
        getattr(node, "_ephemeral_cached_pod", None),
    ]
    visited: set[int] = set()
    while pods:
        pod = pods.pop(0)
        if pod is None or id(pod) in visited:
            continue
        visited.add(id(pod))
        found.append(getattr(pod, "result_database", None))
        pods.append(getattr(pod, "_function_pod", None))  # a wrapping pod's inner pod
        function = getattr(pod, "data_function", None)
        while function is not None and id(function) not in visited:
            visited.add(id(function))
            found.append(getattr(function, "result_database", None))
            function = getattr(function, "_data_function", None)  # a wrapper's inner
    return found
