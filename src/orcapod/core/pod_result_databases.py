"""The result databases a function node's own pods write on a cache miss.

Used for both a job's run scope and a standalone pod execution.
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
    return result_databases_of_pods(
        getattr(node, "_function_pod", None),
        getattr(node, "_ephemeral_cached_pod", None),
    )


def result_databases_of_pods(*roots: object) -> list[object]:
    """Find caches attached to the given pods and the functions they wrap."""
    return [
        getattr(owner, "result_database", None) for owner in result_cache_owners(*roots)
    ]


def result_cache_owners(*roots: object) -> list[object]:
    """Find the pods and data functions that can own a result database."""
    found: list[object] = []
    pods = list(roots)
    visited: set[int] = set()
    while pods:
        pod = pods.pop(0)
        if pod is None or id(pod) in visited:
            continue
        visited.add(id(pod))
        found.append(pod)
        pods.append(getattr(pod, "_function_pod", None))  # a wrapping pod's inner pod
        found.extend(_function_chain(getattr(pod, "data_function", None), visited))
    return found


def function_result_databases(function: object) -> list[object]:
    """The result databases a data function and the functions under it declare."""
    return [
        database
        for owner in _function_chain(function, set())
        if (database := getattr(owner, "result_database", None)) is not None
    ]


def _function_chain(function: object, visited: set[int]) -> list[object]:
    """A data function and every function it wraps or delegates to, each once."""
    found: list[object] = []
    functions = [function]
    while functions:
        function = functions.pop(0)
        if function is None or id(function) in visited:
            continue
        visited.add(id(function))
        found.append(function)
        # A wrapper's inner function, and the function bound to a proxy (ITL-2184).
        functions.append(getattr(function, "_data_function", None))
        functions.append(getattr(function, "_bound_function", None))
    return found
