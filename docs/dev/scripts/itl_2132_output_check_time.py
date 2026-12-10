"""Time the function-output check on large outputs (ITL-2132).

Run with ``uv run python docs/dev/scripts/itl_2132_output_check_time.py``. It times
``check_conformance`` alone, best of five, on 500 objects each holding 500 floats and on
one flat list of 250,000 floats, with the element limit off (every element walked, as
before ITL-2132) and on. Since the review of 5c5dc5bef the objects are walked (a user
class is never left to storage), and their lists of floats screened. It also times the
walk for converted tensors (``tensor_conversions``) on the same two values.
"""

from __future__ import annotations

import random
import time
from collections.abc import Callable
from dataclasses import dataclass

from orcapod.contexts import get_default_context
from orcapod.semantic_types import output_conformance
from orcapod.utils.tensor_conversions import tensor_conversions


@dataclass
class Trace:
    """An object holding a list of floats."""

    values: list[float]


def best_of_five(check: Callable[[], object], expected: object = None) -> float:
    """Return the shortest of five timed calls, in seconds."""
    times = []
    for _ in range(5):
        start = time.perf_counter()
        assert check() == expected
        times.append(time.perf_counter() - start)
    return min(times)


def main() -> None:
    """Print the timings with the limit off and on."""
    converter = get_default_context().type_converter
    rng = random.Random(0)
    objects = [Trace([rng.random() for _ in range(500)]) for _ in range(500)]
    flat = [rng.random() for _ in range(250_000)]
    for label, limit in (("no limit (before)", 10**12), ("limit 10 (after)", 10)):
        output_conformance.ELEMENT_CHECK_LIMIT = limit
        nested = best_of_five(
            lambda: output_conformance.check_conformance(
                objects,
                list[Trace],
                converter,  # pyright: ignore[reportArgumentType]
            )
        )
        plain = best_of_five(
            lambda: output_conformance.check_conformance(
                flat,
                list[float],
                converter,  # pyright: ignore[reportArgumentType]
            )
        )
        print(
            f"{label}: 500 objects x 500 floats {nested:.6f} s; "
            f"250000 floats {plain:.6f} s"
        )
    nested = best_of_five(lambda: tensor_conversions(objects), ())
    plain = best_of_five(lambda: tensor_conversions(flat), ())
    print(
        f"tensor walk: 500 objects x 500 floats {nested:.6f} s; "
        f"250000 floats {plain:.6f} s"
    )


if __name__ == "__main__":
    main()
