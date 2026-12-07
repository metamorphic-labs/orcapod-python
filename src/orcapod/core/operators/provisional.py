"""The provisional operators: identities not frozen with data context v1 (ITL-1266).

Data context v1 freezes every hash at the 0.4.0 release. A provisional operator is outside
that freeze: its identity (and so the content and pipeline hashes, stored paths and record
ids of its results and of every step downstream of it) may still change in a later release.
Its golden values live in the golden store's provisional files, which are computed and
checked on every run but never frozen by a release.

``PROVISIONAL_OPERATORS`` is the one list. Each listed operator also sets the class
attribute ``PROVISIONAL = True`` (declared on ``StaticOutputOperatorPod``); a test checks
that the list and the markers agree. Constructing a provisional operator issues
``ProvisionalHashWarning`` once per operator per process and notes the use
(``utils/provisional.warn_provisional_use``). An operator leaves the list at a release:
its golden values then move into a frozen golden file, and its identity is frozen from that
release on.
"""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType

from orcapod.utils.provisional import (
    provisional_class_name,
    reset_provisional_use_warnings,
    warn_provisional_use,
)

EXPLODE_NAME = "Explode"

PROVISIONAL_OPERATORS: Mapping[str, str] = MappingProxyType(
    {
        # Developer, November 19, 2026 (ITL-1279): "anything whose identity choice isn't
        # obvious and feels solid should be put into provisional first". Each names the
        # issue that decides its identity or output; the reasons per operator are in
        # docs/dev/specs/itl-1271-order-invariance-audit.md.
        # Whether the order of its predicates is part of its identity (ITL-1247), and
        # whether a general Filter over a Condition supersedes it (ITL-1265).
        "PolarsFilter": "ITL-1247",
        # Its output for a data-tag and its data column (ITL-1017); a mode keeping the
        # non-key tags (ITL-1071).
        "GroupBy": "ITL-1017",
        # Its output for a data-tag and its data column (ITL-1017).
        "Batch": "ITL-1017",
        # Its rules for data-tags (ITL-1018); it became ordered in ITL-1281.
        "MergeJoin": "ITL-1018",
        # Its rename rules for data-tags (ITL-1018); arguments under two weeks old.
        "MapTags": "ITL-1018",
        # Its behaviour with data-tags (ITL-1022); two days old.
        "MapColumns": "ITL-1022",
        # The policy for a miss changes its output (ITL-439).
        "Pick": "ITL-439",
        # As Pick (ITL-439), plus a stored source-info token known wrong (ITL-866).
        "Index": "ITL-439",
        # Days old, its identity just changed (ITL-1226): the review of the tag
        # operators (ITL-1290).
        "TagBy": "ITL-1290",
        # Days old, its identity just changed (ITL-1269), a function form is future: the
        # review of the tag operators (ITL-1290).
        "AddTags": "ITL-1290",
        # New (developer, November 21, 2026): puts the branches of one stream back
        # together by matching every system-tag column (ITL-1336).
        "Rejoin": "ITL-1336",
        # New (developer, November 22, 2026): a general row filter over a Condition;
        # shipped provisional for the workshop, frozen after it (ITL-1374).
        "Filter": "ITL-1374",
        EXPLODE_NAME: "ITL-2030",
    }
)
"""The provisional operators: class name to the issue that decides its identity."""


def provisional_operator_name(cls: type) -> str | None:
    """The provisional operator a class is, or derives from (``provisional_class_name``).

    Args:
        cls: An operator class.

    Returns:
        The provisional class's name, or ``None`` when ``cls`` is not provisional.
    """
    return provisional_class_name(cls)


def warn_provisional_operator(name: str) -> None:
    """Note the use of a provisional operator and warn, once per operator per process.

    Args:
        name: The provisional operator's class name.
    """
    warn_provisional_use(
        name,
        f"{name} is provisional: its identity is not frozen with data context v1 "
        "and may change in a later release. Then the stored paths and record ids "
        f"of its results, and of every step downstream of {name}, change, and "
        "those results are computed again instead of reused (nothing stored is "
        "lost or wrong). See 'Provisional operators' in docs/concepts/operators.md. "
        "To silence: warnings.filterwarnings('ignore', "
        "category=orcapod.errors.ProvisionalHashWarning).",
    )


def reset_provisional_operator_warnings() -> None:
    """Forget which provisional features have warned, so each warns again.

    A test hook: a test that checks the warning starts as a new process would.
    """
    reset_provisional_use_warnings()
