"""The provisional sources: identities not frozen with data context v1 (ITL-1314).

Data context v1 freezes every hash at the 0.4.0 release. A provisional source is outside
that freeze: its default source id and its content hash (and so the system-tag values,
source-info tokens, stored paths and record ids downstream of it) may still change in a
later release. A golden case that uses a ``DerivedSource`` declares it, and its golden
values are kept in the provisional golden files, as for a provisional operator (ITL-1331);
a case that builds a ``PollingSource`` is refused, declared or not (ITL-1314).

``PROVISIONAL_SOURCES`` is the one list. Each listed source also sets the class attribute
``PROVISIONAL = True`` (declared on ``RootSource``); a test checks that the list and the
markers agree. Constructing a provisional source, also through ``from_config``, issues
``ProvisionalHashWarning`` once per source kind per process and notes the use
(``utils/provisional.warn_provisional_use``); reading its identity notes the use again. The
mark enters no hash, identifier, config or stored path. A source leaves the list when its
identity is decided; its golden values then move into a frozen golden file.
"""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType
from typing import Literal, TypeAlias

from orcapod.utils.provisional import warn_provisional_use

PROVISIONAL_SOURCES: Mapping[str, str] = MappingProxyType(
    {
        # Its default source id hashes the implementation's own identity(), and its
        # content hash leaves out the source id and the declared schema (ITL-1316).
        "PollingSource": "ITL-1316",
        # Both forms are provisional (ITL-1331). Both use the root source recipe
        # with the full source id, Arrow schema identity and key columns, plus the
        # record-id policy when it is the lineage fold or explicit positions
        # (ITL-1564). The tags_as_data form adds the sorted copy mapping. Over a job
        # node both forms default to the job-qualified source id; over another
        # source the tags_as_data form requires an explicit source id (ITL-1313).
        "DerivedSource": "ITL-1317",
        # A source of one row of constant values (ITL-2213): the values enter its
        # default source id and every row's data hash; its identity and the sharing
        # of equal Constants are not frozen.
        "Constant": "ITL-2213",
    }
)
"""The provisional sources: class name to the issue that decides its identity."""


def warn_provisional_source(name: str) -> None:
    """Note the use of a provisional source and warn, once per source kind per process.

    Args:
        name: The provisional source's class name.
    """
    warn_provisional_use(
        name,
        f"{name} is provisional: its source id and hashes are not frozen with data "
        "context v1 and may change in a later release. The system tags, stored "
        f"paths and record ids of its rows, and of every step downstream of {name}, "
        "may also change. Downstream jobs can reuse cached function results when their "
        "input data is unchanged. See 'Provisional sources' in "
        "docs/concepts/sources.md. To silence: warnings.filterwarnings('ignore', "
        "category=orcapod.errors.ProvisionalHashWarning).",
    )


TagsAsDataRoute: TypeAlias = Literal[
    "DerivedSource", "node.as_source()", "SpiralDBTableSource"
]


def warn_provisional_tags_as_data(route: TagsAsDataRoute) -> None:
    """Warn once per route for the tag-copy argument, separately from identity."""
    warn_provisional_use(
        f"tags_as_data:{route}",
        "tags_as_data is provisional and may change or be removed in a later version. "
        "When in doubt, declare the column as a data-tag (or at least as data) at the "
        f"source. Used via {route}.",
        record_identity=False,
    )
