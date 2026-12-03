"""Read-only live check of ``DerivedSource(tags_as_data=...)`` on SpiralDB (ITL-939).

Reads the ``machine_session`` and ``session_event`` tables of a SpiralDB project, derives a source from
``session_event`` that also offers ``session_started_at`` as data, runs a pod on the copy
in memory and joins the result with ``machine_session``. The pod only converts the copied start time
to epoch seconds. The event timestamp may use a relative clock. The check performs no
writes.

Needs spiral-sdk (the ``spiraldb`` extra) and read access to both keyed tables:

    uv run --extra spiraldb python docs/dev/specs/itl-939-live-check/spiraldb_derived_source_check.py \\
        my-project-123456 my_dataset
"""

from __future__ import annotations

import sys
from datetime import datetime

from orcapod import function_pod
from orcapod.operators import Join
from orcapod.sources import DerivedSource, SpiralDBTableSource

TAG = "session_started_at"
COPY = "session_start"
TIMESTAMP = "event_timestamp"


@function_pod(output_keys="start_epoch_s")
def start_epoch_s(session_start: datetime | None) -> float | None:
    """Return the session start as seconds since the epoch."""
    if session_start is None:
        return None
    return session_start.timestamp()


def main(project: str, dataset: str) -> None:
    """Run the check and print what it finds."""
    session = SpiralDBTableSource(
        project, "machine_session", dataset=dataset, tag_only_columns=True
    )
    session_event = SpiralDBTableSource(
        project, "session_event", dataset=dataset, tag_only_columns=True
    )
    derived = DerivedSource(
        session_event, tags_as_data={TAG: COPY}, source_id="session_event_with_start"
    )

    origin_table = session_event.as_table()
    table = derived.as_table(all_info=True)
    print("origin  keys():", session_event.keys())
    print("derived keys():", derived.keys())
    print("rows origin / derived:", origin_table.num_rows, "/", table.num_rows)
    print("tag field :", origin_table.schema.field(TAG))
    print("copy field:", table.schema.field(COPY))
    print("copy equals tag:", table[COPY].equals(table[TAG]))
    print("source_id:", session_event.source_id, "->", derived.source_id)
    print("first token:", table[f"_source_{COPY}"][0].as_py())
    print("timestamp field:", table.schema.field(TIMESTAMP))

    starts = start_epoch_s.pod(derived.select_data_columns([COPY]))
    joined = Join()(starts, session)
    result = joined.as_table()
    print("joined keys():", joined.keys())
    print("joined rows:", result.num_rows)
    print("start_epoch_s sample:", result["start_epoch_s"].to_pylist()[:5])

    rebuilt = DerivedSource.from_config(derived.to_config())
    print(
        "config round trip equal:",
        rebuilt.source_id == derived.source_id
        and rebuilt.as_table(all_info=True).equals(table),
    )


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else "my_dataset")
