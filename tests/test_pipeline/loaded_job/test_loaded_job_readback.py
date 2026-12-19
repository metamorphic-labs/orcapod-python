"""Reading the nodes of a job loaded with ``PipelineJob.load`` (ITL-904).

The main job is saved in a separate process (``save_job_script.py``) and loaded here, so
these tests see exactly what a user sees when loading a job in a new session: the function
pods and the in-memory sources of the saving process do not exist. Tests of one specific
shape (a datetime or ``Path`` output, ephemeral results) save their own small job in this
process; loading never touches the objects that built it.
"""

from __future__ import annotations

import datetime
import asyncio
import json
import logging
import pathlib
import subprocess
import sys
import uuid
import warnings
from collections.abc import Callable
from typing import Any, cast

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

from orcapod import PipelineJob, function_pod
from orcapod.core.operators import Filter, Join
from orcapod.databases import DeltaTableDatabase, InMemoryArrowDatabase
from orcapod.errors import OrcapodDatabaseContentWarning
from orcapod.pipeline.serialization import LoadStatus
from orcapod.sources import DictSource

SAVE_SCRIPT = pathlib.Path(__file__).with_name("save_job_script.py")
FUNCTION_NODES = ("dbl", "inc", "half", "sq")
TAG_OF = {"dbl": "id", "inc": "id", "half": "id", "sq": "element_index"}


@pytest.fixture(scope="module")
def saved(tmp_path_factory: pytest.TempPathFactory) -> pathlib.Path:
    """Directory holding a job saved by a separate Python process."""
    root = tmp_path_factory.mktemp("saved_job")
    _ = subprocess.run([sys.executable, str(SAVE_SCRIPT), str(root)], check=True)
    return root


def _load(saved: pathlib.Path, **kwargs: Any) -> PipelineJob:
    """Load the job saved in *saved*."""
    return PipelineJob.load(str(saved / "job.json"), **kwargs)


def _sorted(table: pa.Table, tag: str) -> pa.Table:
    """Return *table* sorted by the tag column *tag*."""
    return table.sort_by([(tag, "ascending")])


def _rewrite_job_file(
    saved: pathlib.Path,
    tmp_path: pathlib.Path,
    edit: Callable[[dict[str, Any]], None],
) -> str:
    """Write a copy of the saved job file, changed by *edit*, and return its path."""
    data: dict[str, Any] = json.loads((saved / "job.json").read_text())
    edit(data)
    path = tmp_path / "edited_job.json"
    _ = path.write_text(json.dumps(data))
    return str(path)


def _loaded_and_filled(saved: pathlib.Path) -> PipelineJob:
    """Load the saved job, bind its in-memory sources and fill it from the database.

    A loaded node is empty until a load-only run fills it (ITL-1095). The sources bound
    are those of ``save_job_script.py``; the CSV and Delta sources are rebuilt.
    """
    from orcapod.sources import ArrowTableSource, ListSource

    loaded = _load(saved)
    arrow = ArrowTableSource(
        pa.table(
            {"id": [0, 1], "y": [3, 4]},
            schema=pa.schema(
                [
                    pa.field("id", pa.int64(), nullable=False),
                    pa.field("y", pa.int64(), nullable=False),
                ]
            ),
        ),
        tag_columns=["id"],
        tag_only_columns=True,
        source_id="asrc",
    )
    loaded.bind(
        sources={
            "dsrc": _dict_source(),
            "asrc": arrow,
            "lsrc": ListSource("z", [1, 2], source_id="lsrc"),
        }
    )
    _ = loaded.run(load_only=True)
    return loaded


def _dict_source() -> DictSource:
    """Return a two-row in-memory source with tag ``id`` and data ``x``."""
    return DictSource(
        [{"id": 0, "x": 5}, {"id": 1, "x": 10}],
        tag_columns=["id"],
        tag_only_columns=True,
        source_id="dsrc",
    )


def _save_small_job(
    tmp_path: pathlib.Path,
    record: Callable[[], None],
    configure: Callable[[PipelineJob], None] | None = None,
) -> str:
    """Record, run and save a job on a Delta database in *tmp_path*; return its path.

    Args:
        tmp_path: Directory for the database and the saved file.
        record: Called inside the job's ``with`` block to record the pipeline.
        configure: Called after recording and before the run, to configure nodes.
    """
    job = PipelineJob(
        name="small", database=DeltaTableDatabase(str(tmp_path / "store"))
    )
    with job:
        record()
    if configure is not None:
        configure(job)
    _ = job.run()
    path = tmp_path / "small_job.json"
    job.save(str(path))
    return str(path)


# ---------------------------------------------------------------------------
# Loading
# ---------------------------------------------------------------------------


def test_load_does_not_crash_when_an_operator_consumes_a_function_node(
    saved: pathlib.Path,
) -> None:
    """A job whose Join consumes a function node loads."""
    job = _load(saved)
    assert {"dbl", "joined", "inc", "half", "sq"} <= set(job.nodes)


def test_loaded_function_node_output_schema_has_python_types(
    saved: pathlib.Path,
) -> None:
    """A loaded node reports Python types, not saved type strings."""
    tag_schema, data_schema = _load(saved).nodes["dbl"].output_schema()
    assert dict(tag_schema) == {"id": int}
    assert dict(data_schema) == {"dbl": int}


def test_datetime_output_feeding_an_operator_loads_with_its_type(
    tmp_path: pathlib.Path,
) -> None:
    """A ``datetime`` output, saved as ``timestamp[us, tz=UTC]``, loads as ``datetime``."""

    @function_pod(output_keys="t")
    def stamp(x: int) -> datetime.datetime:
        """Return a UTC timestamp derived from *x*."""
        return datetime.datetime(2026, 1, x % 28 + 1, tzinfo=datetime.timezone.utc)

    other = DictSource(
        [{"id": 0, "y": 1}, {"id": 1, "y": 2}],
        tag_columns=["id"],
        tag_only_columns=True,
    )

    def record() -> None:
        """Record the pipeline under test."""
        _ = Join()(stamp.pod(_dict_source(), label="stamp"), other, label="joined")

    path = _save_small_job(tmp_path, record)
    node = PipelineJob.load(path).nodes["stamp"]
    assert dict(node.output_schema()[1]) == {"t": datetime.datetime}
    # A loaded node is empty until it runs (ITL-1095); its stored view reads the rows.
    assert node.stored_source().as_table().num_rows == 2


def test_datetime_output_with_nothing_stored_returns_typed_zero_rows(
    tmp_path: pathlib.Path,
) -> None:
    """The zero-row table of a ``datetime`` output has a timestamp column."""

    @function_pod(output_keys="t")
    def stamp(x: int) -> datetime.datetime:
        """Return a UTC timestamp derived from *x*."""
        return datetime.datetime(2026, 1, x % 28 + 1, tzinfo=datetime.timezone.utc)

    def record() -> None:
        """Record the pipeline under test."""
        _ = stamp.pod(_dict_source(), label="stamp")

    path = _save_small_job(tmp_path, record)
    data = json.loads(pathlib.Path(path).read_text())
    # Without the advisory count, an empty database is read without any check.
    data["run"].pop("expected_rows", None)
    _ = pathlib.Path(path).write_text(json.dumps(data))
    table = (
        PipelineJob.load(path, database=InMemoryArrowDatabase())
        .nodes["stamp"]
        .as_table()
    )
    assert table.num_rows == 0
    assert pa.types.is_timestamp(table.schema.field("t").type)


def test_logical_type_output_schema_fails_naming_the_column_and_saved_type(
    tmp_path: pathlib.Path,
) -> None:
    """A registered ``Path`` output restores its Python schema and stored logical rows."""

    @function_pod(output_keys="p")
    def to_path(x: int) -> pathlib.Path:
        """Return a path derived from *x*."""
        return pathlib.Path(f"/data/{x}")

    def record() -> None:
        """Record the pipeline under test."""
        _ = to_path.pod(_dict_source(), label="paths")

    node = PipelineJob.load(_save_small_job(tmp_path, record)).nodes["paths"]
    assert node.output_schema()[1]["p"] is pathlib.Path
    # The stored rows are still readable, with their stored logical type (through the
    # stored view: a loaded node is empty until it runs, ITL-1095).
    table = node.stored_source().as_table()
    assert table.num_rows == 2
    assert isinstance(table.schema.field("p").type, pa.ExtensionType)


# ---------------------------------------------------------------------------
# Function nodes: stored rows
# ---------------------------------------------------------------------------


def test_path_output_feeding_join_still_allows_job_load(tmp_path: pathlib.Path) -> None:
    """An unrestorable input schema must not prevent reading stored function rows."""

    @function_pod(output_keys="p")
    def to_path(x: int) -> pathlib.Path:
        """Return a path derived from the input."""
        return pathlib.Path(f"/data/{x}")

    def record() -> None:
        """Record a Path-returning function feeding a Join."""
        paths = to_path.pod(_dict_source(), label="paths")
        other = DictSource(
            [{"id": 0, "y": 1}, {"id": 1, "y": 2}],
            tag_columns=["id"],
            tag_only_columns=True,
            source_id="other",
        )
        Join()(paths, other, label="joined")

    loaded = PipelineJob.load(_save_small_job(tmp_path, record))
    assert loaded.nodes["paths"].stored_source().as_table().num_rows == 2


@pytest.mark.parametrize("label", FUNCTION_NODES)
def test_loaded_function_node_as_table_returns_stored_rows(
    saved: pathlib.Path, label: str
) -> None:
    """A loaded node's stored view equals the live table: schema and values."""
    expected = pq.read_table(saved / "expected" / f"{label}.parquet")
    table = _load(saved).nodes[label].stored_source().as_table()
    assert table.schema == expected.schema
    assert _sorted(table, TAG_OF[label]).equals(_sorted(expected, TAG_OF[label]))


@pytest.mark.parametrize("label", FUNCTION_NODES)
def test_loaded_function_node_as_table_all_info_has_stream_columns(
    saved: pathlib.Path, label: str
) -> None:
    """With ``all_info``, a loaded node's table, once a load-only run has filled it,
    has every live column and more."""
    # The loaded table follows the documented stream semantics: every column of the
    # live table, with the same values and types, plus the data context and the
    # source-info columns. (The live FunctionJobNode.as_table() drops those two
    # groups -- a separate, pre-existing bug the loaded node does not copy.)
    expected = pq.read_table(saved / "expected" / f"{label}.all_info.parquet")
    table = _loaded_and_filled(saved).nodes[label].as_table(all_info=True)
    data_column = next(iter(_load(saved).nodes[label].output_schema()[1]))
    assert "_context_key" in table.column_names
    assert f"_source_{data_column}" in table.column_names
    for name in expected.column_names:
        assert table.schema.field(name).type == expected.schema.field(name).type
    common = _sorted(table, TAG_OF[label]).select(expected.column_names)
    assert common.to_pylist() == _sorted(expected, TAG_OF[label]).to_pylist()


def test_loaded_function_node_iter_data_yields_stored_rows(saved: pathlib.Path) -> None:
    """``iter_data()`` yields the stored (tag, data) pairs."""
    rows = sorted(
        (
            (tag.as_dict(), data.as_dict())
            for tag, data in _load(saved).nodes["dbl"].stored_source().iter_data()
        ),
        key=lambda row: row[0]["id"],
    )
    assert rows == [({"id": 0}, {"dbl": 10}), ({"id": 1}, {"dbl": 20})]


def test_loaded_function_node_get_all_records_returns_stored_rows(
    saved: pathlib.Path,
) -> None:
    """``get_all_records()`` still returns the stored rows."""
    records = _load(saved).nodes["dbl"].get_all_records()
    assert records is not None
    assert records.num_rows == 2


def test_loaded_function_node_with_store_is_read_only(saved: pathlib.Path) -> None:
    """With a database attached, a loaded node is READ_ONLY."""
    assert _load(saved).nodes["dbl"].load_status == LoadStatus.READ_ONLY


def _append_recomputed_record(
    node: Any, entry_id: int, minutes_later: int, value: int
) -> None:
    """Store a recomputed result for the entry tagged ``id == entry_id``.

    Non-public on purpose: no public call recomputes a stored entry in a test, so
    this writes what a recomputation writes -- a result record with *value* and a
    pipeline record for the same instance, recorded *minutes_later* than the
    entry's original record -- straight into the node's store. Among the records
    of one instance the one recorded last is the current one (ITL-1471).
    """
    from orcapod.system_constants import constants

    record_id_col = constants.DATA_RECORD_ID
    new_record_id = uuid.uuid4().bytes

    reader = node._cached_function_pod
    results = reader.result_database.get_all_records(
        reader.record_path, record_id_column=record_id_col
    )
    pipeline_db = node._pipeline_database
    table_path = node._versioned_pipeline_path
    entry_id_col = "__row_key"  # the name the table's row key is read under here
    records = pipeline_db.get_all_records(table_path, record_id_column=entry_id_col)
    # The entry's original record: selected by its tag value and its recording
    # time (the earliest), never by row order.
    time_col = "__recorded_at"
    id_type = records.schema.field("id").type
    of_entry = records.filter(
        pc.equal(records.column("id"), pa.scalar(entry_id, type=id_type))
    )
    record = of_entry.filter(
        pc.equal(of_entry.column(time_col), pc.min(of_entry.column(time_col)))
    )
    assert record.num_rows == 1
    recorded_at = record.column(time_col)[0].as_py()
    old_record_id = record.column(record_id_col)[0]
    result = results.filter(pc.equal(results.column(record_id_col), old_record_id))

    def replaced(table: pa.Table, column: str, values: list[Any]) -> pa.Table:
        """Return *table* with *column* set to *values*, keeping its type."""
        field = table.schema.field(column)
        return table.set_column(
            table.schema.get_field_index(column),
            field,
            pa.array(values, type=field.type),
        )

    result = replaced(result, record_id_col, [new_record_id])
    result = replaced(result, "dbl", [value])
    reader.result_database.add_records(
        reader.record_path, result, record_id_column=record_id_col, flush=True
    )
    # The recomputed record: its record id is made from the node's content hash,
    # the instance and the new result id, and is its key (ITL-1471).
    from orcapod.core import row_ids
    from orcapod.types import ContentHash

    new_record = row_ids.record_id(
        node.data_context.arrow_hasher,
        ContentHash.from_prefixed_digest(
            record.column("__node_content_hash")[0].as_py()
        ),
        ContentHash.from_prefixed_digest(
            record.column("__pipeline_instance_id")[0].as_py()
        ),
        uuid.UUID(bytes=new_record_id),
        node_hash=ContentHash.from_prefixed_digest(
            record.column("__node_hash")[0].as_py()
        ),
    )
    record = replaced(record, "__pipeline_record_id", [new_record.to_prefixed_digest()])
    record = replaced(record, entry_id_col, [new_record.to_prefixed_digest()])
    record = replaced(
        record, time_col, [recorded_at + datetime.timedelta(minutes=minutes_later)]
    )
    record = replaced(record, record_id_col, [new_record_id])
    pipeline_db.add_records(
        table_path, record, record_id_column=entry_id_col, flush=True
    )


def _record_double() -> None:
    """Record ``double`` over the two-row in-memory source, labelled ``dbl``."""

    @function_pod(output_keys="dbl")
    def double(x: int) -> int:
        """Double *x*."""
        return 2 * x

    _ = double.pod(_dict_source(), label="dbl")


@pytest.mark.parametrize("read_method", ["as_table", "iter_data", "get_all_records"])
def test_other_context_records_do_not_satisfy_saved_expectation(
    tmp_path: pathlib.Path, read_method: str
) -> None:
    """Records of another data context are not the run's: none is read, with a warning."""
    path = _save_small_job(tmp_path, _record_double)
    written = DeltaTableDatabase(str(tmp_path / "store"))
    other = InMemoryArrowDatabase()
    for table_path in written.list_sources():
        rows = written.get_all_records(table_path, record_id_column="__rid")
        assert rows is not None
        index = rows.schema.get_field_index("__data_context")
        field = rows.schema.field(index)
        rows = rows.set_column(
            index,
            field,
            pa.array(["std:v0.9:other"] * rows.num_rows, type=field.type),
        )
        other.add_records(table_path, rows, record_id_column="__rid")
    other.flush()

    node = PipelineJob.load(path, database=other).nodes["dbl"]
    # The database is the source of truth (ITL-1043): it holds none of the run's
    # records, so none is read; the job file's count makes it a warning.
    # A loaded node is empty until it runs (ITL-1095): its stored view reads the database.
    reader = node if read_method == "get_all_records" else node.stored_source()
    with pytest.warns(OrcapodDatabaseContentWarning, match="records 2 rows .* holds 0"):
        result = getattr(reader, read_method)()
        rows = list(result) if read_method == "iter_data" else result
    assert rows is None or len(rows) == 0


def test_recomputed_entry_is_read_once_with_its_latest_result(
    tmp_path: pathlib.Path,
) -> None:
    """A loaded node's load-only run reads one row per entry: the record recorded
    last wins."""
    path = _save_small_job(tmp_path, _record_double)
    node = PipelineJob.load(path).nodes["dbl"]
    # A loaded node is empty until it runs (ITL-1095): read its stored view.
    entry_id = next(iter(node.stored_source().iter_data()))[0].as_dict()["id"]
    # The later record is stored before the earlier one, so "last row wins" would
    # pick 111.
    _append_recomputed_record(node, entry_id, minutes_later=2, value=222)
    _append_recomputed_record(node, entry_id, minutes_later=1, value=111)

    reloaded_job = PipelineJob.load(path)
    reloaded_job.bind(sources={"dsrc": _dict_source()})
    _ = reloaded_job.run(load_only=True)
    reloaded = reloaded_job.nodes["dbl"]
    table = reloaded.as_table()
    assert table.num_rows == 2
    rows = {row["id"]: row["dbl"] for row in table.to_pylist()}
    assert rows[entry_id] == 222
    iterated = {t.as_dict()["id"]: d.as_dict()["dbl"] for t, d in reloaded.iter_data()}
    assert iterated == rows


def test_live_node_hot_load_reads_the_latest_recomputed_result(
    tmp_path: pathlib.Path,
) -> None:
    """A live node hot-loading from its database also keeps the record recorded last."""
    # Behaviour change (ITL-904): the hot-load used to keep whichever record of an
    # entry the join returned last; it now keeps the latest recomputation.
    store = DeltaTableDatabase(str(tmp_path / "store"))
    job = PipelineJob(name="small", database=store)
    with job:
        _record_double()
    _ = job.run()
    node = job.nodes["dbl"]
    entry_id = next(iter(node.iter_data()))[0].as_dict()["id"]
    _append_recomputed_record(node, entry_id, minutes_later=2, value=222)
    _append_recomputed_record(node, entry_id, minutes_later=1, value=111)

    fresh = PipelineJob(name="small", database=store)
    with fresh:
        _record_double()
    # A node shows rows only after a run (ITL-1095): the run loads every stored entry.
    _ = fresh.run()
    values = {
        t.as_dict()["id"]: d.as_dict()["dbl"] for t, d in fresh.nodes["dbl"].iter_data()
    }
    assert len(values) == 2
    assert values[entry_id] == 222


def test_loaded_node_with_ephemeral_results_does_not_crash(
    tmp_path: pathlib.Path,
) -> None:
    """Results kept in an ephemeral database are gone after the run: a load-only run of the
    loaded job counts them as not stored and shows no rows; it does not crash."""

    @function_pod(output_keys="dbl")
    def double(x: int) -> int:
        """Double *x*."""
        return 2 * x

    def record() -> None:
        """Record the pipeline under test."""
        _ = double.pod(_dict_source(), label="dbl", ephemeral=True)

    def make_ephemeral(job: PipelineJob) -> None:
        """Keep the node's results in an in-memory ephemeral database."""
        job.set_ephemeral_database(InMemoryArrowDatabase())

    path = _save_small_job(tmp_path, record, configure=make_ephemeral)
    loaded = PipelineJob.load(path)
    loaded.bind(sources={"dsrc": _dict_source()})
    summary = loaded.run(load_only=True)
    assert summary.nodes["dbl"].not_stored == 2
    assert summary.nodes["dbl"].reused == 0
    assert loaded.nodes["dbl"].as_table().num_rows == 0


def test_newer_unavailable_result_does_not_hide_old_persistent_result(
    tmp_path: pathlib.Path,
) -> None:
    """A newer ephemeral record whose result is gone hides no stored result (ITL-2217).

    A load-only run serves the newest record whose result the selected result
    database holds: here the older persistent record, with its stored values.
    """
    from orcapod.system_constants import constants

    path = _save_small_job(tmp_path, _record_double)
    store = DeltaTableDatabase(str(tmp_path / "store"))
    (table_path,) = [p for p in store.list_sources() if p[-1] == "pdb_v3"]
    records = store.get_all_records(table_path, record_id_column="__rid")
    assert records is not None
    # Public database writes reproduce historical recomputations without executing a pod:
    # each is a valid record of its instance, with a new result id, the record id made
    # from the node's content hash and the two, which is also the row's key.
    from orcapod.contexts import get_default_context
    from orcapod.core import row_ids
    from orcapod.types import ContentHash

    hasher = get_default_context().arrow_hasher
    result_ids = [uuid.uuid4() for _ in range(records.num_rows)]
    record_ids = [
        row_ids.record_id(
            hasher,
            ContentHash.from_prefixed_digest(node),
            ContentHash.from_prefixed_digest(instance),
            result,
            node_hash=ContentHash.from_prefixed_digest(names),
        )
        for node, names, instance, result in zip(
            cast(
                "list[bytes]",
                records.column(constants.NODE_CONTENT_HASH_COL).to_pylist(),
            ),
            cast("list[bytes]", records.column(constants.NODE_HASH_COL).to_pylist()),
            cast("list[bytes]", records.column("__pipeline_instance_id").to_pylist()),
            result_ids,
        )
    ]
    for column, values in {
        "__rid": [r.to_prefixed_digest() for r in record_ids],
        "__pipeline_record_id": [r.to_prefixed_digest() for r in record_ids],
        constants.DATA_RECORD_ID: [r.bytes for r in result_ids],
        constants.IS_EPHEMERAL_COL: [True] * records.num_rows,
        "__recorded_at": [
            recorded + datetime.timedelta(minutes=1)
            for recorded in cast(
                "list[datetime.datetime]", records.column("__recorded_at").to_pylist()
            )
        ],
    }.items():
        index = records.schema.get_field_index(column)
        field = records.schema.field(index)
        records = records.set_column(index, field, pa.array(values, type=field.type))
    store.add_records(table_path, records, record_id_column="__rid", flush=True)

    # The newest result of each entry is gone with its ephemeral database. The older
    # persistent record's result is still stored: a load-only run serves it (ITL-2217).
    loaded = PipelineJob.load(path)
    loaded.bind(sources={"dsrc": _dict_source()})
    summary = loaded.run(load_only=True)
    node = summary.nodes["dbl"]
    assert (node.computed, node.reused, node.not_stored) == (0, 2, 0)
    served = loaded.nodes["dbl"].as_table().sort_by("id")
    assert served.column("id").to_pylist() == [0, 1]
    assert served.column("dbl").to_pylist() == [10, 20]


# ---------------------------------------------------------------------------
# Function nodes: the database
# ---------------------------------------------------------------------------


def test_loaded_function_node_warns_once_on_a_store_without_its_runs_records(
    saved: pathlib.Path,
) -> None:
    """A store lacking the run's records is read as it is, with one warning.

    The database is the source of truth (ITL-1043): every read returns what it holds.
    The job file's advisory count makes the difference a ``OrcapodDatabaseContentWarning``,
    issued once per node.
    """
    node = _load(saved, database=InMemoryArrowDatabase()).nodes["dbl"]
    # A loaded node is empty until it runs (ITL-1095): the database is read through its
    # stored view, which warns once.
    stored = node.stored_source()
    with pytest.warns(OrcapodDatabaseContentWarning) as record:
        table = stored.as_table()
        rows = list(stored.iter_data())
        records = node.get_all_records()
        head = stored.head()
    assert table.num_rows == 0
    assert table.column_names == ["id", "dbl"]
    assert rows == []
    assert records is None
    assert head.table.num_rows == 0
    messages = [
        str(w.message) for w in record if w.category is OrcapodDatabaseContentWarning
    ]
    assert len(messages) == 1
    assert messages[0].startswith(
        "FunctionJobNode 'dbl': the job file records 2 rows for its run, but the "
        "in_memory database (table 'loaded_demo/double/"
    )
    assert messages[0].endswith(
        "holds 0 under the run's key. The read returns what the database holds; the "
        "database may not be the one the run wrote, or it may have changed since."
    )


def test_store_content_warning_names_a_delta_stores_location(
    saved: pathlib.Path, tmp_path: pathlib.Path
) -> None:
    """The warning names a Delta database's location."""
    other = tmp_path / "other_store"
    node = _load(saved, database=DeltaTableDatabase(str(other))).nodes["dbl"]
    with pytest.warns(
        OrcapodDatabaseContentWarning, match="the database at '"
    ) as record:
        _ = node.stored_source().as_table()
    assert str(other) in str(record[0].message)


def test_store_with_only_another_runs_records_reads_none_with_a_warning(
    tmp_path: pathlib.Path,
) -> None:
    """A shared table holding another run's records, not this node's, reads none."""

    def record_other_source() -> None:
        """Record ``double`` over another source: same table, other records."""

        @function_pod(output_keys="dbl")
        def double(x: int) -> int:
            """Double *x*."""
            return 2 * x

        # A node's records are scoped by its source's identity (``source_id``), so
        # "another run" here is a run over a different source. Its records share
        # the pipeline table, which is keyed by the schema-only pipeline hash.
        other = DictSource(
            [{"id": 0, "x": 7}, {"id": 1, "x": 8}],
            tag_columns=["id"],
            tag_only_columns=True,
            source_id="other",
        )
        _ = double.pod(other, label="dbl")

    path = _save_small_job(tmp_path / "this_run", _record_double)
    _ = _save_small_job(tmp_path / "other_run", record_other_source)
    other_store = DeltaTableDatabase(str(tmp_path / "other_run" / "store"))
    node = PipelineJob.load(path, database=other_store).nodes["dbl"]
    # Non-public on purpose: confirm the shared table exists, so this test checks
    # the per-record count, not the missing-table case.
    assert node._pipeline_database is not None
    assert node._pipeline_database.table_exists(node._versioned_pipeline_path)
    with pytest.warns(OrcapodDatabaseContentWarning, match="records 2 rows .* holds 0"):
        assert node.stored_source().as_table().num_rows == 0


def test_saved_file_records_the_rows_each_node_had_in_the_store(
    saved: pathlib.Path,
) -> None:
    """``save()`` records, per job node, the rows its run left in the database."""
    run = json.loads((saved / "job.json").read_text())["run"]
    # The join is not cached (cache mode OFF): its run stored nothing.
    assert run["expected_rows"] == {
        "dbl": 2,
        "inc": 2,
        "half": 2,
        "sq": 2,
        "joined": 0,
    }
    assert "node_has_stored_records" not in run


def test_saving_a_loaded_job_keeps_the_expected_rows(
    saved: pathlib.Path, tmp_path: pathlib.Path
) -> None:
    """Re-saving a job loaded with another database keeps the saved counts."""
    resaved = tmp_path / "resaved.json"
    _load(saved, database=InMemoryArrowDatabase()).save(str(resaved))
    original = json.loads((saved / "job.json").read_text())["run"]["expected_rows"]
    run = json.loads(resaved.read_text())["run"]
    assert run["expected_rows"] == original
    node = PipelineJob.load(str(resaved), database=InMemoryArrowDatabase()).nodes["dbl"]
    with pytest.warns(OrcapodDatabaseContentWarning, match="records 2 rows"):
        assert node.stored_source().as_table().num_rows == 0


@pytest.mark.parametrize(
    ("slots", "rebind"),
    [
        pytest.param(("xs",), False, id="in-memory"),
        pytest.param(("csv",), False, id="rebuildable"),
        pytest.param(("xs", "csv"), False, id="mixed"),
        pytest.param(("ys", "xs"), False, id="two-in-memory"),
        pytest.param(("ys", "xs"), True, id="rebind-one"),
    ],
)
def test_a_loaded_job_saved_again_keeps_the_record_of_a_source_it_could_not_rebuild(
    tmp_path: pathlib.Path, slots: tuple[str, ...], rebind: bool
) -> None:
    """Source configs and the saved run survive two fresh-process resaves."""
    from orcapod.sources import CSVSource, ListSource

    csv_path = tmp_path / "input.csv"
    _ = csv_path.write_text("x\n7\n")

    @function_pod(output_keys="doubled")
    def double(x: int | None) -> int:
        """Double the input value."""
        return 2 * (x or 0)

    sources = {
        "xs": ListSource("x", [5], source_id="xs"),
        "ys": ListSource("x", [6], source_id="ys"),
        "csv": CSVSource(str(csv_path), tag_only_columns=True, source_id="csv"),
    }

    def record() -> None:
        """Record one stored result for each input."""
        for slot in slots:
            _ = double.pod(sources[slot], label=f"double_{slot}")

    first = pathlib.Path(_save_small_job(tmp_path, record))
    second = tmp_path / "second.json"
    third = tmp_path / "third.json"
    resave = """
import sys
from orcapod import PipelineJob
from orcapod.sources import ListSource

original, target, rebind, *slots = sys.argv[1:]
job = PipelineJob.load(original)
assert set(job.unbound_sources) == set(slots) - {"csv"}
for slot in slots:
    assert job.nodes[f"double_{slot}"].stored_source().as_table().num_rows == 1
if rebind == "True":
    job.bind(sources={"xs": ListSource("x", [99], source_id="replacement")})
    assert job.unbound_sources == ["ys"]
job.save(target)
"""
    for original, target, bind in ((first, second, rebind), (second, third, False)):
        _ = subprocess.run(
            [
                sys.executable,
                "-c",
                resave,
                str(original),
                str(target),
                str(bind),
                *slots,
            ],
            check=True,
        )

    first_data = json.loads(first.read_text())
    assert first_data["run"]["status"] == "complete"
    assert first_data["run"]["unbound_sources"] == []
    expected_sources = first_data["bindings"]["sources"]
    assert list(expected_sources) == sorted(slots)
    if rebind:
        replacement = ListSource("x", [99], source_id="replacement").to_config()
        assert replacement != expected_sources["xs"]
        expected_sources["xs"] = replacement
    for path in (second, third):
        data = json.loads(path.read_text())
        # Compare the order of both slot names and keys inside each config.
        assert json.dumps(data["bindings"]["sources"]) == json.dumps(expected_sources)
        assert data["run"] == first_data["run"]


@pytest.mark.parametrize(
    ("change", "after_bind"),
    [
        pytest.param("unbind", (), id="unbind"),
        pytest.param(
            "bind-with-different-keys",
            (),
            id="bind-with-different-keys",
        ),
        pytest.param("bind-with-same-hash", (), id="bind-with-same-hash"),
        pytest.param(
            "bind-with-different-keys",
            ("compile",),
            id="compile",
        ),
        pytest.param(
            "bind-with-different-keys", ("compile", "load-only"), id="compile-load-only"
        ),
        pytest.param(
            "bind-with-different-keys",
            ("compile", "compile"),
            id="compile-twice",
        ),
    ],
)
def test_resaving_a_loaded_job_respects_binding_changes(
    tmp_path: pathlib.Path, change: str, after_bind: tuple[str, ...]
) -> None:
    """Reload keeps the explicit binding change after the missing CSV returns."""
    from orcapod.sources import CSVSource

    left_path = tmp_path / "left.csv"
    right_path = tmp_path / "right.csv"
    replacement = tmp_path / "replacement.csv"
    _ = left_path.write_text("x\n7\n")
    _ = right_path.write_text("x\n8\n")
    _ = replacement.write_text("x\n7\n")

    @function_pod(output_keys="doubled")
    def double(x: int | None) -> int:
        """Double the input value."""
        return 2 * (x or 0)

    left = CSVSource(str(left_path), source_id="left")
    right = CSVSource(str(right_path), source_id="right")

    def record() -> None:
        """Record a node for each source slot."""
        _ = double.pod(left, label="double_left")
        _ = double.pod(right, label="double_right")

    first = _save_small_job(tmp_path, record)
    moved_path = left_path.rename(tmp_path / "moved.csv")
    resaved = tmp_path / "resaved.json"
    _ = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import sys
from orcapod import PipelineJob
from orcapod.core.nodes.source_node import SourceJobNode
from orcapod.sources import CSVSource

original, target, change, replacement, original_hash, *after_bind = sys.argv[1:]
job = PipelineJob.load(original)
assert job.unbound_sources == ["left"]
if change == "unbind":
    left = next(
        node for node in job.dag.nodes()
        if isinstance(node, SourceJobNode) and node.name == "left"
    )
    left.bound_source = None
else:
    keys = "x" if change == "bind-with-different-keys" else None
    source = CSVSource(replacement, source_id="left", record_id_columns=keys)
    if keys is None:
        assert source.content_hash().to_string() == original_hash
    job.bind(sources={"right": source})
for action in after_bind:
    if action == "compile":
        job.compile()
    elif action == "load-only":
        job.run(load_only=True)
job.save(target)
""",
            first,
            str(resaved),
            change,
            str(replacement),
            left.content_hash().to_string(),
            *after_bind,
        ],
        check=True,
    )
    _ = moved_path.rename(left_path)
    _ = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import sys
from orcapod import PipelineJob

saved, expected_name, *after_bind = sys.argv[1:]
job = PipelineJob.load(saved)
if not after_bind:
    assert job.unbound_sources == ["left"]
assert job.sources["right"].source_name == expected_name
""",
            str(resaved),
            "right" if change == "unbind" else "left",
            *after_bind,
        ],
        check=True,
    )
    assert list(json.loads(resaved.read_text())["bindings"]["sources"]) == ["right"]


def test_loaded_function_node_with_nothing_stored_returns_zero_rows(
    saved: pathlib.Path, tmp_path: pathlib.Path
) -> None:
    """A node saved with nothing stored reads zero rows with its columns."""

    def nothing_stored(data: dict[str, Any]) -> None:
        """Mark the node as saved with nothing stored."""
        data["run"]["expected_rows"]["dbl"] = 0

    path = _rewrite_job_file(saved, tmp_path, nothing_stored)
    node = PipelineJob.load(path, database=InMemoryArrowDatabase()).nodes["dbl"]
    with warnings.catch_warnings():
        # Zero expected and zero found: nothing to warn about.
        warnings.simplefilter("error", OrcapodDatabaseContentWarning)
        table = node.as_table()
    assert table.num_rows == 0
    assert table.column_names == ["id", "dbl"]
    assert list(node.iter_data()) == []


def test_file_without_the_expected_rows_section_reads_without_a_check(
    saved: pathlib.Path, tmp_path: pathlib.Path
) -> None:
    """The section is optional: deleting it changes nothing but the check."""

    def drop_section(data: dict[str, Any]) -> None:
        """Remove the advisory section, by hand."""
        del data["run"]["expected_rows"]

    path = _rewrite_job_file(saved, tmp_path, drop_section)
    with warnings.catch_warnings():
        warnings.simplefilter("error", OrcapodDatabaseContentWarning)
        job = PipelineJob.load(path, database=InMemoryArrowDatabase())
        assert job.nodes["dbl"].stored_source().as_table().num_rows == 0
        stored = PipelineJob.load(path).nodes["dbl"].stored_source()
        assert stored.as_table().num_rows == 2


def test_a_file_with_the_old_stored_records_flag_loads_without_a_check(
    saved: pathlib.Path, tmp_path: pathlib.Path
) -> None:
    """The ITL-904 flag of an earlier file is not used: it never raises or warns."""

    def old_flag(data: dict[str, Any]) -> None:
        """Write the file as before ITL-1043: the flag, no section."""
        del data["run"]["expected_rows"]
        data["run"]["node_has_stored_records"] = {"dbl": True}

    path = _rewrite_job_file(saved, tmp_path, old_flag)
    with warnings.catch_warnings():
        warnings.simplefilter("error", OrcapodDatabaseContentWarning)
        node = PipelineJob.load(path, database=InMemoryArrowDatabase()).nodes["dbl"]
        assert node.as_table().num_rows == 0


def test_loaded_function_node_without_store_says_how_to_attach_one(
    saved: pathlib.Path, tmp_path: pathlib.Path
) -> None:
    """Without a database, every read method says how to attach one."""

    def drop_store(data: dict[str, Any]) -> None:
        """Remove the saved store configuration."""
        data["bindings"]["database"] = None

    job = PipelineJob.load(_rewrite_job_file(saved, tmp_path, drop_store))
    node = job.nodes["dbl"]
    assert node.load_status == LoadStatus.UNAVAILABLE
    reads = (node.as_table, lambda: list(node.iter_data()), node.get_all_records)
    for read in reads:
        with pytest.raises(RuntimeError) as excinfo:
            _ = read()
        message = str(excinfo.value)
        assert "was loaded without a database" in message
        assert "PipelineJob.load(path, database=...)" in message
        assert "job.bind(database=...)" in message
        assert "no database attached" not in message


def test_binding_a_store_makes_a_storeless_loaded_node_readable(
    saved: pathlib.Path, tmp_path: pathlib.Path
) -> None:
    """``job.bind(database=...)`` makes a loaded node readable."""

    def drop_store(data: dict[str, Any]) -> None:
        """Remove the saved store configuration."""
        data["bindings"]["database"] = None

    job = PipelineJob.load(_rewrite_job_file(saved, tmp_path, drop_store))
    job.bind(database=DeltaTableDatabase(str(saved / "store")))
    assert job.nodes["dbl"].stored_source().as_table().num_rows == 2


def test_loaded_job_replays_available_branches(saved: pathlib.Path) -> None:
    """A full run can replay branches with no misses and skip unbound slots."""
    summary = _load(saved).run()
    assert summary.nodes["inc"].reused == 2
    assert "dbl" not in summary.nodes


def _loaded_operator_only_job(tmp_path: pathlib.Path) -> PipelineJob:
    """Load a job whose two CSV inputs can both be reconstructed."""
    from orcapod.sources import CSVSource

    (tmp_path / "a.csv").write_text("id,a\n0,1\n1,2\n")
    (tmp_path / "b.csv").write_text("id,b\n0,3\n1,4\n")

    def record() -> None:
        """Join two CSV sources, which are rebuilt on load."""
        left = CSVSource(
            str(tmp_path / "a.csv"),
            tag_columns=["id"],
            tag_only_columns=True,
            source_id="a",
        )
        right = CSVSource(
            str(tmp_path / "b.csv"),
            tag_columns=["id"],
            tag_only_columns=True,
            source_id="b",
        )
        _ = Join()(left, right, label="joined")

    job = PipelineJob.load(_save_small_job(tmp_path, record))
    assert job.unbound_sources == []
    return job


@pytest.mark.parametrize("method", ["run", "run_async"])
def test_loaded_operator_only_job_runs(tmp_path: pathlib.Path, method: str) -> None:
    """A loaded job runs over reconstructed operators and sources."""
    import asyncio

    job = _loaded_operator_only_job(tmp_path)
    if method == "run_async":
        _ = asyncio.run(job.run_async())
    else:
        _ = job.run()
    assert job.nodes["joined"].as_table().num_rows == 2


def test_loaded_operator_logs_under_the_new_run_key(tmp_path: pathlib.Path) -> None:
    """Logging after a full load keeps the new results separate from the saved run."""
    from orcapod.sources import CSVSource
    from orcapod.types import CacheMode

    job = _loaded_operator_only_job(tmp_path)
    node = job.nodes["joined"]
    assert job.database is not None
    node.attach_databases(job.database.at(*job.name), cache_mode=CacheMode.LOG)
    _ = job.run()
    first_hash = node.content_hash()
    assert node.get_all_records().num_rows == 2
    replacement = tmp_path / "replacement.csv"
    _ = replacement.write_text("id,a\n0,10\n")
    job.bind(
        sources={
            "a": CSVSource(
                str(replacement),
                tag_columns=["id"],
                tag_only_columns=True,
                source_id="replacement",
            )
        }
    )
    _ = job.run()
    assert node.content_hash() != first_hash
    assert node.get_all_records()["a"].to_pylist() == [10]


@pytest.mark.parametrize("route", ["row", "batch"])
def test_loaded_operator_logs_an_empty_async_run_under_the_new_key(
    tmp_path: pathlib.Path, route: str
) -> None:
    """An empty LOG run hides the previous run's records on both async routes."""
    from orcapod.sources import CSVSource
    from orcapod.types import CacheMode

    def csv(name: str, source_id: str, rows: str) -> CSVSource:
        path = tmp_path / name
        _ = path.write_text(rows)
        return CSVSource(
            path, tag_columns=["id"], tag_only_columns=True, source_id=source_id
        )

    if route == "row":
        job = _loaded_operator_only_job(tmp_path)
        label = "joined"
    else:

        def record() -> None:
            source = csv("a.csv", "a", "id,a\n0,1\n")
            _ = Filter({"id": 0})(source, label="filtered")

        job = PipelineJob.load(_save_small_job(tmp_path, record))
        label = "filtered"
    node = job.nodes[label]
    assert job.database is not None
    node.attach_databases(job.database.at(*job.name), cache_mode=CacheMode.LOG)
    _ = job.run()
    first_hash = node.content_hash()
    assert node.get_all_records().num_rows > 0

    replacement = csv("replacement.csv", "replacement", "id,a\n99,10\n")
    job.bind(sources={"a": replacement})
    graph_hash = hash(node)
    _ = asyncio.run(job.run_async())
    assert node.as_table().num_rows == 0
    assert node.content_hash() != first_hash
    assert node.get_all_records() is None
    assert hash(node) == graph_hash
    path = tmp_path / "empty.json"
    job.save(path)
    assert PipelineJob.load(path).nodes[label].get_all_records() is None


@function_pod(output_keys="result")
def _increment(value: int) -> int:
    """Add one to a CSV value."""
    return value + 1


def test_saving_after_direct_function_run_updates_only_completed_nodes(
    tmp_path: pathlib.Path,
) -> None:
    """A stored view selects the new run and keeps untouched historical branches."""
    from orcapod.sources import CSVSource

    def source(name: str, value: int) -> CSVSource:
        path = tmp_path / f"{name}.csv"
        _ = path.write_text(f"id,value\n0,{value}\n")
        return CSVSource(
            path, source_id=name, tag_columns=["id"], tag_only_columns=True
        )

    def record() -> None:
        _ = _increment.pod(source("a", 1), label="first")
        _ = _increment.pod(source("b", 2), label="second")

    job = PipelineJob.load(_save_small_job(tmp_path, record))
    job.bind(sources={"a": source("new-a", 17), "b": source("new-b", 99)})
    assert job.nodes["first"].run().as_table()["result"].to_pylist() == [18]

    resaved = tmp_path / "resaved.json"
    job.save(resaved)
    stored = PipelineJob.load(resaved, read_only=True)
    assert stored.nodes["first"].as_table()["result"].to_pylist() == [18]
    assert stored.nodes["second"].as_table()["result"].to_pylist() == [3]


@pytest.mark.parametrize("method", ["run", "execute"])
def test_loaded_operator_executes_directly(tmp_path: pathlib.Path, method: str) -> None:
    """Restored operators run directly."""
    job = _loaded_operator_only_job(tmp_path)
    node = job.nodes["joined"]
    args = (job.nodes["a"], job.nodes["b"]) if method == "execute" else ()
    assert getattr(node, method)(*args).as_table().num_rows == 2


def test_loaded_job_without_a_store_cannot_run(
    saved: pathlib.Path, tmp_path: pathlib.Path
) -> None:
    """A loaded job needs a database to run."""

    def drop_store(data: dict[str, Any]) -> None:
        """Remove the saved store configuration."""
        data["bindings"]["database"] = None

    job = PipelineJob.load(_rewrite_job_file(saved, tmp_path, drop_store))
    with pytest.raises(ValueError, match="requires a database"):
        _ = job.run()


def test_loaded_function_node_executes_with_stored_results(saved: pathlib.Path) -> None:
    """``execute()`` on a read-only node can replay all available results."""
    job = _load(saved)
    job.bind(sources={"dsrc": _dict_source()})
    assert job.nodes["dbl"].execute(job.nodes["dsrc"]).as_table().num_rows == 2


def test_loaded_function_node_async_execute_with_no_inputs(saved: pathlib.Path) -> None:
    """A read-only node with an empty input closes its output without error."""
    import asyncio

    from orcapod.channels import Channel

    job = _load(saved)
    job.bind(sources={"dsrc": _dict_source()})
    node = job.nodes["dbl"]
    inputs: Channel[Any] = Channel()
    output: Channel[Any] = Channel()

    async def run() -> list[Any]:
        """Run the node, then drain its output (which must be closed)."""
        await inputs.writer.close()
        await node.async_execute(inputs.reader, output.writer)
        return [item async for item in output.reader]

    assert asyncio.run(asyncio.wait_for(run(), timeout=10)) == []


# ---------------------------------------------------------------------------
# Operator nodes
# ---------------------------------------------------------------------------


def test_loaded_operator_node_reads_empty_and_says_it_has_not_run(
    saved: pathlib.Path,
) -> None:
    """A loaded operator node, like every node, is empty until it runs (ITL-1095): no
    read raises, and its head points to ``run()`` and ``stored_source()``."""
    from orcapod.core.streams import ViewStatus

    node = _load(saved).nodes["joined"]
    assert node.as_table().num_rows == 0
    assert list(node.iter_data()) == []
    head = node.head()
    assert head.status is ViewStatus.NOT_COMPUTED
    assert "stored_source()" in head.header()


# ---------------------------------------------------------------------------
# Sources
# ---------------------------------------------------------------------------


def test_in_memory_sources_are_logged_at_info_with_the_remedy(
    saved: pathlib.Path, caplog: pytest.LogCaptureFixture
) -> None:
    """In-memory sources are logged at INFO with the consequence and remedy."""
    caplog.set_level(logging.DEBUG, logger="orcapod.pipeline.job")
    _ = _load(saved)
    job_records = [r for r in caplog.records if r.name == "orcapod.pipeline.job"]
    assert not [r for r in job_records if r.levelno >= logging.WARNING]
    messages = {r.getMessage() for r in job_records if r.levelno == logging.INFO}
    assert (
        "Source 'dsrc' (dict) keeps its data in memory and is not saved with the job; "
        "the loaded job has no data for it. Stored function-node results are still "
        "readable from the database. To read source node 'dsrc' itself, bind a source: "
        "job.bind(sources={'dsrc': <source>})."
    ) in messages
    assert any(m.startswith("Source 'asrc' (arrow_table) keeps") for m in messages)
    assert any(m.startswith("Source 'lsrc' (list) keeps") for m in messages)


def test_unreconstructable_file_source_is_a_warning_with_the_reason(
    saved: pathlib.Path, tmp_path: pathlib.Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A source that fails to rebuild is a WARNING carrying the reason."""
    missing = str(tmp_path / "gone.csv")

    def move_csv(data: dict[str, Any]) -> None:
        """Point the CSV source at a file that does not exist."""
        data["bindings"]["sources"]["csrc"]["file_path"] = missing

    caplog.set_level(logging.INFO, logger="orcapod.pipeline.job")
    job = PipelineJob.load(_rewrite_job_file(saved, tmp_path, move_csv))
    warnings = [
        r.getMessage()
        for r in caplog.records
        if r.name == "orcapod.pipeline.job" and r.levelno == logging.WARNING
    ]
    assert len(warnings) == 1
    assert warnings[0].startswith(
        "Could not reconstruct source 'csrc' (csv) from its saved config: "
    )
    # The type of the error, never its text (ITL-1391).
    assert "gone.csv" not in warnings[0]
    assert warnings[0].endswith(
        "Stored function-node results are still readable from the database. To read "
        "source node 'csrc' itself, bind a source: job.bind(sources={'csrc': <source>})."
    )
    # The stored results downstream of the missing source are still readable.
    assert job.nodes["inc"].stored_source().as_table().num_rows == 2


def test_unreconstructable_store_is_a_warning_with_the_remedy(
    saved: pathlib.Path, tmp_path: pathlib.Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A store that fails to rebuild is a WARNING with the remedy."""

    def break_store(data: dict[str, Any]) -> None:
        """Replace the database configuration with an unknown type."""
        data["bindings"]["database"] = {"type": "no_such_store_type"}

    caplog.set_level(logging.INFO, logger="orcapod.pipeline.job")
    _ = PipelineJob.load(_rewrite_job_file(saved, tmp_path, break_store))
    warnings = [
        r.getMessage()
        for r in caplog.records
        if r.name == "orcapod.pipeline.job" and r.levelno == logging.WARNING
    ]
    assert len(warnings) == 1
    assert warnings[0].startswith(
        "Could not reconstruct the database from its saved config: "
    )
    assert warnings[0].endswith(
        "Node results cannot be read until a database is given: "
        "PipelineJob.load(path, database=...) or job.bind(database=...)."
    )


def test_file_source_nodes_are_readable_after_load(saved: pathlib.Path) -> None:
    """CSV and Delta sources are rebuilt, so their nodes are readable."""
    job = _load(saved)
    assert job.nodes["csrc"].as_table().num_rows == 2
    assert job.nodes["tsrc"].as_table().num_rows == 2


def test_in_memory_source_node_is_readable_after_bind(saved: pathlib.Path) -> None:
    """An in-memory source node is readable once a source is bound to it."""
    job = _load(saved)
    job.bind(sources={"dsrc": _dict_source()})
    assert job.nodes["dsrc"].as_table().num_rows == 2


@pytest.mark.parametrize("method", ["as_table", "iter_data"])
def test_loaded_replay_operator_reads_an_absent_cache_table_as_no_rows(
    tmp_path: pathlib.Path, method: str
) -> None:
    """The database is the source of truth: no table under the node's key is no rows.

    The job file records the operator's run content hash (ITL-1043), so the loaded node
    knows its key and reads as a running node does. A file without that hash raises
    instead; see ``test_loaded_operator_cache.py``.
    """
    from orcapod.types import CacheMode

    node = _loaded_operator_only_job(tmp_path).nodes["joined"]
    node.attach_databases(InMemoryArrowDatabase(), cache_mode=CacheMode.REPLAY)
    result = getattr(node, method)()
    if method == "iter_data":
        assert list(result) == []
    else:
        assert result.num_rows == 0


def test_loaded_job_is_runnable_with_bound_inputs(tmp_path: pathlib.Path) -> None:
    """A restored operator over bound sources can run."""
    job = _loaded_operator_only_job(tmp_path)
    assert job.is_runnable("joined")


@pytest.mark.parametrize(
    "ephemeral_modes", [(False,), (True,), (False, True), (True, False)]
)
def test_latest_readable_result_wins_across_both_stores(
    ephemeral_modes: tuple[bool, ...],
) -> None:
    """Readback picks the newest recomputation regardless of its result database."""
    import time
    from orcapod.core.nodes.function_node import FunctionJobNode
    from orcapod.protocols.core_protocols import FunctionPodProtocol

    def timestamp(x: int) -> int:
        """Produce a distinct result for each explicitly requested computation."""
        return time.monotonic_ns() + x

    source = _dict_source()
    pod = function_pod(output_keys="value")(timestamp).pod
    assert isinstance(pod, FunctionPodProtocol)
    # One node per mode over the same three databases: the flag is fixed when a
    # node is made (ITL-2184).
    pipeline, results, ephemeral_results = (InMemoryArrowDatabase() for _ in range(3))
    tag, data = next(source.iter_data())
    expected = None
    node = None
    for ephemeral in ephemeral_modes:
        node = FunctionJobNode(
            pod,
            source,
            pipeline_database=pipeline,
            result_database=results,
            ephemeral_database=ephemeral_results,
            ephemeral=ephemeral,
        )
        _, result = node.execute_data(tag, data)
        assert result is not None
        expected = result["value"]
    assert node is not None
    node.clear_cache()
    # A cleared node is empty until it runs (ITL-1095); the readback of the entry, the
    # lookup a run makes, picks the newest recomputation from whichever database holds it.
    assert node.as_table().num_rows == 0
    loaded = node.get_cached_results([node.compute_instance_id(tag, data)])
    assert [result["value"] for _, result in loaded.values()] == [expected]
