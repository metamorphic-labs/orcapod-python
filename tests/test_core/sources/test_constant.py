"""``Constant``: a provisional source of one row of constant values (ITL-2213).

The design is ``docs/dev/specs/itl-2213-constant-source.md``. Tests use the public
interface: the source's constructor, its stream methods, a function pod over it, a job
(bind, run on both orchestrators, save and load).
"""

from __future__ import annotations

import copy
import datetime
import decimal
import json
import threading
import gc
import logging
import pathlib
import subprocess
import sys
import textwrap
import warnings
import weakref
from typing import Any

import pyarrow as pa
import pytest

from orcapod import PipelineJob, function_pod
from orcapod.core.operators import AddTags
from orcapod.databases import InMemoryArrowDatabase
from orcapod.errors import (
    InconsistentSourceError,
    InputValidationError,
    ProvisionalHashWarning,
    SourceSlotNameCollisionError,
)
from orcapod.pipeline import AsyncPipelineOrchestrator, SyncPipelineOrchestrator
from orcapod.sources import (
    PROVISIONAL_SOURCES,
    ArrowTableSource,
    Constant,
    DictSource,
)
from orcapod.utils.schema_utils import ReservedColumnNameError
from orcapod.utils.provisional import (
    recording_provisional_uses,
    reset_provisional_use_warnings,
    warn_provisional_use,
)

pytestmark = pytest.mark.filterwarnings("ignore::orcapod.errors.ProvisionalHashWarning")

CALLS: list[tuple[float, str]] = []


@function_pod(output_keys="out")
def scaled(img: float, threshold: float, mode: str) -> float:
    """Scale ``img`` by ``threshold``, doubled in ``fast`` mode; counts its calls."""
    CALLS.append((threshold, mode))
    return img * threshold * (2.0 if mode == "fast" else 1.0)


@function_pod(output_keys="out")
def thresholded(img: float, threshold: float) -> float:
    """Scale ``img`` by ``threshold``."""
    return img * threshold


TAGS = ("subject", "session")
DATA = ("img", "weight")


def _images(*, reverse: bool = False) -> ArrowTableSource:
    """Two tag columns and two data columns, in the declared or reversed arrangement."""
    columns: dict[str, pa.Array[Any]] = {
        "subject": pa.array(["m1", "m1", "m2"], pa.large_string()),
        "session": pa.array([1, 2, 1], pa.int64()),
        "img": pa.array([1.0, 2.0, 3.0], pa.float64()),
        "weight": pa.array([10, 20, 30], pa.int64()),
    }
    names = list(columns)
    tags = list(TAGS)
    if reverse:
        names.reverse()
        tags.reverse()
    schema = pa.schema([pa.field(n, columns[n].type, False) for n in names])
    return ArrowTableSource(
        pa.table({n: columns[n] for n in names}, schema=schema),
        tag_columns=tags,
        tag_only_columns=True,
        source_id="images",
    )


def _rows(table: pa.Table) -> list[dict[str, Any]]:
    """The rows of ``table`` by name, sorted by the tags."""
    return sorted(table.to_pylist(), key=lambda row: (row["subject"], row["session"]))


# ---------------------------------------------------------------------------
# Shape and identity
# ---------------------------------------------------------------------------


def test_one_row_no_tags_columns_in_name_order_non_nullable() -> None:
    source = Constant(threshold=0.5, mode="fast", flag=True, count=3, blob=b"\x00\x01")
    tag_keys, data_keys = source.keys()
    assert tag_keys == ()
    assert data_keys == ("blob", "count", "flag", "mode", "threshold")
    table = source.as_table()
    assert table.num_rows == 1
    assert table.schema == pa.schema(
        [
            pa.field("blob", pa.large_binary(), False),
            pa.field("count", pa.int64(), False),
            pa.field("flag", pa.bool_(), False),
            pa.field("mode", pa.large_string(), False),
            pa.field("threshold", pa.float64(), False),
        ]
    )
    assert table.to_pylist() == [
        {
            "blob": b"\x00\x01",
            "count": 3,
            "flag": True,
            "mode": "fast",
            "threshold": 0.5,
        }
    ]
    tag_schema, data_schema = source.output_schema()
    assert dict(tag_schema) == {}
    assert dict(data_schema) == {
        "blob": bytes,
        "count": int,
        "flag": bool,
        "mode": str,
        "threshold": float,
    }
    assert source.values == {
        "blob": b"\x00\x01",
        "count": 3,
        "flag": True,
        "mode": "fast",
        "threshold": 0.5,
    }


def test_record_id_is_the_position_and_default_id_is_the_table_hash() -> None:
    source = Constant(threshold=0.5, mode="fast")
    assert source.source_id.startswith("constant_v1:arrow_v1:")
    table = source.as_table(columns={"system_tags": True, "source": True})
    record_ids = [n for n in table.column_names if n.startswith("_tag_record_id::")]
    assert len(record_ids) == 1
    assert table.column(record_ids[0]).to_pylist() == ["row_0"]
    assert table.column("_source_threshold").to_pylist() == [
        f"{source.source_id}::row_0::threshold"
    ]


def test_a_given_source_id_is_the_name() -> None:
    source = Constant({"threshold": 0.5}, source_id="default_threshold")
    assert source.source_id == "constant_v1:default_threshold"
    assert source.source_name == "default_threshold"


def test_keyword_order_changes_no_hash_or_source_id() -> None:
    forms = [
        Constant(threshold=0.5, mode="fast", flag=False),
        Constant(flag=False, mode="fast", threshold=0.5),
        Constant(mode="fast", threshold=0.5, flag=False),
        Constant({"flag": False, "threshold": 0.5, "mode": "fast"}),
    ]
    first = forms[0]
    assert all(form is first for form in forms[1:])
    # A given name, in several orders, is one source too.
    named = [
        Constant(threshold=0.5, mode="fast", source_id="n"),
        Constant(mode="fast", threshold=0.5, source_id="n"),
    ]
    assert named[0] is named[1]
    # Different objects with the same values in another order give equal identities:
    # compare against a freshly built source after the first one is gone.
    identity = (
        first.source_id,
        first.content_hash(),
        first.pipeline_hash(),
        first.as_table(columns={"all_info": True}),
    )
    gone = weakref.ref(first)
    del forms, first
    gc.collect()
    # The second half is cold: no reference keeps the first object alive.
    assert gone() is None
    again = Constant(mode="fast", flag=False, threshold=0.5)
    assert again.source_id == identity[0]
    assert again.content_hash() == identity[1]
    assert again.pipeline_hash() == identity[2]
    assert again.as_table(columns={"all_info": True}).equals(identity[3])


def test_a_value_enters_the_default_source_id_and_the_row_hash() -> None:
    low, high = Constant(threshold=0.5), Constant(threshold=0.7)
    assert low.source_id != high.source_id
    assert low.pipeline_hash() == high.pipeline_hash()
    named_low = Constant(threshold=0.5, source_id="t")
    named_high = Constant(threshold=0.7, source_id="t")
    assert named_low.source_id == named_high.source_id
    rows_low = list(named_low.iter_data())
    rows_high = list(named_high.iter_data())
    assert rows_low[0][1].content_hash() != rows_high[0][1].content_hash()


def test_bool_int_and_float_are_three_values() -> None:
    sources = [Constant(x=True), Constant(x=1), Constant(x=1.0)]
    assert len({id(s) for s in sources}) == 3
    assert len({s.source_id for s in sources}) == 3
    assert [s.as_table().schema.field("x").type for s in sources] == [
        pa.bool_(),
        pa.int64(),
        pa.float64(),
    ]


# ---------------------------------------------------------------------------
# Sharing
# ---------------------------------------------------------------------------


def test_a_second_equal_constant_is_the_same_object_with_unchanged_state() -> None:
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        first = Constant(threshold=0.25, mode="slow", source_id="shared_state")
        before = (
            first.source_id,
            first.content_hash(),
            first.as_table(columns={"all_info": True}),
        )
        second = Constant(mode="slow", threshold=0.25, source_id="shared_state")
    assert second is first
    assert (
        first.source_id,
        first.content_hash(),
        first.as_table(columns={"all_info": True}),
    )[:2] == before[:2]
    assert first.as_table(columns={"all_info": True}).equals(before[2])
    assert first.values == {"mode": "slow", "threshold": 0.25}
    provisional = [w for w in caught if issubclass(w.category, ProvisionalHashWarning)]
    # At most one warning (none if Constant was built earlier in the process).
    assert len(provisional) <= 1


def test_constant_warns_once_per_process() -> None:
    reset_provisional_use_warnings()
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        _ = Constant(threshold=0.125)
        _ = Constant(threshold=0.125)
        _ = Constant(threshold=0.375)
    provisional_warnings = [
        w for w in caught if issubclass(w.category, ProvisionalHashWarning)
    ]
    assert len(provisional_warnings) == 1
    assert "Constant is provisional" in str(provisional_warnings[0].message)
    assert PROVISIONAL_SOURCES["Constant"] == "ITL-2213"
    assert Constant.PROVISIONAL is True


def test_different_values_or_names_are_different_objects() -> None:
    base = Constant(threshold=0.5)
    assert Constant(threshold=0.6) is not base
    assert Constant(threshold=0.5, source_id="named") is not base
    assert Constant(threshold=0.5, mode="fast") is not base


def test_the_shared_map_does_not_keep_a_discarded_constant_alive() -> None:
    source = Constant(threshold=0.875, source_id="discarded")
    ref = weakref.ref(source)
    assert Constant(threshold=0.875, source_id="discarded") is source
    del source
    gc.collect()
    assert ref() is None
    fresh = Constant(threshold=0.875, source_id="discarded")
    assert fresh.values == {"threshold": 0.875}


@pytest.mark.parametrize(
    ("attribute", "value"),
    [
        ("label", "renamed"),
        ("label", None),
        ("data_context", "std:v1:default"),
        ("data_context", None),
    ],
)
def test_a_constant_cannot_be_changed(attribute: str, value: Any) -> None:
    # Review item 2 on PR 753: a setter on a shared Constant changed every equal one.
    source = Constant(x=101, source_id="immutable")
    before = (source.label, source.data_context, source.data_context_key)
    with pytest.raises(TypeError, match="shared by every equal construction"):
        setattr(source, attribute, value)
    again = Constant(x=101, source_id="immutable")
    assert again is source
    assert (again.label, again.data_context, again.data_context_key) == before
    assert again.label == "Constant"
    assert again.as_table().column("x").to_pylist() == [101]


def test_copies_of_a_constant_are_the_constant() -> None:
    # Review item 5 on PR 753: copy and deepcopy raised.
    source = Constant(x=1, mode="fast")
    assert copy.copy(source) is source
    assert copy.deepcopy(source) is source
    assert copy.deepcopy({"s": source})["s"] is source


def test_a_constant_built_by_a_warning_handler_is_the_one_object() -> None:
    # Review item 3 on PR 753: a warning handler building an equal Constant during
    # the first construction got another object with the same source id.
    reset_provisional_use_warnings()
    held: list[Constant] = []
    original = warnings.showwarning
    busy = threading.local()

    def handler(*args: Any, **kwargs: Any) -> None:
        if not getattr(busy, "on", False):
            busy.on = True
            try:
                held.append(Constant(x=771))
            finally:
                busy.on = False

    gc.collect()
    with warnings.catch_warnings():
        warnings.simplefilter("always")
        warnings.showwarning = handler
        try:
            outer = Constant(x=771)
        finally:
            warnings.showwarning = original
    assert len(held) == 1
    assert held[0] is outer
    assert Constant(x=771) is outer


def test_a_warning_handler_building_a_constant_sees_one_warning() -> None:
    # Re-check of review item 3 on PR 753: the once-per-process record was written
    # after warnings.warn returned, so a handler building a Constant ran twice.
    reset_provisional_use_warnings()
    calls: list[str] = []
    held: list[Constant] = []

    def handler(message: Any, category: type, *args: Any, **kwargs: Any) -> None:
        calls.append(category.__name__)
        if len(calls) == 1:
            held.append(Constant(x=772))

    gc.collect()
    with warnings.catch_warnings():
        warnings.simplefilter("always")
        warnings.showwarning = handler
        outer = Constant(x=772)
    assert calls == ["ProvisionalHashWarning"]
    assert held == [outer]
    assert held[0] is outer


def test_a_warning_handler_building_a_constant_every_time_does_not_recurse() -> None:
    # Re-check of review item 3 on PR 753: a handler building a Constant on every
    # call recursed until RecursionError.
    reset_provisional_use_warnings()
    held: list[Constant] = []

    def handler(*args: Any, **kwargs: Any) -> None:
        held.append(Constant(x=773))

    gc.collect()
    with warnings.catch_warnings():
        warnings.simplefilter("always")
        warnings.showwarning = handler
        outer = Constant(x=773)
    assert len(held) == 1
    assert held[0] is outer
    assert Constant(x=773) is outer


_CROSS_THREAD_HANDLER = textwrap.dedent("""
    import threading
    import warnings

    from orcapod.core.operators import Batch
    from orcapod.sources import Constant

    warnings.simplefilter("always")
    in_handler = threading.Event()
    built: list[Constant] = []

    def handler(message, category, *args, **kwargs):
        if "Batch is provisional" not in str(message):
            return
        in_handler.set()
        # Give the other thread time to enter Constant's construction (and, before
        # the fix, take its interning lock) while this thread holds the
        # provisional-warning helper's lock; then build a Constant here.
        lock = Constant._shared_lock
        for _ in range(200):
            if not lock.acquire(blocking=False):
                break
            lock.release()
            threading.Event().wait(0.005)
        built.append(Constant(x=775))

    warnings.showwarning = handler
    first = threading.Thread(target=lambda: Batch(batch_size=2), daemon=True)
    first.start()
    assert in_handler.wait(10)
    second = threading.Thread(target=lambda: built.append(Constant(x=775)), daemon=True)
    second.start()
    first.join(10)
    second.join(10)
    assert not first.is_alive() and not second.is_alive(), "deadlock"
    assert len(built) == 2 and built[0] is built[1], built
    assert Constant(x=775) is built[0]
""")


def test_a_warning_handler_on_another_thread_building_a_constant_does_not_deadlock() -> (
    None
):
    # Review item on PR 753 (constant_source.py:178): Constant called the
    # provisional-warning helper under its interning lock, and the helper runs
    # warning handlers under its own lock; a handler for another provisional
    # feature building a Constant while another thread built one took the two
    # locks in opposite orders. In a fresh process, so a deadlock leaves no held
    # lock behind; the timeout fails the test instead of hanging.
    result = subprocess.run(
        [sys.executable, "-c", _CROSS_THREAD_HANDLER],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr


def test_a_use_on_another_thread_warns_when_the_first_warning_raised() -> None:
    # Review body item (trivial) on PR 753: the helper marked a name issued before
    # warnings.warn ran, so a use on another thread returned while the first use's
    # handler was still running, and was not warned when that handler raised.
    reset_provisional_use_warnings()
    calls: list[str] = []
    other_done = threading.Event()
    other_errors: list[BaseException] = []

    def other_use() -> None:
        try:
            warn_provisional_use(
                "ConcurrentFeature", "concurrent", record_identity=False
            )
        except BaseException as error:  # reported to the main thread
            other_errors.append(error)
        finally:
            other_done.set()

    other = threading.Thread(target=other_use, name="other", daemon=True)

    def handler(message: Any, category: type, *args: Any, **kwargs: Any) -> None:
        calls.append(threading.current_thread().name)
        if len(calls) == 1:
            # A use on another thread while this warning is being shown: it either
            # returns at once (the defect) or waits for this call to end.
            other.start()
            _ = other_done.wait(0.5)
            raise RuntimeError("handler failed")

    original = warnings.showwarning
    with warnings.catch_warnings():
        warnings.simplefilter("always")
        warnings.showwarning = handler
        try:
            with pytest.raises(RuntimeError, match="handler failed"):
                warn_provisional_use(
                    "ConcurrentFeature", "concurrent", record_identity=False
                )
            other.join(10)
        finally:
            warnings.showwarning = original
    assert not other.is_alive()
    assert other_errors == []
    assert len(calls) == 2
    assert calls[1] == "other"


def test_an_error_filter_raises_on_every_use() -> None:
    reset_provisional_use_warnings()
    with warnings.catch_warnings():
        warnings.simplefilter("error", ProvisionalHashWarning)
        with pytest.raises(ProvisionalHashWarning):
            _ = Constant(x=774)
        with pytest.raises(ProvisionalHashWarning):
            _ = Constant(x=774)


def test_a_shared_constant_records_its_use_when_built_again() -> None:
    # Review item 6 on PR 753: an equal construction skipped the provisional record.
    source = Constant(x=1)
    with recording_provisional_uses() as used:
        again = Constant(x=1)
    assert again is source
    assert used == {"Constant"}


# ---------------------------------------------------------------------------
# Refusals
# ---------------------------------------------------------------------------


class _Str(str):
    pass


class _Int(int):
    pass


@pytest.mark.parametrize(
    ("value", "error", "match"),
    [
        (None, TypeError, "'NoneType' is not accepted"),
        (decimal.Decimal("1.5"), TypeError, "'Decimal' is not accepted"),
        (datetime.datetime(2026, 1, 1), TypeError, "'datetime' is not accepted"),
        (datetime.date(2026, 1, 1), TypeError, "'date' is not accepted"),
        ([1, 2], TypeError, "'list' is not accepted"),
        ({"a": 1}, TypeError, "'dict' is not accepted"),
        (_Str("x"), TypeError, "'_Str' is not accepted"),
        (_Int(1), TypeError, "'_Int' is not accepted"),
        (2**63, ValueError, "outside the int64 range"),
        (-(2**63) - 1, ValueError, "outside the int64 range"),
        (float("nan"), ValueError, "must be finite"),
        (float("inf"), ValueError, "must be finite"),
        (float("-inf"), ValueError, "must be finite"),
        (-0.0, ValueError, "hashes it as 0.0"),
    ],
)
def test_a_refused_value_is_refused(value: Any, error: type, match: str) -> None:
    with pytest.raises(error, match=match) as raised:
        Constant(other=1, bad=value)
    assert "'bad'" in str(raised.value)
    # The mapping form refuses the same value.
    with pytest.raises(error, match=match):
        Constant({"bad": value})


def test_int64_bounds_and_zero_are_accepted() -> None:
    source = Constant(low=-(2**63), high=2**63 - 1, zero=0.0)
    assert source.as_table().to_pylist() == [
        {"high": 2**63 - 1, "low": -(2**63), "zero": 0.0}
    ]


@pytest.mark.parametrize(
    ("names", "error"),
    [
        ({"_x": 1}, ReservedColumnNameError),
        ({"a::b": 1}, InputValidationError),
        ({"": 1}, ValueError),
        ({1: 1}, TypeError),
    ],
)
def test_a_refused_name_is_refused(names: dict[Any, Any], error: type) -> None:
    with pytest.raises(error):
        Constant({"ok": 1, **names})


def test_an_empty_constant_is_refused() -> None:
    with pytest.raises(ValueError, match="no value given"):
        Constant()
    with pytest.raises(ValueError, match="no value given"):
        Constant({})
    with pytest.raises(ValueError, match="no value given"):
        Constant(source_id="named")


def test_a_mapping_with_keywords_is_refused() -> None:
    with pytest.raises(TypeError, match="not both"):
        Constant({"threshold": 0.5}, mode="fast")


def test_a_positional_argument_that_is_not_a_mapping_is_refused() -> None:
    with pytest.raises(TypeError, match="must be a mapping"):
        Constant([("threshold", 0.5)])  # pyright: ignore[reportArgumentType]


def test_a_column_named_source_id_is_given_as_a_mapping() -> None:
    source = Constant({"source_id": "abc", "x": 1}, source_id="named")
    assert source.keys() == ((), ("source_id", "x"))
    assert source.source_id == "constant_v1:named"
    assert source.as_table().to_pylist() == [{"source_id": "abc", "x": 1}]


def test_add_tags_wording_is_unchanged() -> None:
    with pytest.raises(
        TypeError,
        match=r"^add_tags: tag 'x': a value of type 'NoneType' is not accepted; "
        r"a constant tag value must be a bool, int, float, str or bytes$",
    ):
        AddTags({"x": None})  # pyright: ignore[reportArgumentType]
    with pytest.raises(
        ValueError,
        match=r"^add_tags: tag 'x': the float value nan is not accepted; "
        r"a constant tag value must be finite$",
    ):
        AddTags({"x": float("nan")})
    with pytest.raises(
        ValueError,
        match=r"^add_tags: tag 'x': the int value 9223372036854775808 is outside "
        r"the int64 range$",
    ):
        AddTags({"x": 2**63})
    # AddTags keeps accepting -0.0: a tag enters no source id.
    assert AddTags({"x": -0.0}).tags["x"] == 0.0


# ---------------------------------------------------------------------------
# A function pod over a Constant
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("reverse", [False, True])
def test_every_row_receives_the_values(reverse: bool) -> None:
    stream = scaled.pod(_images(reverse=reverse), Constant(threshold=0.5, mode="fast"))
    assert set(stream.keys()[0]) == set(TAGS)
    assert stream.keys()[1] == ("out",)
    assert _rows(stream.as_table()) == [
        {"subject": "m1", "session": 1, "out": 1.0},
        {"subject": "m1", "session": 2, "out": 2.0},
        {"subject": "m2", "session": 1, "out": 3.0},
    ]


def test_arrangements_give_one_result() -> None:
    results = []
    for reverse in (False, True):
        stream = scaled.pod(
            _images(reverse=reverse), Constant(mode="fast", threshold=0.5)
        )
        # Source info is left out: an output's token holds a random result id.
        table = stream.as_table(columns={"system_tags": True})
        results.append(
            (
                stream.content_hash(),
                stream.pipeline_hash(),
                sorted(table.column_names),
                _rows(table.select(sorted(table.column_names))),
            )
        )
    assert results[0] == results[1]


def test_an_unused_constant_column_is_dropped_by_the_automatic_select(
    caplog: pytest.LogCaptureFixture,
) -> None:
    constant = Constant(threshold=0.5, mode="fast")
    with caplog.at_level(logging.INFO):
        stream = thresholded.pod(_images(), constant)
    assert any("mode" in record.getMessage() for record in caplog.records)
    assert _rows(stream.as_table()) == [
        {"subject": "m1", "session": 1, "out": 0.5},
        {"subject": "m1", "session": 2, "out": 1.0},
        {"subject": "m2", "session": 1, "out": 1.5},
    ]
    with pytest.raises(ValueError, match="mode"):
        thresholded.pod(_images(), constant, strict_columns=True)


# ---------------------------------------------------------------------------
# In a job
# ---------------------------------------------------------------------------


def _job(constant: Constant, *, reverse: bool = False) -> PipelineJob:
    job = PipelineJob(name="constant_job", database=InMemoryArrowDatabase())
    with job:
        scaled.pod(_images(reverse=reverse), constant, label="scaled")
    return job


def _job_rows(job: PipelineJob) -> list[dict[str, Any]]:
    return _rows(job.nodes["scaled"].as_table())


@pytest.mark.parametrize(
    "orchestrator", [SyncPipelineOrchestrator, AsyncPipelineOrchestrator]
)
@pytest.mark.parametrize("reverse", [False, True])
def test_a_job_over_a_constant_on_both_orchestrators(
    orchestrator: type, reverse: bool
) -> None:
    job = _job(
        Constant(threshold=0.5, mode="slow", source_id="params"), reverse=reverse
    )
    job.run(orchestrator=orchestrator())
    assert _job_rows(job) == [
        {"subject": "m1", "session": 1, "out": 0.5},
        {"subject": "m1", "session": 2, "out": 1.0},
        {"subject": "m2", "session": 1, "out": 1.5},
    ]


def test_rebinding_the_slot_recomputes_and_the_same_value_is_served_from_the_cache() -> (
    None
):
    first = Constant(threshold=0.5, mode="slow", source_id="params")
    job = _job(first)
    CALLS.clear()
    job.run()
    assert len(CALLS) == 3
    assert [row["out"] for row in _job_rows(job)] == [0.5, 1.0, 1.5]

    CALLS.clear()
    job.bind(
        sources={"params": Constant(threshold=2.0, mode="slow", source_id="params")}
    )
    job.run()
    assert CALLS == [(2.0, "slow")] * 3
    assert [row["out"] for row in _job_rows(job)] == [2.0, 4.0, 6.0]

    CALLS.clear()
    job.bind(sources={"params": first})
    job.run()
    assert CALLS == []
    assert [row["out"] for row in _job_rows(job)] == [0.5, 1.0, 1.5]


def test_two_equal_constants_in_one_job_are_one_source() -> None:
    images = _images()
    job = PipelineJob(name="two_equal", database=InMemoryArrowDatabase())
    with job:
        scaled.pod(images, Constant(threshold=0.5, mode="fast"), label="a")
        thresholded.pod(images, Constant(mode="fast", threshold=0.5), label="b")
    job.run()
    assert [r["out"] for r in _rows(job.nodes["a"].as_table())] == [1.0, 2.0, 3.0]
    assert [r["out"] for r in _rows(job.nodes["b"].as_table())] == [0.5, 1.0, 1.5]


def test_two_values_under_one_given_name_are_refused() -> None:
    """Two values of one type under one name: one content hash (the name is the
    address), two objects; the one-source-object rule refuses it."""
    images = _images()
    with pytest.raises(InconsistentSourceError, match="constant_v1:params"):
        with PipelineJob(name="collision", database=InMemoryArrowDatabase()):
            thresholded.pod(
                images, Constant(threshold=0.5, source_id="params"), label="a"
            )
            thresholded.pod(
                images, Constant(threshold=0.7, source_id="params"), label="b"
            )


def test_two_value_types_under_one_given_name_are_refused() -> None:
    """Another type under one name: one source id with two schemas, refused."""
    images = _images()
    with pytest.raises(InconsistentSourceError, match="different schemas"):
        with PipelineJob(name="collision", database=InMemoryArrowDatabase()):
            scaled.pod(
                images,
                Constant(threshold=0.5, mode="fast", source_id="params"),
                label="a",
            )
            scaled.pod(
                images,
                Constant(threshold=0.5, mode=b"fast", source_id="params"),
                label="b",
            )


def test_a_constant_and_another_kind_under_one_name_share_no_slot() -> None:
    """Two kinds under one name: two source ids for one slot name."""
    images = _images()
    with pytest.raises(SourceSlotNameCollisionError):
        with PipelineJob(name="collision", database=InMemoryArrowDatabase()):
            thresholded.pod(
                images, Constant(threshold=0.5, source_id="params"), label="a"
            )
            thresholded.pod(
                images, DictSource([{"threshold": 0.5}], source_id="params"), label="b"
            )


# ---------------------------------------------------------------------------
# Save and load
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("named", [False, True])
def test_save_and_load_keep_the_values_and_the_source_id(
    tmp_path: pathlib.Path, named: bool
) -> None:
    kwargs: dict[str, Any] = {"source_id": "params"} if named else {}
    constant = Constant({"blob": b"\x00\xff", "count": 2, "flag": True}, **kwargs)
    job = PipelineJob(name="saved", database=InMemoryArrowDatabase())
    with job:
        _ = AddTags({"run": 1})(constant, label="tagged")
    job.run()
    path = tmp_path / "job.json"
    job.save(str(path))
    expected_id = constant.source_id
    expected_hash = constant.content_hash()

    loaded = PipelineJob.load(str(path), database=InMemoryArrowDatabase())
    (source,) = loaded.sources.values()
    # The live object, while it is alive.
    assert source is constant
    del job, loaded, source, constant
    gc.collect()

    loaded = PipelineJob.load(str(path), database=InMemoryArrowDatabase())
    (source,) = loaded.sources.values()
    assert isinstance(source, Constant)
    assert source.source_id == expected_id
    assert source.content_hash() == expected_hash
    assert source.values == {"blob": b"\x00\xff", "count": 2, "flag": True}


def test_from_config_refuses_an_unknown_type_and_a_changed_default() -> None:
    config = Constant(x=1).to_config()
    bad_type = {**config, "values": [{"name": "x", "type": "complex", "value": 1}]}
    with pytest.raises(ValueError, match="unknown saved value type"):
        Constant.from_config(bad_type)
    changed = {**config, "values": [{"name": "x", "type": "int", "value": 2}]}
    with pytest.raises(ValueError, match="default name"):
        Constant.from_config(changed)


@pytest.mark.parametrize(
    ("token", "saved"),
    [
        ("bool", "false"),
        ("bool", 0),
        ("bool", 1.0),
        ("int", True),
        ("int", 1.0),
        ("int", "1"),
        ("float", 1),
        ("float", True),
        ("float", "0.5"),
        ("str", 1),
        ("str", b"x"),
        ("str", None),
        ("bytes", 255),
        ("bytes", ["ff"]),
        ("bytes", None),
    ],
)
@pytest.mark.parametrize("given_name", [True, False])
def test_from_config_refuses_a_saved_value_of_another_form(
    token: str, saved: Any, given_name: bool
) -> None:
    # Review item 4 on PR 753: a saved "false" under the bool token was read as True.
    source = Constant(flag=False, other=1, source_id="params" if given_name else None)
    config = json.loads(json.dumps(source.to_config()))
    config["values"] = [
        {"name": "flag", "type": token, "value": saved},
        {"name": "other", "type": "int", "value": 1},
    ]
    with pytest.raises(TypeError, match=f"saved value 'flag': a saved {token} value"):
        Constant.from_config(config)


@pytest.mark.parametrize(
    "value", [False, True, 0, -5, 0.5, 1.0, "", "false", b"", b"\x00\xff"]
)
def test_from_config_through_json_gives_the_value_back(value: Any) -> None:
    source = Constant(v=value, source_id="through_json")
    loaded = Constant.from_config(json.loads(json.dumps(source.to_config())))
    assert loaded is source
    assert type(loaded.values["v"]) is type(value)
