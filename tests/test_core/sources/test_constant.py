"""``Constant``: a provisional source of one row of constant values (ITL-2213).

The design is ``docs/dev/specs/itl-2213-constant-source.md``. Tests use the public
interface: the source's constructor, its stream methods, a function pod over it, a job
(bind, run on both orchestrators, save and load).
"""

from __future__ import annotations

import datetime
import decimal
import json
import gc
import logging
import math
import pathlib
import struct
import warnings
from typing import Any

import pyarrow as pa
import pytest

from orcapod import PipelineJob, contexts, function_pod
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
    CachedSource,
    Constant,
    DictSource,
)
from orcapod.core.sources.source_proxy import SourceProxy
from orcapod.utils.schema_utils import ReservedColumnNameError
from orcapod.utils.provisional import (
    recording_provisional_uses,
    reset_provisional_use_warnings,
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
    source = Constant(
        "params", threshold=0.5, mode="fast", flag=True, count=3, blob=b"\x00\x01"
    )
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


def _record_id(source: Constant) -> str:
    """The record id of the Constant's one row."""
    table = source.as_table(columns={"system_tags": True})
    (column,) = [n for n in table.column_names if n.startswith("_tag_record_id::")]
    (record_id,) = table.column(column).to_pylist()
    assert isinstance(record_id, str)
    return record_id


def _tokens(source: Constant) -> dict[str, list[Any]]:
    """The source-info tokens of the Constant's one row, by column."""
    table = source.as_table(columns={"source": True})
    return {
        n: table.column(n).to_pylist()
        for n in sorted(table.column_names)
        if n.startswith("_source_")
    }


def test_source_id_is_the_name_and_record_id_the_hash_of_the_values() -> None:
    source = Constant("params", threshold=0.5, mode="fast")
    assert source.source_id == "constant_v1:params"
    assert source.source_name == "params"
    values = pa.table(
        {
            "mode": pa.array(["fast"], pa.large_string()),
            "threshold": pa.array([0.5], pa.float64()),
        },
        schema=pa.schema(
            [
                pa.field("mode", pa.large_string(), False),
                pa.field("threshold", pa.float64(), False),
            ]
        ),
    )
    expected = contexts.get_default_context().arrow_hasher.hash_table(values)
    assert expected.to_string().startswith("arrow_v1:")
    assert _record_id(source) == expected.to_string()
    assert _tokens(source) == {
        "_source_mode": [f"constant_v1:params::{expected.to_string()}::mode"],
        "_source_threshold": [f"constant_v1:params::{expected.to_string()}::threshold"],
    }


@pytest.mark.parametrize(
    ("name", "error", "match"),
    [
        (None, TypeError, "source's name, a str"),
        (1, TypeError, "source's name, a str"),
        ({"threshold": 0.5}, TypeError, "source's name, a str"),
        ("", ValueError, "source name is empty"),
        ("a::b", ValueError, "contains"),
        (":a", ValueError, "contains"),
    ],
)
def test_a_missing_or_invalid_name_is_refused(
    name: Any, error: type, match: str
) -> None:
    with pytest.raises(error, match=match):
        Constant(name, threshold=0.5)


def test_an_unnamed_constant_is_refused() -> None:
    with pytest.raises(TypeError):
        Constant(threshold=0.5)  # pyright: ignore[reportCallIssue]


def test_a_source_id_keyword_is_a_value() -> None:
    source = Constant("named", source_id="abc", x=1)
    assert source.keys() == ((), ("source_id", "x"))
    assert source.source_id == "constant_v1:named"
    assert source.as_table().to_pylist() == [{"source_id": "abc", "x": 1}]


def _identity(source: Constant) -> tuple[Any, ...]:
    """Everything a Constant's identity and row show, in comparable form."""
    return (
        source.source_id,
        source.content_hash(),
        source.pipeline_hash(),
        _record_id(source),
        _tokens(source),
        source.keys(),
        source.as_table(columns={"all_info": True}).to_pylist(),
    )


def test_keyword_and_mapping_order_change_nothing() -> None:
    forms = [
        Constant("order", threshold=0.5, mode="fast", flag=False),
        Constant("order", flag=False, mode="fast", threshold=0.5),
        Constant("order", mode="fast", threshold=0.5, flag=False),
        Constant("order", {"flag": False, "threshold": 0.5, "mode": "fast"}),
        Constant("order", {"threshold": 0.5, "flag": False, "mode": "fast"}),
    ]
    first = _identity(forms[0])
    assert all(_identity(form) == first for form in forms[1:])
    assert (
        forms[0].as_table(columns={"all_info": True}).column_names
        == forms[3].as_table(columns={"all_info": True}).column_names
    )


def test_the_value_is_in_the_record_id_and_not_in_the_content_hash() -> None:
    low = Constant("t", threshold=0.5, mode="a")
    high = Constant("t", threshold=0.7, mode="a")
    assert low is not high
    assert low.source_id == high.source_id
    assert low.content_hash() == high.content_hash()
    assert low.pipeline_hash() == high.pipeline_hash()
    assert _record_id(low) != _record_id(high)
    rows_low = list(low.iter_data())
    rows_high = list(high.iter_data())
    assert rows_low[0][1].content_hash() != rows_high[0][1].content_hash()


def test_the_content_hash_holds_the_record_id_policy() -> None:
    # The record-id policy marker: a Constant and a positional source of the same
    # name, schema and rows would otherwise share one content hash.
    source = Constant("policy", threshold=0.5)
    assert source.identity_structure()[-1] == ("record_id_policy", "row_values")


def test_bool_int_and_float_are_three_values() -> None:
    sources = [Constant("x", x=True), Constant("x", x=1), Constant("x", x=1.0)]
    assert len({id(s) for s in sources}) == 3
    assert {s.source_id for s in sources} == {"constant_v1:x"}
    assert len({_record_id(s) for s in sources}) == 3
    assert [s.as_table().schema.field("x").type for s in sources] == [
        pa.bool_(),
        pa.int64(),
        pa.float64(),
    ]


# ---------------------------------------------------------------------------
# One object per Constant (developer decision: no interning)
# ---------------------------------------------------------------------------


def test_constants_built_separately_are_separate_objects() -> None:
    first = Constant("separate", threshold=0.5)
    second = Constant("separate", threshold=0.5)
    assert first is not second
    assert _identity(first) == _identity(second)


def test_constant_warns_once_per_process() -> None:
    reset_provisional_use_warnings()
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        _ = Constant("w", threshold=0.125)
        _ = Constant("w", threshold=0.125)
        _ = Constant("w", threshold=0.375)
    provisional_warnings = [
        w for w in caught if issubclass(w.category, ProvisionalHashWarning)
    ]
    assert len(provisional_warnings) == 1
    assert "Constant is provisional" in str(provisional_warnings[0].message)
    assert PROVISIONAL_SOURCES["Constant"] == "ITL-2213"
    assert Constant.PROVISIONAL is True


def test_an_error_filter_raises_on_every_use() -> None:
    reset_provisional_use_warnings()
    with warnings.catch_warnings():
        warnings.simplefilter("error", ProvisionalHashWarning)
        with pytest.raises(ProvisionalHashWarning):
            _ = Constant("c774", x=774)
        with pytest.raises(ProvisionalHashWarning):
            _ = Constant("c774", x=774)


def test_reading_an_identity_records_the_provisional_use() -> None:
    source = Constant("recorded", x=1)
    with recording_provisional_uses() as used:
        _ = source.content_hash()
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
    ],
)
def test_a_refused_value_is_refused(value: Any, error: type, match: str) -> None:
    with pytest.raises(error, match=match) as raised:
        Constant("refused", other=1, bad=value)
    assert "'bad'" in str(raised.value)
    # The mapping form refuses the same value.
    with pytest.raises(error, match=match):
        Constant("refused", {"bad": value})


def test_int64_bounds_and_zero_are_accepted() -> None:
    source = Constant("bounds", low=-(2**63), high=2**63 - 1, zero=0.0)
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
        Constant("names", {"ok": 1, **names})


def test_an_empty_constant_is_refused() -> None:
    with pytest.raises(ValueError, match="no value given"):
        Constant("empty")
    with pytest.raises(ValueError, match="no value given"):
        Constant("empty", {})


def test_a_mapping_with_keywords_is_refused() -> None:
    with pytest.raises(TypeError, match="not both"):
        Constant("mixed", {"threshold": 0.5}, mode="fast")


def test_a_positional_argument_that_is_not_a_mapping_is_refused() -> None:
    with pytest.raises(TypeError, match="must be a mapping"):
        Constant("listed", [("threshold", 0.5)])  # pyright: ignore[reportArgumentType]


def test_a_name_a_keyword_cannot_spell_is_given_as_a_mapping() -> None:
    source = Constant("named", {"with space": "abc", "x": 1})
    assert source.keys() == ((), ("with space", "x"))
    assert source.as_table().to_pylist() == [{"with space": "abc", "x": 1}]


# ---------------------------------------------------------------------------
# -0.0 and 0.0 (developer decision CONSTANT-NEG-ZERO, as revised)
# ---------------------------------------------------------------------------


def _stored_bits(source: Constant, column: str) -> bytes:
    """The bytes of the one float the Constant's table stores in ``column``."""
    array = source.as_table().column(column).combine_chunks()
    (_, values) = array.buffers()
    assert values is not None
    return values.to_pybytes()[array.offset * 8 : array.offset * 8 + 8]


def test_negative_zero_is_stored_as_given_with_the_identity_of_zero() -> None:
    negative = Constant("zero", x=-0.0)
    positive = Constant("zero", x=0.0)
    assert _stored_bits(negative, "x") == struct.pack("<d", -0.0)
    assert _stored_bits(positive, "x") == struct.pack("<d", 0.0)
    held = negative.values["x"]
    assert isinstance(held, float) and math.copysign(1.0, held) == -1.0
    assert _record_id(negative) == _record_id(positive)
    assert negative.content_hash() == positive.content_hash()


def test_negative_zero_among_several_values_in_several_orders() -> None:
    forms = [
        Constant("zeros", a=1, z=-0.0, m="m"),
        Constant("zeros", m="m", z=0.0, a=1),
        Constant("zeros", {"z": -0.0, "m": "m", "a": 1}),
        Constant("zeros", {"m": "m", "a": 1, "z": 0.0}),
    ]
    record_id = _record_id(forms[0])
    assert all(_record_id(form) == record_id for form in forms[1:])
    assert all(form.content_hash() == forms[0].content_hash() for form in forms)
    assert _stored_bits(forms[0], "z") == struct.pack("<d", -0.0)
    assert _stored_bits(forms[1], "z") == struct.pack("<d", 0.0)


# ---------------------------------------------------------------------------
# NaN and infinities (developer decision CONSTANT-NONFINITE)
# ---------------------------------------------------------------------------

_NAN_PAYLOAD = struct.unpack("<d", struct.pack("<Q", 0x7FF8_0000_0000_0001))[0]


def _bits(value: float) -> bytes:
    return struct.pack("<d", value)


def test_nan_payloads_are_stored_as_given_with_one_identity() -> None:
    plain = Constant("nan", x=float("nan"))
    payload = Constant("nan", x=_NAN_PAYLOAD)
    assert _bits(float("nan")) != _bits(_NAN_PAYLOAD)
    assert _stored_bits(plain, "x") == _bits(float("nan"))
    assert _stored_bits(payload, "x") == _bits(_NAN_PAYLOAD)
    assert _record_id(plain) == _record_id(payload)
    assert plain.content_hash() == payload.content_hash()


def test_inf_and_negative_inf_are_two_values() -> None:
    positive = Constant("inf", x=float("inf"))
    negative = Constant("inf", x=float("-inf"))
    assert _record_id(positive) != _record_id(negative)
    assert _record_id(Constant("inf", x=float("inf"))) == _record_id(positive)
    assert _record_id(positive) != _record_id(Constant("inf", x=float("nan")))


def test_non_finite_values_among_several_in_several_orders() -> None:
    forms = [
        Constant("odd", a=float("nan"), b=float("inf"), c=float("-inf"), d="d"),
        Constant("odd", d="d", c=float("-inf"), b=float("inf"), a=_NAN_PAYLOAD),
        Constant(
            "odd", {"c": float("-inf"), "a": float("nan"), "d": "d", "b": float("inf")}
        ),
    ]
    record_id = _record_id(forms[0])
    assert all(_record_id(form) == record_id for form in forms[1:])
    (row,) = forms[0].as_table().to_pylist()
    assert math.isnan(row["a"])
    assert row["b"] == math.inf and row["c"] == -math.inf and row["d"] == "d"


def test_one_nan_constant_used_twice_in_one_job() -> None:
    images = _images()
    constant = Constant("nan", threshold=float("nan"), mode="m")
    job = PipelineJob(name="one_nan", database=InMemoryArrowDatabase())
    with job:
        scaled.pod(images, constant, label="a")
        thresholded.pod(images, constant, label="b")
    job.run()
    for label in ("a", "b"):
        assert all(math.isnan(r["out"]) for r in _rows(job.nodes[label].as_table()))


@pytest.mark.parametrize("value", [float("inf"), float("-inf")])
def test_a_pod_receives_an_infinite_value(value: float) -> None:
    stream = thresholded.pod(_images(), Constant("params", threshold=value))
    outs = [row["out"] for row in _rows(stream.as_table())]
    assert all(math.isinf(out) and (out > 0) == (value > 0) for out in outs)


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf"), -0.0])
def test_save_and_load_a_value_json_has_no_number_for(
    tmp_path: pathlib.Path, value: float
) -> None:
    constant = Constant("odd_value", x=value, y=1)
    job = PipelineJob(name="saved_odd", database=InMemoryArrowDatabase())
    with job:
        _ = AddTags({"run": 1})(constant, label="tagged")
    job.run()
    path = tmp_path / "job.json"
    job.save(str(path))
    # The file is plain JSON: no NaN or Infinity token.
    _ = json.loads(path.read_text(), parse_constant=lambda token: pytest.fail(token))
    record_id = _record_id(constant)
    del job, constant
    gc.collect()
    loaded = PipelineJob.load(str(path), database=InMemoryArrowDatabase())
    (source,) = loaded.sources.values()
    assert isinstance(source, Constant)
    loaded_value = source.values["x"]
    assert type(loaded_value) is float
    if math.isnan(value):
        assert math.isnan(loaded_value)
    else:
        assert _bits(loaded_value) == _bits(value)
    assert _record_id(source) == record_id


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
    stream = scaled.pod(
        _images(reverse=reverse), Constant("params", threshold=0.5, mode="fast")
    )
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
            _images(reverse=reverse), Constant("params", mode="fast", threshold=0.5)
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
    constant = Constant("params", threshold=0.5, mode="fast")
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
    job = _job(Constant("params", threshold=0.5, mode="slow"), reverse=reverse)
    job.run(orchestrator=orchestrator())
    assert _job_rows(job) == [
        {"subject": "m1", "session": 1, "out": 0.5},
        {"subject": "m1", "session": 2, "out": 1.0},
        {"subject": "m2", "session": 1, "out": 1.5},
    ]


@pytest.mark.parametrize(
    "orchestrator", [SyncPipelineOrchestrator, AsyncPipelineOrchestrator]
)
def test_rebinding_the_slot_recomputes_and_the_same_value_is_served_from_the_cache(
    orchestrator: type,
) -> None:
    # Review item on PR 753 (Codex, 471198b): the async orchestrator too.
    first = Constant("params", threshold=0.5, mode="slow")
    job = _job(first)
    CALLS.clear()
    job.run(orchestrator=orchestrator())
    assert len(CALLS) == 3
    assert [row["out"] for row in _job_rows(job)] == [0.5, 1.0, 1.5]

    CALLS.clear()
    job.bind(sources={"params": Constant("params", threshold=2.0, mode="slow")})
    job.run(orchestrator=orchestrator())
    assert CALLS == [(2.0, "slow")] * 3
    assert [row["out"] for row in _job_rows(job)] == [2.0, 4.0, 6.0]

    CALLS.clear()
    job.bind(sources={"params": first})
    job.run(orchestrator=orchestrator())
    assert CALLS == []
    assert [row["out"] for row in _job_rows(job)] == [0.5, 1.0, 1.5]


def test_one_constant_used_twice_in_one_job() -> None:
    images = _images()
    constant = Constant("params", threshold=0.5, mode="fast")
    job = PipelineJob(name="two_uses", database=InMemoryArrowDatabase())
    with job:
        scaled.pod(images, constant, label="a")
        thresholded.pod(images, constant, label="b")
    job.run()
    assert [r["out"] for r in _rows(job.nodes["a"].as_table())] == [1.0, 2.0, 3.0]
    assert [r["out"] for r in _rows(job.nodes["b"].as_table())] == [0.5, 1.0, 1.5]


@pytest.mark.parametrize(
    "values",
    [
        ({"threshold": 0.5}, {"threshold": 0.5}),
        ({"threshold": 0.0}, {"threshold": -0.0}),
        ({"threshold": float("nan")}, {"threshold": _NAN_PAYLOAD}),
    ],
)
def test_two_equal_constants_built_separately_are_refused_in_one_job(
    values: tuple[dict[str, float], dict[str, float]],
) -> None:
    """Build a Constant once and reuse it: two objects for one source are refused."""
    images = _images()
    with pytest.raises(InconsistentSourceError, match="constant_v1:params"):
        with PipelineJob(name="equal", database=InMemoryArrowDatabase()):
            thresholded.pod(images, Constant("params", values[0]), label="a")
            thresholded.pod(images, Constant("params", values[1]), label="b")


def test_two_values_under_one_given_name_are_refused() -> None:
    """Two values of one type under one name: one content hash (the name is the
    address), two objects; the one-source-object rule refuses it."""
    images = _images()
    with pytest.raises(InconsistentSourceError, match="constant_v1:params"):
        with PipelineJob(name="collision", database=InMemoryArrowDatabase()):
            thresholded.pod(images, Constant("params", threshold=0.5), label="a")
            thresholded.pod(images, Constant("params", threshold=0.7), label="b")


def test_two_value_types_under_one_given_name_are_refused() -> None:
    """Another type under one name: one source id with two schemas, refused."""
    images = _images()
    with pytest.raises(InconsistentSourceError, match="different schemas"):
        with PipelineJob(name="collision", database=InMemoryArrowDatabase()):
            scaled.pod(
                images,
                Constant("params", threshold=0.5, mode="fast"),
                label="a",
            )
            scaled.pod(
                images,
                Constant("params", threshold=0.5, mode=b"fast"),
                label="b",
            )


def test_a_constant_and_another_kind_under_one_name_share_no_slot() -> None:
    """Two kinds under one name: two source ids for one slot name."""
    images = _images()
    with pytest.raises(SourceSlotNameCollisionError):
        with PipelineJob(name="collision", database=InMemoryArrowDatabase()):
            thresholded.pod(images, Constant("params", threshold=0.5), label="a")
            thresholded.pod(
                images, DictSource([{"threshold": 0.5}], source_id="params"), label="b"
            )


# ---------------------------------------------------------------------------
# Save and load
# ---------------------------------------------------------------------------


def test_save_and_load_keep_the_values_and_the_source_id(
    tmp_path: pathlib.Path,
) -> None:
    constant = Constant(
        "params", {"blob": b"\x00\xff", "count": 2, "flag": True, "zero": -0.0}
    )
    job = PipelineJob(name="saved", database=InMemoryArrowDatabase())
    with job:
        _ = AddTags({"run": 1})(constant, label="tagged")
    job.run()
    path = tmp_path / "job.json"
    job.save(str(path))
    expected_id = constant.source_id
    expected_hash = constant.content_hash()
    expected_record_id = _record_id(constant)

    del job, constant
    gc.collect()

    loaded = PipelineJob.load(str(path), database=InMemoryArrowDatabase())
    (source,) = loaded.sources.values()
    assert isinstance(source, Constant)
    assert source.source_id == expected_id
    assert source.content_hash() == expected_hash
    assert _record_id(source) == expected_record_id
    assert source.values == {"blob": b"\x00\xff", "count": 2, "flag": True, "zero": 0.0}
    zero = source.values["zero"]
    assert isinstance(zero, float) and math.copysign(1.0, zero) == -1.0
    saved = json.loads(path.read_text())
    assert "params" in json.dumps(saved)


def test_from_config_refuses_an_unknown_type_and_a_missing_name() -> None:
    config = Constant("saved", x=1).to_config()
    assert config["source_name"] == "saved"
    assert config["values"] == [{"name": "x", "type": "int", "value": 1}]
    bad_type = {**config, "values": [{"name": "x", "type": "complex", "value": 1}]}
    with pytest.raises(ValueError, match="unknown saved value type"):
        Constant.from_config(bad_type)
    unnamed = {k: v for k, v in config.items() if k != "source_name"}
    with pytest.raises(ValueError, match="holds no source name"):
        Constant.from_config(unnamed)
    # Another saved value under the same name is the Constant of that value.
    changed = {**config, "values": [{"name": "x", "type": "int", "value": 2}]}
    assert _identity(Constant.from_config(changed)) == _identity(Constant("saved", x=2))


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
        ("float", {"float": "NaN"}),
        ("float", {"float": "infinity"}),
        ("float", {"float": "nan", "extra": 1}),
        ("float", {"value": "nan"}),
        ("float", "nan"),
        ("int", {"float": "inf"}),
    ],
)
def test_from_config_refuses_a_saved_value_of_another_form(
    token: str, saved: Any
) -> None:
    # Review item 4 on PR 753: a saved "false" under the bool token was read as True.
    source = Constant("params", flag=False, other=1)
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
    source = Constant("through_json", v=value)
    loaded = Constant.from_config(json.loads(json.dumps(source.to_config())))
    assert _identity(loaded) == _identity(source)
    assert type(loaded.values["v"]) is type(value)


@pytest.mark.parametrize(
    ("saved_text", "match"),
    [("1e999", "bare number inf"), ("-1e999", "bare number -inf"), ("NaN", "nan")],
)
def test_from_config_refuses_a_bare_non_finite_float(
    saved_text: str, match: str
) -> None:
    # Review item on PR 753 (Codex, 471198b): json.loads reads 1e999 as inf and NaN as
    # nan; only the tagged {"float": ...} form is a saved non-finite float.
    config = json.loads(json.dumps(Constant("params", x=0.5).to_config()))
    text = json.dumps(config).replace("0.5", saved_text)
    loaded = json.loads(text)
    assert not math.isfinite(loaded["values"][0]["value"])
    with pytest.raises(ValueError, match=f"saved value 'x'.*{match}"):
        Constant.from_config(loaded)


@pytest.mark.parametrize("value", [math.inf, -math.inf, math.nan])
def test_from_config_accepts_the_tagged_non_finite_float(value: float) -> None:
    source = Constant("params", x=value)
    config = json.loads(json.dumps(source.to_config()))
    assert type(config["values"][0]["value"]) is dict
    loaded = Constant.from_config(config)
    assert loaded.content_hash() == source.content_hash()
    assert _record_id(loaded) == _record_id(source)
    assert math.isnan(value) or loaded.values["x"] == value


# ---------------------------------------------------------------------------
# No cache over a Constant
# ---------------------------------------------------------------------------


def test_a_cache_over_a_constant_is_refused() -> None:
    # Review item on PR 753 (Codex, 471198b): two Constants of one name over one cache
    # database read as two rows. A Constant has nothing to cache: refused.
    cache = InMemoryArrowDatabase()
    with pytest.raises(ValueError, match="A Constant cannot be cached"):
        CachedSource(Constant("params", x=1), cache_database=cache)
    with pytest.raises(ValueError, match="A Constant cannot be cached"):
        CachedSource(Constant("params", x=1, y="a"), cache_database=cache)
    assert cache.list_table_paths() == []


def test_a_cache_over_a_proxy_of_a_constant_is_refused() -> None:
    constant = Constant("params", x=1)
    proxy = SourceProxy(
        constant.source_id,
        constant.content_hash().to_string(),
        constant.pipeline_hash().to_string(),
        *constant.output_schema(),
    )
    proxy.bind(constant)
    with pytest.raises(ValueError, match="A Constant cannot be cached"):
        CachedSource(proxy, cache_database=InMemoryArrowDatabase())


def test_a_saved_cache_over_a_constant_is_refused_on_load(
    tmp_path: pathlib.Path,
) -> None:
    job = PipelineJob(name="saved", database=InMemoryArrowDatabase())
    with job:
        _ = AddTags({"run": 1})(Constant("params", x=1, y="a"), label="tagged")
    path = tmp_path / "job.json"
    job.save(str(path))
    saved = json.loads(path.read_text())
    inner = saved["bindings"]["sources"]["params"]
    assert inner["source_type"] == "constant"
    cached = {
        "source_type": "cached",
        "inner_source": inner,
        "cache_database": {
            "type": "in_memory",
            "base_path": [],
            "max_hierarchy_depth": 10,
        },
    }
    saved["bindings"]["sources"]["params"] = cached
    path.write_text(json.dumps(saved))
    with pytest.raises(ValueError, match="A Constant cannot be cached"):
        PipelineJob.load(str(path), database=InMemoryArrowDatabase())
    with pytest.raises(ValueError, match="A Constant cannot be cached"):
        CachedSource.from_config(cached)
    nested = {**cached, "inner_source": cached}
    with pytest.raises(ValueError, match="A Constant cannot be cached"):
        CachedSource.from_config(nested)


def _unbound_proxy_of(constant: Constant) -> SourceProxy:
    return SourceProxy(
        constant.source_id,
        constant.content_hash().to_string(),
        constant.pipeline_hash().to_string(),
        *constant.output_schema(),
    )


def _read_by(source: CachedSource, how: str) -> object:
    import asyncio

    if how == "as_table":
        return source.as_table()
    if how == "iter_data":
        return list(source.iter_data())
    if how == "run":
        return source.run()
    if how == "async_iter_data":

        async def collect() -> list[object]:
            return [pair async for pair in source.async_iter_data()]

        return asyncio.run(collect())
    if how == "check_for_new_data":
        return source.check_for_new_data()
    if how == "head":
        return source.head()
    assert how == "get_all_records"
    return source.get_all_records()


_CACHE_READS = (
    "as_table",
    "iter_data",
    "run",
    "async_iter_data",
    "check_for_new_data",
    "head",
    "get_all_records",
)


@pytest.mark.parametrize("how", _CACHE_READS)
def test_a_cache_over_a_proxy_bound_to_a_constant_later_refuses_every_read(
    how: str,
) -> None:
    # CodeRabbit review item on PR 753 (531b4f3): a cache built over an unbound proxy
    # that is later bound to a Constant read and stored the Constant's row. The
    # refusal is repeated against the live binding before any read or write.
    constant = Constant("params", x=1, y="a")
    proxy = _unbound_proxy_of(constant)
    cache = InMemoryArrowDatabase()
    cached = CachedSource(proxy, cache_database=cache)
    proxy.bind(constant)
    with pytest.raises(ValueError, match="A Constant cannot be cached"):
        _ = _read_by(cached, how)
    assert cache.list_table_paths() == []


@pytest.mark.parametrize("how", _CACHE_READS)
def test_nested_caches_over_a_proxy_bound_to_a_constant_later_refuse_every_read(
    how: str,
) -> None:
    constant = Constant("params", x=1, y="a")
    proxy = _unbound_proxy_of(constant)
    inner_cache = InMemoryArrowDatabase()
    outer_cache = InMemoryArrowDatabase()
    inner = CachedSource(proxy, cache_database=inner_cache)
    outer = CachedSource(inner, cache_database=outer_cache)
    proxy.bind(constant)
    for source in (outer, inner):
        with pytest.raises(ValueError, match="A Constant cannot be cached"):
            _ = _read_by(source, how)
    assert inner_cache.list_table_paths() == []
    assert outer_cache.list_table_paths() == []
