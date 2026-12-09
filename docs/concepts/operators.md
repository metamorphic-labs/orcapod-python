# Operators

Operators are structural transforms that reshape [streams](streams.md) without inspecting or
synthesizing data values. They join, filter, batch, group, rename, select columns and add tags --
operations that affect the *structure* of the data (which rows exist, which columns are
present, how columns are named) but never compute new values from data content. This is the
key distinction from [function pods](function-pods.md), which do the opposite: they transform
data values but never touch tags or stream structure.

## The operator / function pod boundary

This separation is a core Orcapod design principle:

|  | Operator | Function Pod |
|---|---|---|
| Inspects data content | Never, except filters (see below) | Yes |
| Inspects / uses tags | Yes | No |
| Can rename columns | Yes | No |
| Adds or synthesizes data | Never (may add a tag) | Yes |
| Stream arity | Configurable (1, 2, or N inputs) | Single in, single out |

This boundary ensures that structural operations (joins, filters) and value computations
(transformations, model inference) are cleanly separated, making pipelines easier to reason
about and optimize.

`GroupBy` is the one operator that reduces row count many-to-one by key: it collapses N rows
sharing a key into a single row with list-valued data members, and keeps only its key tags. It
stays on the operator side of the boundary because it synthesizes no new data values -- every
element of every emitted list came from an input row -- and it keys only on tags, never on data
content.

One rule holds for every operator: **no data element comes from a tag value**. An operator may
use tags to join, filter, group or order rows, but it never turns a tag column into a data
column, so a function pod never receives the content of a plain tag. A
[data-tag](data-tags.md) is different: it is a tag and a data column at once, so a function
reads its data role.

An operator may add a tag, never data. A tag labels rows; it is not a data value, so
[`AddTags`](#addtags) can add tags with constant values while every data column passes through
unchanged.

The filters are the operators that read data columns: `Filter` evaluates its condition on
values (as does `PolarsFilter`, which is not recommended: see [PolarsFilter](#polarsfilter)), and `DropNulls` reads only whether a value is present (its
validity), never the value. They decide which rows exist; none synthesizes a value.

No operator carries its inputs' meta columns: the `__`-prefixed columns, such as a cached
function pod's `__computed`, that describe how an input row was produced. An operator's
output row is produced by the operator, so its `Data` holds none of them and its predicted
output schema lists none, on the sync and the async path alike. A way to carry them forward
across operators is an open design question (ITL-867). The `__` prefix is reserved for meta
columns: a stream and a source refuse a tag column named with it, and `MapTags`, `MapData`
and `MapColumns` refuse it as the new name of a tag or data column.

## Operator categories

### `UnaryOperator` -- single input

Takes one stream, produces one stream. Used for filtering, column selection, renaming,
batching, and grouping.

### `BinaryOperator` -- two inputs

Takes exactly two streams. Used for `MergeJoin` and `SemiJoin`.

### `NonZeroInputOperator` -- one or more inputs

Takes one or more streams. Used for `Join`, which performs an N-ary inner join.

## Available operators

### Join

N-ary inner join on shared tag columns. Requires that input streams have non-overlapping
data columns (raises `InputValidationError` on collision). Join is **commutative** -- the
order of input streams does not affect the result. Like every operator, Join drops its
inputs' meta (`__`-prefixed) columns, so they never collide. Rows match on equality of every shared tag column
(lists and structs compare element by element). A row with a null in any shared tag
column matches nothing, a null list or struct included, and rows with null on both sides do
not match each other (the SQL convention for nulls; `MergeJoin` and `SemiJoin` follow it too, on the sync and the async path, while `GroupBy` is the exception by design and puts null keys in one group); a null *inside* a list or struct is an ordinary element that equals
another null, an empty list is not a null, and NaN equals NaN. The async path gives the same
rows.

`Join` and `SemiJoin` keep every value exactly: each output column is taken from the inputs
as it is, bit for bit (a `time64[ns]` keeps its nanoseconds, a `date64` its time of day, a
`decimal256` its 76 digits), and a data column of any Arrow type passes through. A shared tag
column must be a type they can compare: an integer, float, decimal, boolean, string, binary,
date, time, timestamp or duration, a logical type stored as one, or a list or struct of
those. A key that holds a map, an interval or a union is refused with `InputValidationError`
naming the column; drop it from one input (`drop_tag_columns`) to join on the other tags.

Because a null key matches nothing, a shared tag column may differ between the inputs in
nullability alone: `T` in one input and `T | None` in another is accepted by `Join`, `MergeJoin`
and `SemiJoin`. In the output of `Join` and `MergeJoin` the column is `T` when any input has it
`T`, and `T | None` only when every input has it nullable; `SemiJoin`'s output keeps the left
input's type. Any other type difference is still an error, and a data column is never
reconciled this way.

A plain tag and a data column never share a name across inputs: if one input has `x` as a plain tag column and another has it as a data column only, `Join` (and `MergeJoin`) raises `InputValidationError` when the graph is built; rename one with `map_tags` or `map_data`. A data-tag is the exception: it is one column in both roles, and `Join` merges a key that is a data-tag on its inputs (or plain on one and a data-tag on another) into a data-tag with one data column (see [Data-tags](data-tags.md)).

Column order follows each operator's argument symmetry: a commutative operator (`Join`)
lists tag and data columns by first appearance across its inputs in canonical pipeline-hash
order, so `Join()(a, b)` and `Join()(b, a)` have the same columns in the same order, while
ordered operators such as `SemiJoin` and `MergeJoin` keep operand order; either way, address
columns by name rather than by position.

```python
from orcapod.sources import DictSource
from orcapod.operators import Join

subjects = DictSource(
    data=[
        {"subject_id": "mouse_01", "age": 12},
        {"subject_id": "mouse_02", "age": 8},
    ],
    tag_columns=["subject_id"], tag_only_columns=True,
)

measurements = DictSource(
    data=[
        {"subject_id": "mouse_01", "weight": 25.3},
        {"subject_id": "mouse_02", "weight": 22.1},
    ],
    tag_columns=["subject_id"], tag_only_columns=True,
)

join = Join()
joined = join.process(subjects, measurements)
print(joined.as_table().to_pandas())
#   subject_id  weight  age
# 0   mouse_01    25.3   12
# 1   mouse_02    22.1    8
```

### Rejoin

`Rejoin` puts the branches of one stream back together, row by origin row. A **diamond** is
a pipeline that splits one stream into branches (a filter in one, a function pod or a
rename in another) and then puts the branches back together: Rejoin is the operator a
diamond is expected to use.

`Join` is not wrong on a diamond, it is the wrong tool. Join combines rows on their user
tags, and rows with equal tags may come from different origins, so Join keeps every
input's system-tag columns, each renamed for its input (see
[System tags](../reference/hashing.md)). On a diamond that doubles the system-tag columns at
every Join, and stacked diamonds grow them exponentially. Rejoin pairs the rows of the
branches that come from the **same origin row**, by matching every system-tag column, and
keeps those columns as they are: a result row has its origin row's provenance, and the
number of system-tag columns stays constant.

```python
import polars as pl

rows = [
    {"subject_id": "mouse_01", "unit": 1, "rate": 4.0, "depth": 150},
    {"subject_id": "mouse_01", "unit": 2, "rate": 9.5, "depth": 320},
    {"subject_id": "mouse_02", "unit": 3, "rate": 2.5, "depth": 410},
]
units = DictSource(
    data=rows, tag_columns=["subject_id", "unit"], tag_only_columns=True, source_id="units"
)

# Two branches of one stream: a filter in one, a rename in the other.
from orcapod import col

fast = units.select_data_columns(["rate"]).filter(col("rate") > 3.0)
deep = units.select_data_columns(["depth"]).map_data({"depth": "depth_um"})

rejoined = fast.rejoin(deep)
for row in sorted(rejoined.as_table().to_pylist(), key=lambda row: row["unit"]):
    print(row["unit"], row["rate"], row["depth_um"])
# 1 4.0 150
# 2 9.5 320


def system_tags(stream):
    return [
        name
        for name in stream.as_table(all_info=True).column_names
        if name.startswith("_tag")
    ]


print(len(system_tags(units)), len(system_tags(rejoined)), len(system_tags(fast.join(deep))))
# 2 2 4


def diamond(stream, put_back):
    """Split ``stream`` into two branches and put them back together."""
    left = stream.select_data_columns(["rate"])
    right = stream.select_data_columns(["rate"]).map_data({"rate": "rate_copy"})
    return put_back(left, right).select_data_columns(["rate"])


by_join = by_rejoin = units
for _ in range(3):
    by_join = diamond(by_join, lambda a, b: a.join(b))
    by_rejoin = diamond(by_rejoin, lambda a, b: a.rejoin(b))
print(len(system_tags(by_join)), len(system_tags(by_rejoin)))
# 16 2
```

The rules:

- **Branches of one stream.** Every input has the same system-tag columns, which it keeps
  when each branch goes only through operators that keep system tags: filters, column
  selection and renaming, `AddTags` and function pods. A branch that went through `Join`,
  `GroupBy` or `Batch` has other system-tag columns, and Rejoin refuses it
  (`InputValidationError`, naming each input's system-tag columns and pointing to `Join`).
  The inputs that state their system-tag columns are compared when the rejoin is built; an
  input whose schema states none (a raw stream without system tags, or a node of a loaded
  job downstream of a function node, whose saved schema holds none) is checked when the
  rejoin is computed, on its rows, by the same rule.
- **An inner join on every shared column.** Rows are put together when they are equal in
  every column the inputs share: every system-tag column (so they come from one origin
  row), a user tag several inputs have, the source info of a data-tag several inputs have,
  and the data context. A row that matches nothing is left out. Rejoin refuses nothing for
  what the rows hold: its only refusals are read from the inputs' columns (their system-tag
  columns, a shared column's Arrow type, overlapping data columns).
- **Join's equality.** Values are compared as `Join` compares its keys: NaN equals NaN and
  `-0.0` equals `0.0`. A null system tag matches nothing, because provenance is never null.
  In any other shared column a null equals a null: two rows of one origin row that both hold
  no value agree. That differs from `Join` on purpose, where a null tag key matches nothing.
- **A changed shared column is a non-match.** When two branches hold different values in a
  shared column on rows of one origin row (two branches each add a tag `run` with different
  values, or change a tag's value), those rows are left out, and Rejoin names the columns in
  a `RejoinDifferingColumnWarning` (from `orcapod.errors`), once per operator and set of
  columns. Every column in which two inputs differ on an origin row is named, whatever the
  order of the inputs. To keep the rows, drop or rename the column in one branch before the
  rejoin (`drop_tag_columns`, `map_tags`).
- **Unique system tags.** System tags are assumed unique in each input, as every source
  makes them, so each row matches at most once; no input is refused for repeating one. Should
  an input repeat an origin row, each row still matches at most once: among the rows equal
  in every shared column, the first of one input pairs with the first of the other, the
  second with the second, in row order (on the async path, the order the rows arrived in).
  The warning is narrower for such rows: it compares the repeats of an origin row by
  occurrence (the first of one input with the first of another), and a surplus repeat, one
  more than another input holds, matches nothing whatever its values and is never compared,
  so no warning names a column for it. With three or more inputs, the inputs are paired one
  after another in their canonical order, and a surplus repeat left out at one step is not
  considered again at a later one, so which repeats remain can depend on that order.
- **The first input's values.** A shared column is kept once, with the values of the first
  input that has it. Rejoin takes its inputs in a canonical order, by pipeline hash, so the
  result does not follow the order of the arguments; inputs with equal pipeline hashes (two
  branches of the same structure) stay in argument order. With unique system tags only the
  bits of values that are equal but not identical (`-0.0` and `0.0`, NaNs of different
  payloads) can follow it: no row, hash or identity does. A tag of one input only is kept.
- **Data contexts.** The data context is one of the shared columns: rows of different data
  contexts match nothing. Each result row keeps its own in the data context column of the
  result's table. A stream reports one data context, and so do the rows it yields one by
  one (`iter_data`), as for any stream whose table holds rows of several (ITL-1359). Only the default
  data context ships, so this matters only for a stream built in another one. A known limitation
  (ITL-1339): some operators (`MergeJoin` and `PolarsFilter`, which is not recommended
  for another reason, see [PolarsFilter](#polarsfilter); likely `Join` and
  `SemiJoin` too) return their rows in the default data context whatever their input's,
  so in another data context the rows of a branch through one of them match nothing
  beside a branch that kept its context.
- **Data columns are disjoint**, as in `Join`; a data-tag present in several inputs is one
  column.
- **Different sources give nothing.** Two sources with the same schema have the same
  system-tag column names but no origin row in common: their rejoin is empty, not an error.
- **Symmetric.** Like `Join`, Rejoin takes two or more inputs (one input passes through) in
  any order, with the same result, hashes and columns. Its async path gives the same rows.

```python
other = DictSource(
    data=rows, tag_columns=["subject_id", "unit"], tag_only_columns=True, source_id="other"
)
print(units.select_data_columns(["rate"]).rejoin(other.select_data_columns(["depth"])).as_table().num_rows)
# 0
```

Two branches that set a shared tag to different values match nothing, with the warning:

```python
import warnings

from orcapod.errors import RejoinDifferingColumnWarning

first_run = units.select_data_columns(["rate"]).add_tags(run=1)
second_run = units.select_data_columns(["depth"]).add_tags(run=2)
with warnings.catch_warnings(record=True) as caught:
    warnings.simplefilter("always")
    print(first_run.rejoin(second_run).as_table().num_rows)
print([w.category.__name__ for w in caught if w.category is RejoinDifferingColumnWarning])
# 0
# ['RejoinDifferingColumnWarning']

same_run = units.select_data_columns(["depth"]).add_tags(run=1)
print(first_run.rejoin(same_run).as_table().num_rows)
# 3
```

!!! note "Provisional"
    `Rejoin` is a provisional operator (ITL-1336): building one issues a
    `ProvisionalHashWarning`, and its identity, so the hashes and stored paths of its
    results, may still change in a later release. `Join` is unchanged.

### MergeJoin

Binary join that handles colliding data columns by merging their values into `list[T]`.
Both inputs must have the same type for any colliding data columns. Each merged list holds
the first input's value, then the second input's: MergeJoin is **ordered, not commutative**
(ITL-1281). Nothing is sorted, so the lists of a row are parallel: element 0 of every merged
column (and of its source-info list) comes from the first input's row, element 1 from the
second's. Any value merges, a struct, a logical type or a null included, and every value is
kept exactly as the input holds it. (A data column of the Arrow `null` type keeps that type
in the result's table; read as rows, or on the async path, it is typed `large_string`, as
every row reads a `null` column: ITL-1319.)

```python
from orcapod.sources import DictSource
from orcapod.operators import MergeJoin

scale_a = DictSource(
    data=[
        {"subject_id": "mouse_01", "weight": 25.3, "length": 8.1},
        {"subject_id": "mouse_02", "weight": 22.1, "length": 7.6},
    ],
    tag_columns=["subject_id"], tag_only_columns=True,
)
scale_b = DictSource(
    data=[
        {"subject_id": "mouse_01", "weight": 24.9, "length": 8.4},
        {"subject_id": "mouse_02", "weight": 22.6, "length": 7.2},
    ],
    tag_columns=["subject_id"], tag_only_columns=True,
)

def by_subject(stream):
    return sorted(stream, key=lambda row: row[0].as_dict()["subject_id"])

merged = MergeJoin()(scale_a, scale_b)
for tag, data in by_subject(merged):
    print(tag.as_dict(), "->", data.as_dict())
# {'subject_id': 'mouse_01'} -> {'weight': [25.3, 24.9], 'length': [8.1, 8.4]}
# {'subject_id': 'mouse_02'} -> {'weight': [22.1, 22.6], 'length': [7.6, 7.2]}

swapped = MergeJoin()(scale_b, scale_a)
for tag, data in by_subject(swapped):
    print(tag.as_dict(), "->", data.as_dict())
# {'subject_id': 'mouse_01'} -> {'weight': [24.9, 25.3], 'length': [8.4, 8.1]}
# {'subject_id': 'mouse_02'} -> {'weight': [22.6, 22.1], 'length': [7.2, 7.6]}
print(merged.content_hash() == swapped.content_hash())
# False
```

Passing the same two streams to `Join` instead raises `InputValidationError`, because both
carry a `weight` data column.

### SemiJoin

Binary join that filters the left stream to only include rows whose tags match the right
stream. The right stream's data columns are discarded. SemiJoin is **not commutative** --
the order of inputs matters. The first stream is the one being filtered; the second stream
provides the set of matching tags.

The match keys are exactly the columns that are tag columns of both streams. A name the two
streams share as a data column, or a tag in one and a data column in the other, is not a key
and is ignored: the right stream's data columns are never read. If the streams share no tag
column, every left row is returned. Because such names were match keys before v0.3, SemiJoin
names them in a `SemiJoinIgnoredColumnWarning` (from `orcapod.errors`). This behaviour is
provisional in v0.3 and may become an error. To silence the warning, rename or drop the
column on the right stream before the semi join (`map_data`, `select_data_columns`,
`drop_data_columns`, or `map_tags` for a tag). A right stream must keep at least one data
column, so a filtered copy of the left stream (which shares every data name) can be reduced
to one renamed column, e.g. `subset.select_data_columns(["age"]).map_data({"age": "_age"})`.

```python
from orcapod.sources import DictSource
from orcapod.operators import SemiJoin

all_subjects = DictSource(
    data=[
        {"subject_id": "mouse_01", "age": 12},
        {"subject_id": "mouse_02", "age": 8},
        {"subject_id": "mouse_03", "age": 15},
    ],
    tag_columns=["subject_id"], tag_only_columns=True,
)
weighed = DictSource(
    data=[
        {"subject_id": "mouse_01", "weight": 25.3},
        {"subject_id": "mouse_02", "weight": 22.1},
    ],
    tag_columns=["subject_id"], tag_only_columns=True,
)

only_weighed = SemiJoin()(all_subjects, weighed)
for tag, data in only_weighed:
    print(tag.as_dict(), "->", data.as_dict())
# {'subject_id': 'mouse_01'} -> {'age': 12}
# {'subject_id': 'mouse_02'} -> {'age': 8}
```

### Batch

Groups all rows into a single row (or fixed-size batches), converting column types from `T`
to `list[T]`. Useful for aggregation-style processing.

```python
from orcapod.sources import DictSource
from orcapod.operators import Batch

source = DictSource(
    data=[
        {"subject_id": "mouse_01", "age": 12},
        {"subject_id": "mouse_02", "age": 8},
    ],
    tag_columns=["subject_id"], tag_only_columns=True,
)

batch = Batch()
batched = batch.process(source)
for tag, data in batched:
    print("Tags:", tag.as_dict())
    # Tags: {'subject_id': ['mouse_01', 'mouse_02']}
    print("Data:", data.as_dict())
    # Data: {'age': [12, 8]}
```

Pass `batch_size=N` to create fixed-size batches instead of grouping everything. The last
batch may be smaller; pass `drop_partial_batch=True` to discard it:

```python
batch = Batch(batch_size=10, drop_partial_batch=True)
```

`Batch` keeps every tag, list-valued. It batches blindly, by count: it has no key, so the lists
of tag values are the only thing that tells a batch's members apart. `GroupBy` (below) has a
key and keeps only that.

### GroupBy

Collapses every set of rows that share a tag tuple into a single row -- the one many-to-one
operator. Where `Batch` partitions by row count, `GroupBy` partitions by tag *value*, which is
what lets a downstream function pod receive a complete logical unit (all of a recording
session's probes, say) in one call.

```python
from orcapod.sources import DictSource
from orcapod.operators import GroupBy

source = DictSource(
    data=[
        {"subject_id": "mouse_01", "probe": "imec0", "spike_count": 1200},
        {"subject_id": "mouse_01", "probe": "imec1", "spike_count": 980},
        {"subject_id": "mouse_02", "probe": "imec0", "spike_count": 1450},
    ],
    tag_columns=["subject_id", "probe"], tag_only_columns=True,
)

grouped = GroupBy(by=["subject_id"])(source)
print(grouped.keys())
# (('subject_id',), ('spike_count',))
for tag, data in grouped:
    print("Tags:", tag.as_dict(), "Data:", data.as_dict())
    # Tags: {'subject_id': 'mouse_01'} Data: {'spike_count': [1200, 980]}
    # Tags: {'subject_id': 'mouse_02'} Data: {'spike_count': [1450]}
```

The output schema follows three rules:

- **Group keys stay scalar tag columns** (`subject_id: str`), in the input's tag order. They are
  the only tag columns of the output.
- **A tag that is not a key is dropped** (`probe`). A list of the members' values is not a key
  for the group, just as SQL drops a non-key, non-aggregated column after `GROUP BY`. A
  [data-tag](data-tags.md) that is not a key loses its tag role only: its data
  column stays, as a list like any other.
- **Data columns become `list[T]`** (`spike_count: list[int]`), one element per member.

!!! warning "Member tag values are not carried"
    `GroupBy` does not keep the members' values of a plain non-key tag, as a tag or as data.
    If a later step needs to know which member each element came from, make the column data
    *before* grouping: keep the tag a data-tag at the source (the default without
    `tag_only_columns`), declare it as data at the source, or derive a source that offers the
    tag as data with `DerivedSource(origin, tags_as_data={...})`.

!!! warning "Provisional"
    `tags_as_data` may change or be removed in a later version. When in doubt, start
    with a data-tag at the source, or start with data and promote it to a data-tag
    if needed. How to promote a plain tag to a data-tag is still being designed.

```python
from orcapod.sources import DerivedSource

with_probe = DerivedSource(
    source, tags_as_data={"probe": "probe_name"}, source_id="spikes_with_probe"
)
by_subject = GroupBy(by=["subject_id"])(with_probe)
print(by_subject.keys())
# (('subject_id',), ('spike_count', 'probe_name'))
for tag, data in by_subject:
    print(tag.as_dict(), data.as_dict())
    # {'subject_id': 'mouse_01'} {'spike_count': [1200, 980], 'probe_name': ['imec0', 'imec1']}
    # {'subject_id': 'mouse_02'} {'spike_count': [1450], 'probe_name': ['imec0']}
```

The data columns of the output are exactly the data columns of the input: a function pod that
follows `GroupBy` receives `spike_count` (and `probe_name`, when the source offers it), never a
plain tag. A data-tag group key stays a data column too (scalar, in both roles), so a
following function can read its value (see [Data-tags](data-tags.md)).

Ordering is deterministic by construction, because orcapod hashes the emitted lists to build
cache keys:

- **Members** are sorted by the input's non-key tags, even though those tags are dropped.
  The tags are taken in name order, each ascending with NaN after every number and nulls
  last, and the internal record id breaks ties. `member_order` names tags to sort by first, in its order; the other
  non-key tags follow in name order. A member is never ordered by a data value: a name in
  `member_order` must be a tag of the input (a data-tag counts), and a data column is
  refused (make it a tag first with `tag_by`).
- **Groups** are emitted sorted by their keys, taken in name order. The order of the names
  in `by` is not part of the operator: `GroupBy(by=["a", "b"])` and `GroupBy(by=["b", "a"])`
  are one operator.
- **Keys** group by their Arrow value, as the joins match them, except for null: rows with
  equal keys form one group, all rows with a null key form one group, and so do all rows
  with a NaN key (NaN equals NaN here; `0.0` equals `-0.0`). A NaN key sorts after every
  number and before null. `GroupBy` compares and orders values with Polars, never as Python
  values, so keys that differ only below what Python keeps are two groups: `time64[ns]`
  values of 1 ns and 2 ns, or two `date64` values on one day.
  When the members of a group hold a float key with different bits (`0.0` and `-0.0`, or NaN
  with another sign or payload), the group emits the one with the smallest bit pattern at
  the column's own width (`float16`, `float32` or `float64`; a logical type stored as a
  float is read through its storage), for
  each key column: `0.0` over `-0.0`, and a positive NaN over a negative one. A signaling
  NaN has smaller bits than the canonical quiet NaN, so when a member holds one, it is the
  key emitted. The emitted key is always a value a member holds, bit for bit, and neither
  the order of the rows nor `member_order` decides it.
- **Values are kept exactly.** Every emitted key and every element of a data list is taken
  from the input's Arrow columns, so a list holds its members' values bit for bit: a
  `time64[ns]` value keeps its nanoseconds, a `date64` value its time of day, a float its
  bits (a signaling NaN stays signaling).
- **No arrangement of the input's columns changes the result.** The order of its tags, the
  order of its data columns and the layout of its table leave every value, record id and
  hash of the output unchanged. The output lists its columns as the input does (the keys in
  the input's tag order); that order is presentation, and no hash depends on it.
- **The order of the input's rows** changes nothing when the source has key columns
  (`record_id_columns`): its record ids follow the rows' content, so a reordered input gives
  a byte-identical output table. Without key columns a record id is the row's position, so
  reordering the rows is a change: the folded record ids differ, and members that share
  every tag (ordered by record id) can swap places in the lists.

```python
units = DictSource(
    data=[
        {"subject_id": "mouse_01", "unit": 0, "probe": "imec1", "spike_count": 980},
        {"subject_id": "mouse_01", "unit": 1, "probe": "imec0", "spike_count": 1200},
        {"subject_id": "mouse_01", "unit": 0, "probe": "imec0", "spike_count": 1100},
    ],
    tag_columns=["subject_id", "unit", "probe"], tag_only_columns=True,
)
for _, data in units.group_by(["subject_id"]).iter_data():
    print(data.as_dict())
    # {'spike_count': [1100, 1200, 980]}
for _, data in units.group_by(["subject_id"], member_order=["unit"]).iter_data():
    print(data.as_dict())
    # {'spike_count': [1100, 980, 1200]}
```

By default the members are ordered by `probe`, then `unit` (name order), whatever the order
of `tag_columns`. With `member_order=["unit"]`, they are ordered by `unit`, then `probe`. The
option is part of the operator's identity only when it is given, so a `GroupBy` without it
keeps its hash.

A grouped stream can be grouped again on a coarser key; its data lists then nest one level
deeper (`list[list[T]]`). The members of the second grouping are ordered by the first
grouping's keys that are not in the coarser key (in name order, or as `member_order` gives),
then by record id; a tag the first grouping dropped no longer takes part.

Every name in `by` must be a **scalar tag column** of the input. `GroupBy` raises
`InputValidationError` for an unknown column, a data column, or a list-valued tag column --
the last usually means the stream came from `Batch`, so group *before* batching rather than
after.

A tag whose type has no order can be neither a key nor a non-key tag of the input, because
every non-key tag orders the members: a struct or a map (a user class, a `dict[K, V]`), an
interval, a union. `GroupBy` raises `InputValidationError` for it, from the schema alone. A
key that is a list of any kind, a fixed-size list included, is refused as list-valued. Since
`GroupBy` drops a non-key tag anyway, drop it before grouping, with `select_tag_columns`
naming the tags to keep. A list-valued non-key tag orders the members element by element,
nulls last at every depth.

The fluent method accepts separate key names or one collection of keys.

```python
grouped = units.group_by("subject_id", "probe", member_order=["unit"])
same = units.group_by(["probe", "subject_id"], member_order=["unit"])
assert same.pipeline_hash() == grouped.pipeline_hash()
```

### Explode

`Explode` expands parallel lists into one row per element. This API is provisional and
likely to change. The fluent method accepts list-column names as positional arguments
or as one collection. You can also use `tag_from` alone. Expand a list-valued tag or choose a new index tag or a list column
whose elements will be the tag. Columns outside the expansion repeat unchanged on every
output row.

```python
import pyarrow as pa
from orcapod.sources import ArrowTableSource

samples = ArrowTableSource(
    pa.table({
        "cohort": ["A", "B"],
        "run": [1, 2],
        "sample": [["s1", "s2"], ["s3"]],
        "readings": [[10, 20], [30]],
        "weights": [[0.25, 0.75], [1.0]],
    }),
    tag_columns=["cohort", "run"],
    tag_only_columns=True,
)

by_index = samples.explode("readings", "weights", index_tag="member")
assert by_index.pipeline_hash() == samples.explode(
    ["readings", "weights"], index_tag="member"
).pipeline_hash()
by_sample = samples.explode("readings", "weights", tag_from="sample")
rows = by_index.as_table().select(["cohort", "member"]).to_pylist()
print(sorted((row["cohort"], row["member"]) for row in rows))
# [('A', 0), ('A', 1), ('B', 0)]
print(sorted(by_sample.as_table()["sample"].to_pylist()))
# ['s1', 's2', 's3']
```

The index starts at zero for each input row. `tag_from` expands the named column and
gives its elements the tag role. A data column chosen this way becomes a data-tag.
An existing tag named in `tag_from` behaves like a positional column. A data-tag keeps
both roles. Repeated elements in an expanded tag within a single input row emit
`ExplodeRepeatedTagWarning` once per operator and every element is still emitted.

The lists in each input row must all have the same length, including `tag_from`.
Parallel empty lists yield zero rows. A null list, unequal lengths, or a null element in
any expanded list raises `InputValidationError`. Expansion removes one list layer and
preserves the Arrow element type. An expanded data element carries its corresponding list token
or its parent token with `[i]` appended for a non-empty scalar string token. An empty or
null scalar token gives each element a null token. The system record ID also gains `[i]`,
so two expansions of one upstream can match the same positions in
`Rejoin`. `Explode` is [provisional](#provisional-operators).

[Provenance tracing](provenance.md) does not yet pass through `Explode`, including for
unchanged columns.

### Column selection

Four operators for including or excluding columns:

- **`SelectTagColumns(columns=["col1", "col2"])`** -- keep only the specified tag columns
- **`SelectDataColumns(columns=["col1", "col2"])`** -- keep only the specified data columns
- **`DropTagColumns(columns=["col1"])`** -- remove the specified tag columns
- **`DropDataColumns(columns=["col1"])`** -- remove the specified data columns

```python
from orcapod.sources import DictSource
from orcapod.operators import SelectDataColumns

source = DictSource(
    data=[
        {"subject_id": "mouse_01", "age": 12, "weight": 25.3},
        {"subject_id": "mouse_02", "age": 8, "weight": 22.1},
        {"subject_id": "mouse_03", "age": 15, "weight": 27.8},
    ],
    tag_columns=["subject_id"], tag_only_columns=True,
)

select = SelectDataColumns(columns=["weight"])
result = select.process(source)
print(result.keys()[1])  # ('weight',)
```

Selecting a column that does not exist raises `InputValidationError`; pass `strict=False` to
ignore missing columns instead.

Two more act on named columns whether each is a tag or a data column:

- **`DropColumns(columns=["col1", "col2"])`** -- remove the named columns, tag or data
- **`SelectColumns(columns=["col1", "col2"])`** -- keep exactly the named columns, tag or
  data, and remove every other tag and data column

Streams offer them as `drop_columns` and `select_columns`, which take the names as one or
more strings or as one collection: `stream.drop_columns("a", "b")` is
`stream.drop_columns(["a", "b"])`. A removed data column's source-info column goes with it,
and system tags are kept, as with the four operators above.

```python
sessions = DictSource(
    data=[
        {"subject_id": "mouse_01", "session": 1, "age": 12, "weight": 25.3},
        {"subject_id": "mouse_02", "session": 2, "age": 8, "weight": 22.1},
    ],
    tag_columns=["subject_id", "session"], tag_only_columns=True,
)

dropped = sessions.drop_columns("session", "age")
print(dropped.keys())  # (('subject_id',), ('weight',))
```

```python
selected = sessions.select_columns(["session", "weight"])
print(selected.keys())  # (('session',), ('weight',))
```

A stream needs at least one data column, so `drop_columns` of every data column, or
`select_columns` naming no data column, raises `InputValidationError` when it is called.
Selecting no tag column is allowed.

`SelectDataColumns` is also how you narrow a stream before a
[function pod](function-pods.md), which accepts only the data columns its function declares.

### Column renaming

- **`MapTags(name_map={"old_name": "new_name"})`** -- rename tag columns
- **`MapData(name_map={"old_name": "new_name"})`** -- rename data columns
- **`MapColumns(name_map={"old_name": "new_name"})`** -- rename columns, tag or data, in
  one step

Columns that are not in `name_map` are kept unless you pass `drop_unmapped=True`. A renamed
data column's source-info column is renamed with it, and system tags are kept.

```python
from orcapod.operators import MapData

renamed = MapData(name_map={"age": "age_weeks"})(source)
print(renamed.keys()[1])  # ('age_weeks', 'weight')
```

Streams offer them as `map_tags`, `map_data` and `map_columns`. `map_columns` renames tag and
data columns in one call; a renamed tag stays a tag and a renamed data column stays data:

```python
renamed = sessions.map_columns({"session": "session_no", "age": "age_weeks"})
print(renamed.keys())  # (('subject_id', 'session_no'), ('age_weeks', 'weight'))
```

The three methods also take the renames as keyword arguments, `old="new"`. Both forms build
the same operator, with the same hashes:

```python
by_keyword = sessions.map_columns(session="session_no", age="age_weeks")
print(by_keyword.pipeline_hash() == renamed.pipeline_hash())  # True
```

Give the renames as one dict (the only positional argument) or as keyword arguments, not both.
`drop_unmapped`, `strict` and `label` are options, never renames: a column with one of those
names, or a name that is not a Python identifier (`"spike count"`), is renamed through the dict.

A name that is not a column the operator renames raises `InputValidationError` when the
operator is called: a tag name for `map_data`, a data name for `map_tags`, and for all three a
name that is no column at all. The message names the columns that exist and, for a column of
the other kind, the method that renames it. Pass `strict=False` to ignore such names instead.

```python
from orcapod.errors import InputValidationError

try:
    sessions.map_tags({"age": "age_weeks"})
except InputValidationError as error:
    print(error)
# MapTags: ['age'] not among the tag columns ['subject_id', 'session'] (use strict=False to ignore names that are not tag columns); 'age' is a data column: use map_data
```

A new name already taken by a column that is not renamed is refused too.

### Filter

!!! warning "Provisional"
    `Filter` is a [provisional operator](#provisional-operators): its identity is not frozen
    with data context v1 and may change in a later release (ITL-1374). Building one issues
    `ProvisionalHashWarning` once per process.

`stream.filter(...)` (the operator `Filter`) keeps the rows that satisfy a condition. Every
column, value and type passes through unchanged; only rows are dropped, in input order.
Keywords and mappings are equalities, as a source's `where` takes them; every other
condition is built from `col(name)`:

```python
import pyarrow as pa
from orcapod import col
from orcapod.sources import ArrowTableSource

recorded = ArrowTableSource(
    pa.table(
        {
            "session": ["s1", "s1", "s1", "s2", "s2", "s3"],
            "unit": [3, 7, 9, 3, 7, 3],
            "t": [0.5, 1.2, 2.0, 0.7, float("nan"), 3.1],
            "rate": [4.0, None, 2.5, 6.1, 0.0, None],
            "probe": ["imec0", "imec1", "imec0", "imec1", "imec0", "imec1"],
        }
    ),
    tag_columns=["session", "unit"],
    tag_only_columns=True,
    source_id="recorded",
)


def kept(stream):
    """The (session, unit) pairs a stream holds, sorted."""
    return sorted((row["session"], row["unit"]) for row in stream.as_table().to_pylist())


print(kept(recorded.filter(session="s1", probe="imec0")))
# [('s1', 3), ('s1', 9)]
print(kept(recorded.filter({"session": "s1", "probe": "imec0"})))
# [('s1', 3), ('s1', 9)]
print(kept(recorded.filter(col("unit").is_in([3, 7]), col("t") < 1.0)))
# [('s1', 3), ('s2', 3)]
print(kept(recorded.filter(col("t").between(0.5, 2.0))))
# [('s1', 3), ('s1', 7), ('s1', 9), ('s2', 3)]
print(kept(recorded.filter(col("rate").is_null())))
# [('s1', 7), ('s3', 3)]
print(kept(recorded.filter((col("session") == "s3") | (col("t") < 0.6))))
# [('s1', 3), ('s3', 3)]
print(kept(recorded.filter(~col("unit").is_in([3, 7]))))
# [('s1', 9)]
```

The conditions are:

| Condition | Written | Column types |
|---|---|---|
| equality | `column=value`, `{column: value}`, `col(c) == v`, `col(c) != v` | bool, integers, floats, strings, binary, dates, timestamps |
| membership | `col(c).is_in([v1, v2, ...])` | the same |
| comparison | `col(c) < v`, `<=`, `>`, `>=` | integers, floats, strings, binary, dates, timestamps |
| range | `col(c).between(low, high)`, both ends included | the same |
| null test | `col(c).is_null()`, `col(c).is_not_null()` | every type |
| boolean column | `col(c)` (true rows, `col(c) == True`), `~col(c)` (false rows, `col(c) == False`) | bool |
| struct field | `col(c).field("f")`, then any condition above | a struct column |
| two columns | `col(a) < col(b)` and the other comparisons | two columns of one Arrow type |
| combined | several arguments and keywords (all hold), `a & b`, `a \| b`, `~a` | |

A condition has no Python truth value. Testing it with `if`, `not` or `bool()` raises
`TypeError`, as does a chained comparison such as `1.0 <= col("t") <= 2.0` or using a
condition as the left operand of `and` or `or`. Expressions such as `True and c` and
`False or c` return `c` directly. To combine conditions, use `&`, `|` and `~` with each
comparison in parentheses, or pass separate conditions to `filter()` to require all of
them. Use `col("t").between(1.0, 2.0)` for a range that includes both ends.

```python
try:
    recorded.filter(1.0 <= col("t") <= 2.0)
except TypeError as error:
    print(str(error).split(".")[0])
# Condition has no truth value

bounds = (col("t") >= 1.0) & (col("t") <= 2.0)
assert kept(recorded.filter(bounds)) == kept(recorded.filter(col("t").between(1.0, 2.0)))
assert kept(recorded.filter(bounds)) == kept(recorded.filter(col("t") >= 1.0, col("t") <= 2.0))
print(kept(recorded.filter(bounds)))
# [('s1', 7), ('s1', 9)]

either_session = (col("session") == "s1") | (col("session") == "s2")
print(kept(recorded.filter(either_session & ~(col("unit") == 9))))
# [('s1', 3), ('s1', 7), ('s2', 3), ('s2', 7)]

assert (True and bounds) is bounds
assert (False or bounds) is bounds
```

Use `col(c).is_in([...])` to test membership in a list.

A boolean column is a condition on its own: `col("c")` keeps the rows where it is true and
`~col("c")` the rows where it is false. They are the conditions `col("c") == True` and
`col("c") == False`, with the same identity. A null is neither true nor false, so a row
with a null is kept by neither. A column that is not boolean is refused when the filter
meets the stream:

```python
from orcapod.errors import InputValidationError

checked = ArrowTableSource(
    pa.table(
        {
            "unit": [3, 7, 9, 11],
            "noisy": [False, True, None, False],
            "sorted": [True, True, False, None],
        }
    ),
    tag_columns=["unit"],
    tag_only_columns=True,
    source_id="checked",
)


def units(stream):
    return sorted(stream.as_table()["unit"].to_pylist())


print(units(checked.filter(col("noisy"))))
# [7]
print(units(checked.filter(~col("noisy"))))
# [3, 11]
print(units(checked.filter(~col("noisy") & col("sorted"))))
# [3]
print(units(checked.filter(col("noisy") | ~col("sorted"))))
# [7, 9]
assert checked.filter(~col("noisy")).content_hash() == checked.filter(noisy=False).content_hash()

try:
    checked.filter(col("unit"))
except InputValidationError as error:
    print(str(error).split(";")[0])
# Filter: column 'unit' holds int, but the value True is a bool
```

A condition that no row can satisfy is kept as written and keeps zero rows: Orcapod does not
try to tell a contradiction (there is no general way). Naming one column twice in one call
with two values is refused, as an argument error:

```python
print(recorded.filter((col("session") == "s1") & (col("session") == "s2")).as_table().num_rows)
# 0
try:
    recorded.filter({"session": "s1"}, session="s2")
except ValueError as error:
    print(error)
# column 'session' is named twice in one call, as 's1' in the mapping and as 's2' as a keyword; give it once
```

A tag column and a data column are filtered alike. A value must be exactly of its column's
Python type, and fit its Arrow type: `7` is accepted for a `uint32` column, `-1` is not, and
`1` is refused for a float column (write `1.0`). Orcapod converts no value:

```python
from orcapod.errors import InputValidationError

try:
    recorded.filter(col("t") > 1).as_table()
except InputValidationError as error:
    print(error)
# Filter: column 't' holds float, but the value 1 is a int; convert it explicitly: Orcapod converts no value
```

**Nulls.** A comparison with a null is unknown, and a row whose condition is unknown is
dropped, as in SQL and Polars. So `col("rate") != 4.0` and `~(col("rate") > 1.0)` both drop
the rows where `rate` is null; to keep them, say so:

```python
print(kept(recorded.filter(col("rate") != 4.0)))
# [('s1', 9), ('s2', 3), ('s2', 7)]
print(kept(recorded.filter((col("rate") != 4.0) | col("rate").is_null())))
# [('s1', 7), ('s1', 9), ('s2', 3), ('s2', 7), ('s3', 3)]
```

`filter` does not narrow a column's type: after `col("rate").is_not_null()` the column is
still `float | None`. Use [DropNulls](#dropnulls) when a function needs a plain `float`.

**Floats.** Floats match as Orcapod matches them everywhere: `0.0` equals `-0.0`, a NaN equals
a NaN, and a NaN is greater than every number. So `col("t") >= 1.0` keeps the NaN row:

```python
print(kept(recorded.filter(col("t") >= 1.0)))
# [('s1', 7), ('s1', 9), ('s2', 7), ('s3', 3)]
```

**A field of a struct column.** `col("info").field("kind")` reads the field `kind` of the
struct column `info` (a struct inside a struct too: `.field("a").field("b")`). A null struct
makes its fields null. An unknown field is refused with a message listing the fields the
column has.

**Identity.** The filter's identity is its condition in a canonical form: the order of the
arguments, of the keywords, of `&` and `|` operands and of the `is_in` values never counts,
and values keep their types (`1`, `1.0` and `True` are three conditions):

```python
first = recorded.filter(col("unit").is_in([3, 7]), session="s1")
second = recorded.filter({"session": "s1"}, col("unit").is_in([7, 3]))
print(first.pipeline_hash() == second.pipeline_hash())
# True
```

The conditions are checked when the filter is built and when it meets its input, so a filter
that works on a stream works the same inside a `PipelineJob`.

`head()` of a filter shows, without computing anything, the rows of its input's own `head()`
that match: it may show fewer rows than asked, or none, and says which rows it looked at.
Over a step that has not run (a function pod, for example) it reads not computed, as any
`head()` does:

```python
# The input's first 3 rows hold t = 0.5, 1.2 and 2.0: two match.
print(recorded.filter(col("t") >= 1.0).head(3).as_table().num_rows)
# 2
```

**`where` and `filter`.** `SpiralDBTableSource.where` restricts the rows read from the source.
`filter` adds a pipeline node whose condition enters the identity of every step after it.
For supported equalities and ranges, see [Restricting a source](sources.md#restricting-a-source-versus-filtering-in-the-pipeline).

**What is read, and what is applied after reading.** `stream.explain()` (new in this
release) says, for every source a stream reads, what the source applies itself (its `where`
restriction and limit) and which steps drop rows after the rows are read. A `filter` over an
unrestricted table reads the whole table, and `explain()` says so. It computes, reads,
polls and writes nothing, and runs no code of yours:

```python
print(recorded.filter(col("t") >= 1.0, label="late").drop_nulls(["rate"]).explain())
# DynamicPodStream[DropNulls] reads:
#   source 'arrow_table_v1:recorded' (ArrowTableSource)
#     applied by the source: nothing (the whole table is read)
#     applied after reading: t >= 1.0 (Filter[late]); no null in rate (DropNulls)
```

Every source gets one block, in source-name order, and the steps are listed from the source
upward. A join's unmatched rows are listed too (`rows without a match in 'probes' are
dropped (Join)`), as are `SemiJoin`, `MergeJoin`, `Rejoin`, `DropNulls`,
`PolarsFilter` (not recommended: see [PolarsFilter](#polarsfilter)),
`Batch(drop_partial_batch=True)` and `Pick` or `Index` with `fail_on_miss=False`. A derived or
cached source cannot say what it reads (it reads rows stored earlier): its block says "not
known for this source kind". The result is an `Explanation` (`orcapod.types`), plain data
whose `text()` is what it prints. The preview of a `Filter` directly over a source shows the
same split in one line of its header.

When `filter` cannot say what you need (arithmetic between columns, a string function),
compute the test as a column in a function pod and filter on that column. `PolarsFilter`
takes such an expression directly, but it is not recommended: see the warning in
[PolarsFilter](#polarsfilter).

### PolarsFilter

!!! warning "Not recommended: it can change the values it passes through"
    `PolarsFilter` passes every column of its input through Polars, also the columns its
    predicates do not read, and Polars does not hold every Arrow type exactly. The known
    case: a `date64` value that is not at midnight comes back at midnight, with no error
    (ITL-1296, not fixed). A `decimal256` column, read by a predicate or not, makes Polars
    panic: the filter raises `pyo3_runtime.PanicException`, which is a `BaseException` and not
    an `Exception`, so `except Exception` does not catch it (`except BaseException` does),
    and no row is returned. Use [`Filter`](#filter), which passes every value through as it
    is. Building a `PolarsFilter` (the class, or `stream.polars_filter(...)`) issues
    `PolarsFilterWarning` (`orcapod.errors`) every time, and loading a saved job issues it
    once for each `PolarsFilter` the job holds. The samples below issue it when they run.

!!! warning "Provisional"
    `PolarsFilter` is a [provisional operator](#provisional-operators): its identity is not
    frozen with data context v1 and may change in a later release (ITL-1247). Building one
    issues `ProvisionalHashWarning` once per process.

`PolarsFilter(predicates=[...], constraints={...})`, or `stream.polars_filter(*predicates,
**constraints)`, keeps the rows that satisfy every Polars expression in `predicates` and
equal every value in `constraints`. An equality or a comparison of a column with a value is
written with [`Filter`](#filter) instead: `stream.filter(col("age") > 10)`,
`stream.filter(subject_id="mouse_01")`.

An expression predicate is part of the filter's identity, so a filtered stream can feed a
join, a function pod or a `PipelineJob`. Two filters written with the same expression share
their hashes, even when the expression is spelled differently:

```python
import polars as pl
from orcapod.operators import PolarsFilter

by_operator = PolarsFilter(predicates=[pl.col("age") > 10])(source)
by_method = source.polars_filter(pl.col("age").gt(10))
print(by_operator.pipeline_hash() == by_method.pipeline_hash())
# True
```

Orcapod hashes the expression through its own canonical encoding (label `polars_expr_v1`,
see the [hashing reference](../reference/hashing.md#1c-polars-expression-predicates)), which
covers column references; literals (numbers, strings, booleans, null, dates, times,
datetimes, durations, decimals, bytes, and Python lists of integers, floats, strings,
booleans, dates, times, datetimes or durations, but not of decimals or bytes); comparisons;
arithmetic;
`&`, `|`, `^` and `~`; `is_null`, `is_not_null`, `is_nan`, `is_not_nan`, `is_in`,
`is_between`, `all_horizontal`, `any_horizontal`, `str.contains`, `str.starts_with`,
`str.ends_with`; and `cast`. A predicate over several columns is supported when each column
is named, as in `(pl.col("x") > 0) & (pl.col("y") < 5)`.

Anything else (a Python function through `map_elements` or `map_batches`, a selector over
several columns such as `pl.all()` or `pl.col("x", "y")`, aggregations, `alias`,
`when/then/otherwise`, NaN or infinite literals, a `pl.Series` literal) raises `ValueError`
naming the expression as soon as the filter's identity is needed. The message suggests keyword
constraints for equality filters, or computing a boolean column in a function pod and
filtering on it:

```python
udf = source.polars_filter(
    pl.col("age").map_batches(lambda s: s > 10, return_dtype=pl.Boolean)
)
try:
    udf.pipeline_hash()
except ValueError as exc:
    print(str(exc).split(":")[0])
# Cannot hash the Polars expression 'col("age").python_udf()' for an Orcapod identity
```

### DropNulls

`DropNulls(columns)` keeps the rows where every named column is non-null, and narrows
each named column from `T | None` to `T`. `DropNulls()`, with no names, does this for every
tag and data column (see [Every column](#every-column) below). Use it when a column is nullable by specification
but a function needs a value: a pod whose parameter is a plain `int` refuses an `int | None`
column, and `Filter` can drop the null rows but leaves the type as it was.

```python
import pyarrow as pa
from orcapod import function_pod
from orcapod.operators import DropNulls
from orcapod.sources import ArrowTableSource

recordings = ArrowTableSource(
    pa.table(
        {
            "session": pa.array(["s1", "s2", "s3"], pa.large_string()),
            "start_ms": pa.array([1000, None, 3000], pa.int64()),
        },
        schema=pa.schema(
            [
                pa.field("session", pa.large_string(), nullable=False),
                pa.field("start_ms", pa.int64(), nullable=True),
            ]
        ),
    ),
    tag_columns=["session"], tag_only_columns=True,
)
print(recordings.output_schema()[1])
# Schema({'start_ms': int | None})


@function_pod(output_keys="start_s")
def to_seconds(start_ms: int) -> float:
    return start_ms / 1000


try:
    to_seconds.pod(recordings)
except ValueError as exc:
    print(str(exc).rsplit(": ", 1)[1])
# column 'start_ms' has type int | None, the function expects int

present = DropNulls("start_ms")(recordings)
print(present.output_schema()[1])
# Schema({'start_ms': int})
print(to_seconds.pod(present).as_table().to_pylist())
# [{'session': 's1', 'start_s': 1.0}, {'session': 's3', 'start_s': 3.0}]
```

The rules:

- **Columns.** Pass one name or a collection of names; a row survives only if every named
  column is non-null. The names may be tag columns, data columns, or both. A name that is
  not a tag or data column of the stream raises `InputValidationError`. With no argument
  the columns are every tag and data column of the input. An empty collection is not "no
  argument": it raises `ValueError`, so a list of names that came out empty never drops
  rows by surprise.
- **What counts as null.** Only the top-level value: a null list or a null struct is null. An
  empty list, a list that holds nulls, a struct whose fields are null and a floating-point
  NaN are not. Nested fields keep their nullability.
- **Already non-nullable columns** are accepted and left as they are, so applying the
  operator twice is the same as applying it once.
- **Everything else is unchanged**: other columns' types and nullability, logical types
  (a `Path | None` column becomes `Path`), system tags, source info and row order. A result
  with no rows has the same narrowed schema.
- **Identity** is the set of names: `DropNulls("a")`, `DropNulls(["a"])` and
  `DropNulls({"a"})` are one operator, and the order of names does not matter.
  `DropNulls()` has one fixed identity of its own, whatever stream it is applied to.
- **Row hashes.** Nullability is part of a row's Arrow schema, so a surviving row's data
  hash changes when a named data column was nullable (its tag hash, when a named tag column
  was). The new hash is the one the row has in a stream that declared the column
  non-nullable from the start.

Tag columns work the same way. A stream whose key column is `str | None` can be joined with
one whose key is `str`: a null key matches nothing, so the joined key comes out `str` (see
`Join`). Narrowing still matters wherever a column must be `T` before it is consumed, such
as a pod parameter typed `str`. The stream method is `drop_nulls`:

```python
by_method = recordings.drop_nulls("session", "start_ms")
by_operator = DropNulls(["start_ms", "session"])(recordings)
print(by_method.pipeline_hash() == by_operator.pipeline_hash())
# True
```

#### Every column

`DropNulls()` and `stream.drop_nulls()`, with no names, drop every row that has a null in
**any** tag or data column, and make every tag and data column non-nullable. System-tag,
source-info, context and meta columns are never tested (meta columns are not carried
at all, as by every operator).

```python
visits = ArrowTableSource(
    pa.table(
        {
            "session": pa.array(["s1", "s2", "s3", "s4"], pa.large_string()),
            "start_ms": pa.array([1000, None, 3000, 4000], pa.int64()),
            "notes": pa.array([None, "noisy", None, "ok"], pa.large_string()),
        }
    ),
    tag_columns=["session"], tag_only_columns=True,
)
print(visits.output_schema())
# (Schema({'session': str | None}), Schema({'start_ms': int | None, 'notes': str | None}))

complete = visits.drop_nulls()
print(complete.output_schema())
# (Schema({'session': str}), Schema({'start_ms': int, 'notes': str}))
print(complete.as_table().to_pylist())
# [{'session': 's4', 'start_ms': 4000, 'notes': 'ok'}]

timed = visits.drop_nulls("start_ms")
print(timed.as_table().to_pylist())
# [{'session': 's1', 'start_ms': 1000, 'notes': None}, {'session': 's3', 'start_ms': 3000, 'notes': None}, {'session': 's4', 'start_ms': 4000, 'notes': 'ok'}]
```

!!! warning "The no-argument form can drop most of a table"

    A null in any tag or data column drops the row, including a column that is empty for a
    good reason. Above, `notes` is empty for most sessions, so three of the four rows are
    gone although only one of them lacks `start_ms`. Sources whose columns are all nullable
    are common: SpiralDB stores every column as nullable. For such a source, name the columns
    a downstream step needs (`drop_nulls("start_ms")`); that is the precise form. Use the
    no-argument form only when every column must be present.

The column names are read from each input stream when the operator is applied, so one
`DropNulls()` object works on any stream. On the same stream it gives the rows and schema
of `DropNulls([every tag and data column])`, but the two are different operators: their
identities, and so the pipeline and content hashes of their output streams, differ.

```python
by_name = DropNulls(["session", "start_ms", "notes"])(visits)
print(complete.as_table() == by_name.as_table())
# True
print(complete.pipeline_hash() == by_name.pipeline_hash())
# False
```

### AddTags

`AddTags` adds tags that hold one constant value on every row, for example to label a stream
before joining it with others or grouping it. Streams offer it as `add_tags`, with the tags as
keyword arguments or as one dict (the only positional argument), as `map_tags` takes its renames:

```python
labelled = sessions.add_tags(cohort="A", run=3)
print(labelled.keys())  # (('subject_id', 'session', 'cohort', 'run'), ('age', 'weight'))
for tag, data in labelled:
    print(tag.as_dict(), "->", data.as_dict())
# {'subject_id': 'mouse_01', 'session': 1, 'cohort': 'A', 'run': 3} -> {'age': 12, 'weight': 25.3}
# {'subject_id': 'mouse_02', 'session': 2, 'cohort': 'A', 'run': 3} -> {'age': 8, 'weight': 22.1}
```

The new tags follow the input's tags, in name order: they are a set, and the order they are
given in is not kept. `add_tags(run=3, cohort="A")` is the same operator, with the same hashes
and the same columns:

```python
reordered = sessions.add_tags(run=3, cohort="A")
print(reordered.keys())  # (('subject_id', 'session', 'cohort', 'run'), ('age', 'weight'))
print(reordered.content_hash() == labelled.content_hash())  # True
```

Data columns, their source info and the system tags are unchanged. A value's type is the tag's type, with no inference: a `bool`
becomes Arrow `bool`, an `int` `int64`, a `float` `double`, a `str` `large_string` and a `bytes`
`large_binary`, and every new tag is non-nullable:

```python
print(labelled.output_schema()[0])
# Schema({'subject_id': str, 'session': int, 'cohort': str, 'run': int})
```

Any other value is refused, `None`, `Decimal`, `datetime` and `date` among them, and so is an
`int` outside the `int64` range or a float that is NaN or infinite. A name that is already a tag
or data column of the stream raises `InputValidationError` when the operator is called:

```python
try:
    sessions.add_tags(age=1)
except InputValidationError as error:
    print(error)
# add_tags: cannot add a tag with an existing column's name: 'age' is a data column
```

The names and values, in name order, are the operator's identity, so two different values are
two operators, with different hashes and stored tables, while two orders of the same tags are
one operator.

On a stream with [data-tags](data-tags.md), the data-tags stay data-tags and the new tags are
plain: a constant tag is never a data value.

### Pick and Index

`Pick(column, key)` extracts one entry from a struct- or dict-typed data column, and
`Index(column, i)` extracts one element from a list-typed data column (for example, a column
produced by `Batch` or `GroupBy`). See the [API reference](../api/operators.md).

With `out=None` the extracted value replaces the column in place. With `out="name"` it is added
as a new column and the original is kept. By default, a missing dict key or an out-of-bounds
list index raises `InputValidationError` naming the operator, column and key or index. Set
`fail_on_miss=False` to drop such rows. `stream.pick(...)` and `stream.index(...)` follow the
same rule. Explicit dropping gives the operator a distinct identity.

```python
from orcapod.sources import DictSource

readings = DictSource(
    [
        {"sensor": "a", "run": 1, "meta": {"level": 10}, "samples": [1, 2]},
        {"sensor": "b", "run": 1, "meta": {"level": 20}, "samples": [3]},
        {"sensor": "c", "run": 1, "meta": {"other": 30}, "samples": [4, 5]},
    ],
    tag_columns=["sensor", "run"],
    tag_only_columns=True,
    data_schema={"sensor": str, "run": int, "meta": dict[str, int], "samples": list[int]},
)
levels = readings.pick("meta", "level", out="level", fail_on_miss=False)
seconds = readings.index("samples", 1, out="second", fail_on_miss=False)
print(sorted((tag["sensor"], data["level"]) for tag, data in levels.iter_data()))
# [('a', 10), ('b', 20)]
print(sorted((tag["sensor"], data["second"]) for tag, data in seconds.iter_data()))
# [('a', 2), ('c', 5)]
```

Every other column keeps its input Arrow type, and the extracted column takes the input's
element or value Arrow type (a `list<int8>` column yields `int8`), both normalized to their
large variants as described in [Arrow types of operator outputs](#arrow-types-of-operator-outputs)
(a `list<string>` column yields `large_string`). The extracted column is
`NOT NULL`: its predicted type (`int`, not `int | None`) is not Optional, so an element or value
that is `None` raises `ValueError` naming the operator, the column and the row's tag, whatever
`fail_on_miss` is.

## Provisional operators

Data context v1 freezes the hashes of Orcapod at the 0.4.0 release: from then on a pipeline
keeps its stored paths, record ids and default source ids from one release to the next. A
provisional operator is outside that freeze. Its identity is still being decided, so a later
release may change it, and with it the content and pipeline hashes, stored paths and record
ids of its results and of every step downstream of it. A pipeline that contains one keeps its
hashes across releases only until such a change: after it, those steps compute their results
again instead of reusing them. Nothing stored is lost or wrong; the earlier rows stay where
they are. A provisional operator's behaviour and arguments may change in a later version,
not only its identity and hashes.

The provisional operators are listed in one place:

```python
from orcapod.operators import PROVISIONAL_OPERATORS

print(sorted(PROVISIONAL_OPERATORS))
# ['AddTags', 'Batch', 'Explode', 'Filter', 'GroupBy', 'Index', 'MapColumns', 'MapTags', 'MergeJoin', 'Pick', 'PolarsFilter', 'Rejoin', 'TagBy']
```

They are the operators whose identity choice is not yet obvious and solid (developer,
November 19, 2026). Each name maps to the issue that decides its identity or output:

| Operator | Why it is provisional |
|---|---|
| `GroupBy`, `Batch` | their output for a data-tag and its data column (ITL-1017) |
| `Explode` | the list expansion API and identity may change (ITL-2030) |
| `MergeJoin` | its rules for data-tags (ITL-1018); it became ordered in this release |
| `MapTags` | its rename rules for data-tags (ITL-1018) |
| `MapColumns` | its behaviour with data-tags (ITL-1022) |
| `Pick`, `Index` | their miss policy changed in this release (ITL-439) |
| `PolarsFilter` (not recommended: see [PolarsFilter](#polarsfilter)) | whether the order of its predicates belongs to its identity (ITL-1247) |
| `TagBy`, `AddTags` | days old, their identities just changed: the review of the tag operators (ITL-1290) |
| `Filter` | new: a row filter over a condition, provisional until its first use has shown what the canonical form of a condition must hold; its spelling and literal rule await the developer's decision (ITL-1374) |
| `Rejoin` | new: puts the branches of one stream back together by matching system tags (ITL-1336); its matching rule changed in this release (ITL-1355) |

Every other operator is frozen with data context v1: `Join`, `SemiJoin`, `MapData`, the
column selections (`SelectTagColumns`, `SelectDataColumns`, `DropTagColumns`,
`DropDataColumns`, `SelectColumns`, `DropColumns`) and `DropNulls`.

What you get with a provisional operator: the same results as with any other operator, a
warning, and, should a later release change the operator's identity, a recomputation of its
steps (and of every step downstream) instead of reuse; nothing stored is lost or wrong.
One provisional operator has a fault of its own, apart from being provisional:
`PolarsFilter` is not recommended, because it can change the values it passes through (see
[PolarsFilter](#polarsfilter)).
Building one, directly, through a stream method such as `group_by` or `filter`, or by
loading a saved job that holds one, issues `orcapod.errors.ProvisionalHashWarning` once per
operator per process. It reads, for example, `GroupBy is provisional: its identity is not
frozen with data context v1 and may change in a later release. ...` and points to this
section. A notebook shows it once, below the first cell that builds the operator; it is a
warning, not an error, and the cell runs. To silence it once you have taken note, filter its
class after importing Orcapod:

```python
import warnings

from orcapod.errors import ProvisionalHashWarning

warnings.filterwarnings("ignore", category=ProvisionalHashWarning)
```

An operator leaves the group (its identity is decided) at a release, or before one: from then
on its identity is frozen like every other operator's, and its golden values move into the
frozen golden files (see [Golden hashes](../reference/golden-hashes.md#provisional-files)). An
operator can join the group only while no release has frozen its values: a frozen identity
never becomes provisional again.

## Arrow types of operator outputs

`output_schema()` reports Python types, but every column also has an Arrow type, and
orcapod keeps it predictable.

**Type strictness.** Orcapod is type strict: it never expands or converts a type
implicitly. The only exception is normalization to large variants (below). When inputs
disagree on a column's type, that is an error naming the column and both types, never a
silent widening; convert explicitly.

- **Nothing is inferred from Python values.** An operator types each output column from its
  inputs' Arrow types, never from what PyArrow would guess for the values, so a result's
  types do not depend on the data, on whether it has rows, or on argument order.
- **Types are normalized to their large variants.** `string` becomes `large_string`,
  `binary` becomes `large_binary` and `list` becomes `large_list`, recursively (also inside
  structs). The Arrow hasher treats each pair as identical, so this never changes a hash.
  Every operator does this, also one that passes its rows through unchanged (a select, a
  rename, a filter with nothing to filter, a join), on a plain stream as inside a job. Every
  source gives large types too, so an operator's inputs already have them (see
  [Arrow types of a source](sources.md#arrow-types-of-a-source)).
- **Width, nullability and logical types are kept.** An `int8` column stays `int8`, a
  `float32` column stays `float32`, and a logical type such as `Path` keeps its logical type.
- **List columns built by `MergeJoin`, `Batch` and `GroupBy`** are `large_list<T>`, where `T`
  is the normalized input type, whether or not the result has rows. A list of a logical type
  is that type's logical list (`list[orcapod.path]` for `Path`). Their source-info columns
  are `large_list<large_string>`.
- **Inputs that disagree.** If the inputs of `MergeJoin` give a colliding data column, or
  the inputs of `Join` or `MergeJoin` give a shared tag column, different Arrow types, both
  are normalized first. If they are then the same (for example `string` and
  `large_string`), the join proceeds. Otherwise (for example `int16` and `int32`, or two
  timestamp units) it raises `InputValidationError` naming the column and both types; cast
  one input explicitly. Because `output_schema()` reports Python types, this is detected when
  the join runs, not when the pipeline is built. Two such inputs already have different
  pipeline hashes, since a schema enters every hash as its Arrow schema.
- **Sync and async execution agree.** An operator run asynchronously (`async_execute`, as in
  an async pipeline) yields rows with the same Arrow types, column order, system tags and
  content hashes as the same operator run synchronously, whether its inputs are sources or
  the outputs of other operators and function pods. An input that delivers no rows gives no
  rows on both paths. One limit remains: an async channel carries rows, not a schema, so
  where the sync path returns an empty stream with typed columns the async path emits
  nothing. An operator node that received no rows still reads back the sync path's columns
  and Arrow types: its operator applied to its inputs' zero-row tables (ITL-858, ITL-912).
  A second limit: a data column of the Arrow `null` type (or a list of it) is typed
  `large_string` in a row, so the async path, which carries rows, types it so too
  (ITL-1319).

```python
import pyarrow as pa
from orcapod.sources import ArrowTableSource

def counts(values):
    table = pa.table(
        {
            "subject_id": pa.array(["mouse_01", "mouse_02"], type=pa.string()),
            "count": pa.array(values, type=pa.int8()),
        }
    )
    return ArrowTableSource(table, tag_columns=["subject_id"], tag_only_columns=True)

merged = MergeJoin()(counts([1, 2]), counts([3, 4]))
print(merged.as_table().schema.field("count").type)
# large_list<item: int8>
print(merged.as_table().schema.field("subject_id").type)
# large_string
```

### Writing your own operator

For a given set of input schemas, your operator's result must always have the same columns,
Arrow types and nullability, including for nested fields. This applies regardless of the
input rows and when `static_process` runs on zero-row inputs. The schema predicted by
`output_schema()` must agree with the result.

For example, an operator must give a list column the same item nullability whether or not
the current rows contain null items. Operators whose result schema depends on the data are
unsupported. Orcapod does not check this today. A later version will reject results that
violate this rule.

## Using operators

All operators follow the same interface. Call `.process()` with one or more input streams:

```python
operator = Join()
result_stream = operator.process(subjects, measurements)
```

All standard operators also support `__call__` as a shorthand for `.process()`, so you can
write:

```python
result_stream = Join()(subjects, measurements)
```

The result is a new [stream](streams.md) that you can inspect, iterate, or pass to further
operators or function pods.

### Fluent methods

Every stream also exposes the operators as methods, which reads well when chaining:
`join`, `semi_join`, `batch`, `group_by`, `select_tag_columns`, `select_data_columns`,
`drop_tag_columns`, `drop_data_columns`, `select_columns`, `drop_columns`, `map_tags`,
`map_data`, `map_columns`, `add_tags`, `filter`, `drop_nulls`, `pick` and `index`. There is a `polars_filter`
method too; it is not recommended, because it can change the values it passes through, and it
warns at every call: see [PolarsFilter](#polarsfilter).

```python
adults = subjects.join(measurements, label="with_measurements").filter(col("age") > 10)
for tag, data in adults:
    print(tag.as_dict(), "->", data.as_dict())
# {'subject_id': 'mouse_01'} -> {'weight': 25.3, 'age': 12}
```

`join` takes one or more other streams and creates a single join node.
`semi_join` takes exactly one other stream. Pass settings such as `label` and
`strict` by keyword.

```python
heights = DictSource(
    data=[
        {"subject_id": "mouse_01", "height": 8.1},
        {"subject_id": "mouse_02", "height": 7.5},
    ],
    tag_columns=["subject_id"],
    tag_only_columns=True,
)
profiles = subjects.join(measurements, heights, label="profiles")
assert profiles.as_table().num_rows == 2
assert profiles.pipeline_hash() == Join()(subjects, measurements, heights).pipeline_hash()
```

Pass column names as separate strings or as one collection. A single collection
must be nonempty and be the only positional argument.

```python
sizes = profiles.select_data_columns("height", "weight", strict=True)
assert set(sizes.keys()[1]) == {"height", "weight"}
ages = profiles.drop_data_columns("height", "weight")
assert ages.keys()[1] == ("age",)

selected_tags = units.select_tag_columns("subject_id", "probe")
assert set(selected_tags.keys()[0]) == {"subject_id", "probe"}
by_subject = units.drop_tag_columns("unit", "probe")
assert by_subject.keys()[0] == ("subject_id",)
```

!!! note
    The fluent `map_tags`, `map_data` and `map_columns` methods and the `MapTags`, `MapData`
    and `MapColumns` operator classes all keep the columns they do not rename. Pass
    `drop_unmapped=True` to drop them.

## How it connects to other concepts

- Operators consume and produce [Streams](streams.md)
- [Sources](sources.md) produce the initial streams that operators transform
- [Function Pods](function-pods.md) handle value-level transforms (the complement of operators)
- Operators participate in the [identity chain](identity.md) -- each operator's hash includes
  its own identity plus its upstream hashes
