# Function Pods

Function pods are data-level transforms -- they take each data in a
[stream](streams.md), apply a Python function to its values, and produce a new data with the
function's outputs. Unlike [operators](operators.md), function pods never inspect or modify
tags. They are the primary mechanism for adding computation to an Orcapod pipeline: data
cleaning, feature extraction, model inference, or any transformation that produces new values
from existing ones.

## The `function_pod` decorator

The most common way to create a function pod is with the `@function_pod` decorator. It wraps
a plain Python function so it can be applied to streams:

```python
from orcapod import function_pod

@function_pod(output_keys="bmi")
def compute_bmi(weight: float, height: float) -> float:
    return weight / (height ** 2)
```

Key points:

- **`output_keys`** names the output data column(s). A single string means one output
  column. With two or more keys, Orcapod assigns returned values in key order. The
  returned container must be an instance of the annotated container, so
  `-> tuple[int, str]` accepts a tuple or a named tuple. Each position needs a
  declared type, so `list[int]` cannot declare several outputs. If you supply
  `output_schema` without a return annotation, return a tuple. A container mismatch
  raises `OutputContainerTypeError` before any outputs are stored. A function with
  no outputs (it only reads its inputs) is annotated `-> None`, or not annotated, and
  takes no `output_keys`; its pod has no output columns. `-> None` together with
  `output_keys` raises `ValueError` when the pod is created, and a value other than
  `None` returned by a function with no outputs raises `NoOutputsDeclaredError` (an
  `OutputTypeError`): to keep the value, declare an output key with its type (a return
  annotation or `output_schema`), or return nothing. Such a pod is
  limited for now: in a job its rows fail, over data-tags and before an operator it
  raises (ITL-1260). For a function run for its effect, use a provisional `SideEffectPod`. An
  output that may be
  missing is not "no outputs": it is one output key typed `T | None`, and a returned
  `None` is stored as a null.
- **Function parameters** are matched to the input stream's data columns by name: one data
  column per parameter. A parameter with a default value may be left out of the stream, and
  the default is used. Data columns the function does not take are dropped when the pod is
  called. See [Input columns](#input-columns).
- **Default values** are part of the function's signature hash, so a default must be a value
  Orcapod can hash: `None`, numbers, strings, `bytes`, and lists, tuples, sets and dicts of
  them. A default of another type, such as a `Path`, an `Enum` member, a `datetime` or a
  dataclass instance, raises `TypeError` when the pod is created, naming the parameter. Use
  a hashable default and build the object inside the function, or supply the value as an
  input column. See [Function values and parameter defaults](../reference/hashing.md#1d-function-values-and-parameter-defaults).
- **Inputs are passed by name.** A parameter may be keyword-only (after `*`), but a
  positional-only parameter (before `/`) and `*args` / `**kwargs` raise `ValueError`
  when the pod is created.
- **Parameter types** are used to validate schema compatibility. Give each parameter a type
  annotation, or supply its type through the decorator's `input_schema` mapping. A parameter
  with neither raises `ValueError` when the pod is created.

The decorated function still works as a normal Python function. The pod is accessible via the
`.pod` attribute:

```python
# Call as a normal function
result = compute_bmi(weight=25.3, height=0.12)

# Access the pod for pipeline use
pod = compute_bmi.pod
```

## `FunctionPod` -- lazy in-memory execution

`FunctionPod` is the pod class created by the decorator. When you call `.process()` on it, it
returns a `FunctionPodStream` -- a lazy stream that applies the function to each data on
demand:

```python
from orcapod import function_pod
from orcapod.sources import DictSource

@function_pod(output_keys="bmi")
def compute_bmi(weight: float, height: float) -> float:
    return weight / (height ** 2)

source = DictSource(
    data=[
        {"subject_id": "mouse_01", "weight": 25.3, "height": 0.12},
        {"subject_id": "mouse_02", "weight": 22.1, "height": 0.10},
    ],
    tag_columns=["subject_id"], tag_only_columns=True,
)

# Apply the function pod to the source stream
result = compute_bmi.pod(source)

# Inspect the output schema -- tags pass through, data are replaced
tag_schema, data_schema = result.output_schema()
print("Tag schema:", dict(tag_schema))
# Tag schema: {'subject_id': <class 'str'>}
print("Data schema:", dict(data_schema))
# Data schema: {'bmi': <class 'float'>}

# Iterate over results
for tag, data in result:
    print(f"  {tag.as_dict()} -> {data.as_dict()}")
# {'subject_id': 'mouse_01'} -> {'bmi': 1756.9444444444446}
# {'subject_id': 'mouse_02'} -> {'bmi': 2209.9999999999995}
```

The function pod preserves tags and replaces data columns with the function's output. A
data-tag is the exception: called as `pod(stream)`, the pod lets it fall through, so it stays
both a tag and a data column of the output (see [Data-tags](data-tags.md)).

!!! tip
    Calling a function pod, `compute_bmi.pod(source)`, is the convenient form of
    `compute_bmi.pod.process(source)`: it first drops the data columns the function does not
    take (see [Input columns](#input-columns)). When the stream has exactly the function's
    columns, as here, the two are the same call.

## Input columns

A function takes one data column per parameter, matched by name. Calling the pod,
`compute_bmi.pod(stream)`, is the convenient form: data columns that are not parameters of
the function are dropped, and the function receives the rest. Tag columns are never dropped.

```python
wide = DictSource(
    data=[
        {"subject_id": "mouse_01", "weight": 25.3, "height": 0.12, "age": 12},
        {"subject_id": "mouse_02", "weight": 22.1, "height": 0.10, "age": 8},
    ],
    tag_columns=["subject_id"], tag_only_columns=True,
)

result = compute_bmi.pod(wide)  # 'age' is not a parameter: it is dropped
for tag, data in result:
    print(f"{tag.as_dict()} -> {data.as_dict()}")
# {'subject_id': 'mouse_01'} -> {'bmi': 1756.9444444444446}
# {'subject_id': 'mouse_02'} -> {'bmi': 2209.9999999999995}
```

The drop is not hidden. Orcapod places one `SelectDataColumns` [operator](operators.md)
between the stream and the pod, exactly as if you had written it yourself with the stream's
`select_data_columns` method, so the two pipelines below are the same pipeline: same hashes,
same graph, same stored tables. `SelectDataColumns` is the name that appears in the graph.

```python
narrow = wide.select_data_columns(["weight", "height"])
by_hand = compute_bmi.pod(narrow)

print(result.pipeline_hash() == by_hand.pipeline_hash())
# True
print(result.content_hash() == by_hand.content_hash())
# True
```

Because the unused columns are cut before the function's input is hashed, a change in an
unused column does not cause a recomputation. When the stream already has exactly the
function's columns, no step is added.

Each call that drops columns logs one message at `INFO` level (logger
`orcapod.core.function_pod`) naming them. It is worth reading when a parameter has a default
value: a misspelt column (`Height` for a parameter `height=1.0`) is dropped like any other
unused column and the default is used, and that message is the only trace.

### Exact calls: `strict_columns=True` and `.process()`

To have an extra column rejected instead of dropped, pass `strict_columns=True`, or call
`.process()`, which is the exact primitive and never drops a column:

```python
try:
    compute_bmi.pod(wide, strict_columns=True)
except ValueError as err:
    print(type(err).__name__)
# ValueError

try:
    compute_bmi.pod.process(wide)
except ValueError as err:
    print(type(err).__name__)
# ValueError
```

The error message names both schemas and the first column that does not fit, for example
`Incoming data schema Schema({'weight': float, 'height': float, 'age': int}) is not
compatible with expected input schema Schema({'weight': float, 'height': float}): column
'age' is not a parameter of the function`.

`strict_columns` controls whether an extra column is an error. When there is nothing to
drop, `pod(stream)`, `pod(stream, strict_columns=True)` and `pod.process(stream)` build
the same pipeline and produce identical hashes.

### What is an error in every form

A missing column for a parameter without a default, or a column whose type is incompatible
with its parameter, is rejected with `ValueError` as soon as the pod is applied, however it
is applied. Types need to be compatible, not identical: a `str` column is accepted for a
`str | Path` parameter but rejected for an `int` one. (A parameter that has a default value
may be left out of the stream; the function then uses the default.)

A stream must keep at least one data column, so a stream none of whose data columns is a
parameter is rejected as well.

The same step is available as a stream method: `wide.select_data_columns(["weight", "height"])`.
Tag columns are never affected by this rule -- a function pod passes all tags through
untouched.

## Return values must match the declared type

Each value the function returns is checked against its declared output type before it is
stored or hashed. An explicit `output_schema` supplies the type for each output it declares.
For any other output, the type comes from the return annotation. Returning a `float`
for an output declared `int` raises `OutputTypeError`. The error names the function,
the output, the declared type and the type of the value. The value itself stays on the
error's `value` attribute. The error also says what to return instead.

```python
from orcapod.errors import OutputTypeError

@function_pod(output_keys="half_weight")
def halve(weight: float) -> int:
    return weight / 2  # a float, although the function says it returns an int

weights = DictSource(data=[{"subject_id": "mouse_01", "weight": 25.3}], tag_columns=["subject_id"], tag_only_columns=True)

try:
    list(halve.pod(weights).iter_data())
except OutputTypeError as err:
    print(err)
# Function 'halve' returned float for output 'half_weight', which is declared int. The output does not conform. Return an int instead: round(value), or int(value) to truncate.
```

Fix the function (`return round(weight / 2)`), or declare the type it really returns
(`-> float`).

`OutputTypeError` is a `TypeError` (and a `ValueError`). Inside a `PipelineJob` it counts as
a failure of the function for that row, like an exception the function raises itself. With
the default `error_policy="continue"` the row is skipped and reported to the observer, and
the other rows are computed and stored. With `error_policy="fail_fast"` the run stops and
raises it, on either orchestrator (see "Stopping at the first failed row" below).

The function-output rule is: the returned value must be an instance of the declared type, or an exact numeric equivalent; a subclass stands in for its base. What is stored for a subclass instance is decided by the logical type of the declared class: a user class is stored as the base (the declared class's fields only), while a `torch.nn.Parameter` returned for `-> torch.Tensor` is stored, read back and hashed as an `nn.Parameter`.

| Declared | Returned | Result |
|---|---|---|
| `int` / `float` / `bool` | same-kind NumPy scalar, represented exactly | accepted silently |
| NumPy integer type | Python or NumPy integer within range | accepted silently; out of range rejected |
| `int` / `float` | value-preserving numeric subclass such as `IntEnum` | accepted silently |
| `float` | `numpy.float32`, including `numpy.float32(0.1)` | accepted: widening preserves the original float32 value exactly |
| `numpy.float32` | Python `float` or `numpy.float64`, even `0.5` | rejected: explicitly return `numpy.float32(value)` |
| `float` | NumPy floating scalar wider than 64 bits | rejected: explicitly return `float(value)` |
| `list[T]` | tuple, NumPy array, range, deque, dict view, or iterator | rejected: return `list(value)` |
| `list[T]` | set or frozenset | rejected: return `sorted(value)` for deterministic order |
| `dict[K, V]` | another mapping, such as `MappingProxyType` or `UserDict` | rejected: return `dict(value)` |
| `Literal[...]` | a value that is not a member, or equals one with another type (`True`, `1.0` or `numpy.int64(1)` for `Literal[1]`) | rejected: a `Literal` names exact values, so no numeric exception applies |
| `date` | `datetime` | accepted as a Python subclass; storage keeps the date only |
| `datetime` | an aware `datetime` in any zone | accepted; stored as the same instant, in UTC (see "Dates and times" below) |
| `datetime` | a naive `datetime` (no time zone) | rejected: attach its zone, e.g. `value.replace(tzinfo=timezone.utc)` |
| `datetime` | a `pandas.Timestamp` with a part below one microsecond | rejected, not truncated: `value.floor("us")` or `value.round("us")` |
| `int` | `bool` | accepted as a Python subclass; stored as an integer |
| `int` | float, Decimal, Fraction | rejected; choose an explicit conversion |
| `bool` | `int` | rejected: return `bool(value)` explicitly |
| floating type | integer or bool | rejected: return a floating value explicitly |
| non-optional type | `None` | rejected; declare `T \| None` if null is intended |
| ordinary dataclass or pydantic model | subclass | accepted; storage keeps only declared base fields |
| ordinary dataclass or pydantic model | unrelated class | rejected |
| structural class | another structural class with the same identity | accepted; fields follow the same recursive checks |

Python subclassing takes precedence: `bool` for `int` is accepted, while `int` for
`bool` is rejected. Numeric exceptions otherwise require the same kind.
Nested list elements, dictionary keys and values, and stored user-class fields follow the
same policy. A mismatch raises `OutputTypeError` at the common function-output boundary,
before standalone iteration, table materialization, or sync/async storage can diverge.
Errors name the function, output, declared type and returned type; nested locations show
structure without including returned dictionary keys or converter messages.

!!! note "Large containers are checked cheaply"
    The output check is a convenience: it says precisely what is wrong and how to convert
    it, and it must stay cheap, so a function that returns large lists does not spend
    its time in a Python loop over every element. A list, set or dictionary with more
    than 10 elements is checked as a container (a list must be a list), and its elements
    are not checked one by one. When the elements are declared a plain scalar type
    (`int`, `float`, `bool`, `str`, `bytes`, a date or time type, a NumPy scalar type,
    each optionally `| None`), their types are compared at C speed instead; for a
    `Literal` whose values are all `str`, `int`, `bool`, `bytes` or `None`, their types
    and values (a `Literal` of enum members is checked element by element, since their
    hash can run your code). A wrong element is reported exactly as in a short list. A
    subclass of `list`, `set` or `dict` is always checked element by element.

    Only one other kind of element is left unchecked in a large container: a list or
    dictionary of the plain scalar types above (`list[int]`, `dict[str, float]`, at any
    depth, each optionally `| None`), which Arrow stores from the value alone. Every
    other element (an object of your class, a `File`, a `Path`, a tensor, an array, a
    `set`, anything with a logical type) is always checked one by one, because its
    storage relies on that check: a plain string given for a `File` could otherwise be
    stored and then fail to read back. When storage refuses the output, its elements are
    checked then, so the error names the element as for a short list. But storage does
    not refuse every wrong value: Arrow stores `1.5` given for an `int` as `1`. So
    `[[1.5]]` declared `list[list[int]]` is refused, while the same inner list in a list
    of 11 is stored as `[1]`.

A declared type that storage cannot keep is refused when the pod is defined, before any value
is returned. A dictionary is stored as a list of key/value structs, and Arrow cannot hold a
logical type inside a struct field, so a logical type or native container (`Path`, `UUID`, a
user class, `numpy.ndarray`, `set[int]`, `list[set[int]]`, `list[Path]`) as a dictionary key
or value, at any depth (`dict[str, set[int]]`, `list[dict[str, set[int]]]`, a dataclass field
typed `dict[str, set[int]]`), raises `NestedTypeNotStorableError` naming the parameter or
output (ITL-1150). The same types are faithful as a column, inside a list, and as a field of a
dataclass, an `orcapod.dataclass` or a pydantic model: hold such a value in a dataclass
field, or declare the plain type (`dict[str, list[int]]`).

A Python declaration of a dictionary key or set element as `np.float32` or
`np.float16` raises `NarrowFloatKeyError` when the pod is defined (ITL-1591).
The check follows nested Python types, including the stored fields of user classes.
Two distinct values can narrow to the same stored value and lose an entry. Declare
the key or element as `float` to retain double precision. Narrow floats are supported
as plain values, list elements and dictionary values.

The same check applies when a source, stream input slot or `Data` declares a Python
schema. Arrow tables and Arrow schemas use the existing Arrow conversion path.
A narrow-float key or set element arriving as Arrow data can still lose an entry.

A pod definition can declare a set of user classes stored as structs. When the first
returned value is converted to native set storage, Orcapod 0.4.0 reports an
`OutputTypeError` for that output. Use `list[T]` to return these values, including inside
other types.

Outputs are validated against the declared storage schema immediately, and accepted numeric
exceptions are normalized so downstream pods, hashes and stored rows see the same value.
Eager validation never replaces a compatible user-class object; stored reads keep their
existing registry binding. A `Sub` returned for `Base` reaches the next in-memory pod
as that same `Sub` object. The stored column is `Base`: subclass-only fields are not
stored and do not enter the row hash. Two such values differing only in those extra
fields therefore have the same stored row hash. Likewise, a `datetime` declared as
`date` is passed on unchanged in memory, but storage contains only its date.

A consequence to know: the declared type's logical type decides what is stored, so a
function should read only what its declared parameter type has. A function that reads a
field its declared parameter type does not have (a subclass-only field, or the time of a
`datetime` declared as `date`) gets results that depend on the execution path: standalone
streams and the asynchronous orchestrator pass the in-memory object, while the synchronous
orchestrator and any later read pass the stored base value. Such results can also be reused
across values, because two values that differ only in what is not stored have the same row
hash and the second is served the first one's stored result. This follows from Python
subclassing and is left as it is (ITL-978).

No warning-and-convert path remains for function outputs. Make container conversions
explicit:

```python
@function_pod(output_keys="weights")
def twice(weight: float) -> list[float]:
    return list((weight, weight * 2))

for tag, data in twice.pod(weights):
    print(data.as_dict())
# {'weights': [25.3, 50.6]}
```

Previously stored rows are served unchanged; this check does not repair or recompute them.
Input-source conformance remains outside this change.

### Dates and times

Every Arrow timestamp column reads as the Python type `datetime`, whatever its unit and its
time zone, and a source stores it as given. What a function receives follows the column:

| Column | A function receives |
|---|---|
| `timestamp[s]`, `timestamp[ms]`, `timestamp[us]` (no zone) | a naive `datetime`: the wall time |
| `timestamp[s, tz=...]`, `timestamp[ms, tz=...]`, `timestamp[us, tz=...]` | an aware `datetime`, in the column's zone |
| `timestamp[ns]`, with or without a zone | a `pandas.Timestamp` (a `datetime` subclass), naive or aware likewise |

An output declared `-> datetime` is an instant, stored as `timestamp[us, tz=UTC]` for every
function:

- An aware value in any zone is stored as its exact instant, in UTC: 09:00 in Los Angeles on
  2 January (UTC-8) is stored as 17:00 UTC, and 09:00 there on 2 July (UTC-7, daylight
  saving time) as 16:00 UTC; each reads back as the same instant, also for an offset with a
  part below one second.
- A naive value names no instant, so it is refused with an `OutputTypeError` that says so
  and how to attach a zone.
- A value with a part below one microsecond (a `pandas.Timestamp` from an `ns` column with
  nanoseconds) is refused, not truncated: `value.floor("us")` or `value.round("us")` says
  what to keep. One whose part below a microsecond is zero is stored exactly.
- The same rule holds for a `datetime` inside a list, a dict or a class field, and for the
  Python values of a `DictSource` or a `ListSource`. There it raises `NaiveDatetimeError`
  or `SubMicrosecondDatetimeError`, both `ValueError`s, and names the value. A
  `DataFrameSource` given a plain dict or list is not covered yet: Polars converts the
  values before Orcapod sees them, so a naive value is stored without a zone and
  nanoseconds are dropped (ITL-1330). Over a real data frame, a `DataFrameSource` keeps
  each timestamp column's unit and zone as given.

A function over a column without a zone therefore says which zone its wall times are in:

```python
from datetime import datetime, timedelta, timezone

import pyarrow as pa
from orcapod.sources import ArrowTableSource

# A timestamp column without a time zone: its wall times are UTC.
started = pa.array([1_700_000_000, 1_700_003_600], pa.int64()).cast(pa.timestamp("s"))
sessions = ArrowTableSource(
    pa.table(
        {"session": ["s1", "s2"], "started": started.cast(pa.timestamp("us"))},
        schema=pa.schema(
            [
                pa.field("session", pa.large_string(), nullable=False),
                pa.field("started", pa.timestamp("us"), nullable=False),
            ]
        ),
    ),
    tag_columns=["session"],
    tag_only_columns=True,
    source_id="sessions",
)

@function_pod(output_keys="ended")
def end_naive(started: datetime) -> datetime:
    return started + timedelta(minutes=30)  # still naive

try:
    list(end_naive.pod(sessions).iter_data())
except OutputTypeError as err:
    print(err)
# Function 'end_naive' returned datetime.datetime for output 'ended', which is declared datetime.datetime: Naive datetimes are refused because storing an instant in UTC requires a time zone. The output does not conform. Attach the time zone of the wall time. Use value.replace(tzinfo=timezone.utc) when it is UTC or value.replace(tzinfo=ZoneInfo("Europe/Berlin")) for another zone (value.astimezone() takes this machine's local time zone).

@function_pod(output_keys="ended")
def end(started: datetime) -> datetime:
    # Say which zone the wall time is in; the result is an instant.
    return started.replace(tzinfo=timezone.utc) + timedelta(minutes=30)

ended = end.pod(sessions).as_table()
print(ended.schema.field("ended").type)
# timestamp[us, tz=UTC]
print(sorted(value.isoformat() for value in ended.column("ended").to_pylist()))
# ['2023-11-14T22:43:20+00:00', '2023-11-14T23:43:20+00:00']
```

There is no way yet to declare an output without a time zone or with nanoseconds
(ITL-1325). A `date` output is stored as `date32`. A time of day (`datetime.time`) has no
type yet: a column of `time64` reads as `Any`, and an output annotated `-> time` is refused.

## `PipelineJob` -- database-backed, cached execution

Applying a pod directly, as above, computes in memory and keeps nothing. To store results and
reuse them on later runs, record the same calls inside a `PipelineJob` that has a database
(`store`):

```python
from orcapod import PipelineJob, function_pod
from orcapod.databases import InMemoryArrowDatabase
from orcapod.sources import DictSource

calls = []

@function_pod(output_keys="bmi")
def compute_bmi(weight: float, height: float) -> float:
    calls.append(weight)  # only here to show when the function really runs
    return weight / (height ** 2)

mice = [
    {"subject_id": "mouse_01", "weight": 25.3, "height": 0.12},
    {"subject_id": "mouse_02", "weight": 22.1, "height": 0.10},
]

db = InMemoryArrowDatabase()

job = PipelineJob(name="bmi_demo", database=db)
with job:
    source = DictSource(data=mice, tag_columns=["subject_id"], tag_only_columns=True, source_id="mice")
    compute_bmi.pod(source, label="bmi")

job.run()

print(job.bmi.as_table().to_pandas())
#   subject_id          bmi
# 0   mouse_01  1756.944444
# 1   mouse_02  2210.000000
print("function calls:", len(calls))
# function calls: 2
```

Inside the `with` block nothing is computed; the job only records which pods are applied to
which streams. `job.run()` executes the recorded graph and writes every result to the
database. Each recorded step becomes a node, available afterwards by its label, such as `job.bmi`
(pass `label=` when you apply the pod, otherwise the function's name is used; a source is
listed under its `source_id`). A node is a
stream, so `as_table()`, `iter_data()` and `output_schema()` all work on it.
Existing job members take precedence, so use `job.nodes[label]` for exact lookup of colliding
or non-identifier labels (for example, `job.nodes["run"]` retrieves the node labeled `run`
because `job.run` is the method).

A job node shows the current run. `node.as_source()` reads the most recent readable
stored result for each input lineage. After `job.run()`, a function node returns exactly the rows
of that run's inputs, on either orchestrator. The database may hold more under the same
node: results of an earlier run over other rows of the source stay stored and are reused
when those rows come back, but they are not rows of this run. Before a run in this process
(a job built over a database that already holds results, or a loaded job) every node is empty:
`as_table()`, `iter_data()`, `head()` and the preview show no rows, and the preview says the
node has not run and points to `run()` and to `as_source()`. A run fills it, also when every
result is read from the database and nothing is computed. A run that raised defines no rows,
and so does `clear_cache()`; a node whose input changed since its run (an upstream node ran
again, or a source was bound again) is stale and empty until it runs again. The stored view,
`node.as_source()`, works whether or not the node ran in this process. It includes
other inputs from earlier runs and selects the most recent readable record per lineage.
Use `get_all_records()` to inspect all versions stored under the node's key.

`InMemoryArrowDatabase` lasts only as long as the Python process. Use
`DeltaTableDatabase("some/directory")` from `orcapod.databases` to keep results on disk
between sessions.

### Re-runs compute only what is new

Build the same job again over the same database, this time with one more row. Only the new
row is computed; the other two results come from the database:

```python
mice.append({"subject_id": "mouse_03", "weight": 27.8, "height": 0.11})

job = PipelineJob(name="bmi_demo", database=db)
with job:
    source = DictSource(data=mice, tag_columns=["subject_id"], tag_only_columns=True, source_id="mice")
    compute_bmi.pod(source, label="bmi")

job.run()

print(job.bmi.as_table().to_pandas())
#   subject_id          bmi
# 0   mouse_01  1756.944444
# 1   mouse_02  2210.000000
# 2   mouse_03  2297.520661
print("function calls:", len(calls))
# function calls: 3
```

!!! warning "Editing a function does not invalidate its cached results"
    Stored results are looked up by the function's **name**, its **output schema** and its
    **major version** -- not by its source code. If you change the body of `compute_bmi` and
    run again, rows that were already computed are returned from the database with their old
    values. To force recomputation after changing what a function does, bump the major
    version, e.g. `@function_pod(output_keys="bmi", version="v1.0")` (the default is
    `"v0.0"`; a minor bump such as `"v0.1"` is not enough), or rename the function.
    The same holds when an output name now receives another value because you reordered
    `output_keys` among outputs of the same type without reordering the returned values
    (or the reverse): the output schema is a set of named, typed outputs, so its identity
    does not change, and only a major version bump makes the function compute the new
    values. Reordering both together changes nothing (see *Change detection* in
    [Identity & Hashing](identity.md#change-detection)).

!!! note "When the database cannot be read"
    A table that does not exist yet reads as empty, and its rows are computed. In a
    `DeltaTableDatabase`, a table that exists but cannot be read (for example, a data file was
    deleted or damaged) is never treated as empty: the run stops with
    `orcapod.errors.OrcapodDatabaseReadError`, which names the
    table, the node and row being processed when they are known, and the underlying error,
    whatever the orchestrator's `error_policy`. Its stored rows are not recomputed and the
    table is not overwritten, so you can repair the table or restore the file and run again.
    A write that fails because the stored table cannot be read raises `OrcapodDatabaseReadError` too,
    not `OrcapodDatabaseWriteError` (see *When the database cannot be written* below).

    In a `DeltaTableDatabase`, rows whose column types differ from the stored table's, as
    Delta stores them (`float64` values for a column stored as `int64`, say), are refused with
    `InputValidationError`, which names the table, the column and both types, and nothing is
    written to that table. They are not converted to the stored type. `string` and
    `large_string`, and the other large and non-large layouts of one type, count as the same
    type. A column of a type Delta Lake has no equivalent for (an unsigned integer, a
    timestamp in seconds, milliseconds or nanoseconds or with a zone other than UTC, `date64`,
    `time`, `duration`, at any depth) is written in a form Delta has, with its Arrow type
    recorded in the table, and every read gives it back with that type and its exact values.
    New columns and new struct fields pass this
    check; whether they are added follows
    the database's `allow_schema_evolution` setting. In a job run, a refused append fails the
    run as a `OrcapodDatabaseWriteError` whose cause is the `InputValidationError`.

    When you use the database directly, both errors reach you as themselves, also from
    `flush()` and from `add_records(..., flush=True)`. When several pending tables fail in one flush, the
    `OrcapodDatabaseReadError` (or else the first `InputValidationError`) is raised, and each other
    failure is attached to it as a note and logged. Failed rows stay queued, so a later
    flush tries them again. A flush that fails for any other reason raises `RuntimeError`,
    with the first failure as its cause.

### Running asynchronously, in a script or a notebook

`job.run()` uses the `SyncPipelineOrchestrator`, which runs one node after another. The
`AsyncPipelineOrchestrator` runs every node at once, passing rows between them as they are
ready, and runs your function on several rows concurrently. Choose it with the
`orchestrator` argument. The line is the same in a script and in a Jupyter notebook:

```python
from orcapod.pipeline import AsyncPipelineOrchestrator

job = PipelineJob(name="bmi_async", database=InMemoryArrowDatabase())
with job:
    source = DictSource(data=mice, tag_columns=["subject_id"], tag_only_columns=True, source_id="mice")
    compute_bmi.pod(source, label="bmi")

job.run(orchestrator=AsyncPipelineOrchestrator())

# The async run stores rows as they finish: sort them to print in a fixed order.
print(job.bmi.as_table().sort_by("subject_id").to_pandas())
#   subject_id          bmi
# 0   mouse_01  1756.944444
# 1   mouse_02  2210.000000
# 2   mouse_03  2297.520661
```

Both orchestrators store the same rows, with the same record ids and hashes.

A notebook kernel already runs an event loop. There, `job.run(...)` runs the job on a
separate thread and waits for it, so the cell blocks until the run ends, as it does with the
sync orchestrator. The interrupt button cancels the run: rows already stored stay stored, and
the next run computes only the rest. A function that is in the middle of a row cannot be
interrupted, so the cell waits until it returns. If it does not return (a function that
loops forever, say), press the interrupt button again: the cell stops waiting at once, with a
warning that the function in that node has not returned yet. The run is already cancelled,
so nothing more is written to the database when the function does return. To stop the function
itself, restart the kernel.

An `async def` function must not block (with `time.sleep`, a busy loop or another blocking
call). It runs on the event loop's own thread, so while it blocks, the cancellation cannot
run. In that case the warning says so: rows already in progress may still be stored when
the function returns, before the run stops.

In async code, await the run instead, so the event loop stays free while it runs:
`await job.run_async()` (the async orchestrator is its default). This also works at the top
level of a notebook cell. In a script, start async code with `asyncio.run`:

```python
import asyncio

job = PipelineJob(name="bmi_awaited", database=InMemoryArrowDatabase())
with job:
    source = DictSource(data=mice, tag_columns=["subject_id"], tag_only_columns=True, source_id="mice")
    compute_bmi.pod(source, label="bmi")


async def main():
    await job.run_async()


asyncio.run(main())
print(job.bmi.as_table().num_rows)
# 3
```

### Limiting in-flight calls

An async function pod's default limit is the usable CPU count, up to 16 in-flight
calls and with a minimum of one. Different pods can run concurrently. Choose a smaller
limit when each call holds substantial memory or talks to a service with a concurrency
limit.

Orcapod counts CPUs the same way as CPython's default thread pool. It uses
`os.process_cpu_count()` when available (Python 3.13 and later) and `os.cpu_count()`
otherwise. If that function returns no count, the limit is one. `PipelineConfig()`
computes the default when constructed. Async jobs create that default config when the
pod runs.

```python
from orcapod.core.function_pod import FunctionPod
from orcapod.types import PodConfig

limited_bmi = FunctionPod.from_fn(
    compute_bmi, output_keys="bmi", pod_config=PodConfig(max_concurrency=4)
)
```

Apply `limited_bmi(source, label="bmi")` when recording a job. Set
`PodConfig(max_concurrency=None)` to allow unlimited dispatch or use `1` to process
one row at a time. If calls to a pod wait for each other, choose a limit that lets
all calls in the group start.

When calling `FunctionPod.async_execute` directly, you can also supply a `PipelineConfig`.
The two settings resolve as follows.

| `PodConfig.max_concurrency` | `PipelineConfig.default_max_concurrency` | Effective limit |
| --- | --- | --- |
| Omitted or `"inherit"` | Omitted | Usable CPU count, clamped to 1–16 |
| Omitted or `"inherit"` | Positive integer | Pipeline limit |
| Omitted or `"inherit"` | `None` | Unlimited |
| Positive integer | Any | Pod limit |
| `None` | Any | Unlimited |

Local coroutine functions run on the event loop. Local synchronous functions in an
async job use the event loop's thread pool. CPython's default pool has up to
`min(32, (cpu_count or 1) + 4)` workers. For Python 3.11 and 3.12 this uses
`os.cpu_count()`, and for Python 3.13 and later it uses `os.process_cpu_count()`.
For example, a reported count of 18 yields 22 default workers and a per-pod limit of 16.
If fewer workers are available than the pod's limit, the pool runs fewer calls and queues
the rest. The pool is shared across pods on the loop.

### Reading the run summary

`job.run()` (and `await job.run_async()`) returns a `RunSummary`: for each function node, how
many rows were computed, how many were read from the database, and how many failed. At the end
of a notebook cell it is shown as a table; `print` shows the same as text. The job keeps it as
`job.last_run`. The results themselves are read from `job.nodes`, as above.

The computed and from-store counts describe the work each node actually did in that run.
In an async run, equal inputs arriving during a call wait for it to finish. After a
successful call, each waiting row looks up the input in the result store, as it would
in a sync run. If the lookup misses or the call fails or is cancelled, the row makes
its own attempt. Scheduling can change which result a lookup finds when several
callers write to a shared result table.

Running the same job again computes nothing new, and the summary says so:

```python
job = PipelineJob(name="bmi_demo", database=db)
with job:
    source = DictSource(data=mice, tag_columns=["subject_id"], tag_only_columns=True, source_id="mice")
    compute_bmi.pod(source, label="bmi")

summary = job.run()
print(summary)
# Run of job 'bmi_demo': all rows succeeded.
#   bmi: 3 rows: 0 computed, 3 from store, 0 failed
```

When a function raises for a row, the run skips that row and goes on with the others (the
default `error_policy="continue"`). At the end it issues one `RowFailuresWarning` (from
`orcapod.errors`) naming each node with failed rows, and the summary shows the first error.
A run with no failed rows issues no warning:

```python
@function_pod(output_keys="bmi")
def careless_bmi(weight: float, height: float) -> float:
    return weight / heigth ** 2  # a typo: heigth


job = PipelineJob(name="bmi_typo", database=InMemoryArrowDatabase())
with job:
    source = DictSource(data=mice, tag_columns=["subject_id"], tag_only_columns=True, source_id="mice")
    careless_bmi.pod(source, label="bmi")

summary = job.run()
# RowFailuresWarning: 3 of 3 rows failed in node 'bmi' (first error: NameError: name 'heigth' is not defined). Full traceback: job.last_run.print_traceback("bmi").
print(summary)
# Run of job 'bmi_typo': 3 rows failed.
#   bmi: 3 rows: 0 computed, 0 from store, 3 failed
#     first error: NameError: name 'heigth' is not defined
#     Full traceback: job.last_run.print_traceback("bmi")
```

`job.last_run.print_traceback("bmi")` prints the full traceback of the node's first failed
row, ending in the line of your function that raised. Fix the function and run the job
again: the rows that succeeded before are read from the database, and only the failed ones
are computed. To stop a run at the first failed row instead, see "Stopping at the first
failed row" below.

The counts are also available one by one, for example in a test:

```python
node = summary.nodes["bmi"]
print(node.computed, node.reused, node.failed, type(node.first_error).__name__)
# 0 0 3 NameError
print(summary.ok, summary.failed_rows)
# False 3
```

### Loading without computing: `run(load_only=True)`

A job node shows the rows of its current run, so a job built over a database that already holds
its results is empty until it runs. A run that finds every result stored computes nothing,
but it does compute the results that are missing. `job.run(load_only=True)` fills the nodes
with what is already stored for this run's inputs and never computes: sources are read,
operators run on the rows that reach them, each function node takes the stored results of
its inputs and skips the inputs that have none, no side effect is delivered and nothing is
written to the database. The summary counts what each node loaded and skipped:

```python
more_mice = mice + [{"subject_id": "mouse_04", "weight": 30.0, "height": 0.12}]

load_job = PipelineJob(name="bmi_demo", database=db)
with load_job:
    source = DictSource(data=more_mice, tag_columns=["subject_id"], tag_only_columns=True, source_id="mice")
    compute_bmi.pod(source, label="bmi")

print(load_job.bmi.as_table().num_rows)  # not run in this process: empty
# 0
calls.clear()
summary = load_job.run(load_only=True)
print(summary)
# Load-only run of job 'bmi_demo': 1 row without a stored result skipped.
#   bmi: 4 rows: 3 loaded, 1 not stored (skipped)
print(load_job.bmi.as_table().num_rows, "rows; function calls:", len(calls))
# 3 rows; function calls: 0
```

`summary.nodes["bmi"].not_stored` is the number of skipped inputs, and
`summary.nodes[label].inputs_incomplete` names the function nodes above a node that skipped
inputs. A function node passes on only the rows it loaded, so the rows below it are
incomplete: a group formed after it may lack members, and the result stored for a smaller
group by an earlier run may then be loaded for it. `run_async(load_only=True)` does the same
on the asynchronous orchestrator.

A load-only run reads only job nodes, sources and streams that neither compute nor deliver.
A pod's stream built outside the job (a function pod's, which computes when it is read, or a
side-effect pod's, which delivers) is refused with a `ValueError` before anything is read,
whether a node of the job reads it, a source slot is bound to it or an operator's stream
outside the job reads it. Build the pod inside the job, so its node loads its stored results,
or run without `load_only`. (Refusing is the consistent choice for now; ITL-1130 re-evaluates
it.)

### Running again: what a run runs

`job.run()`, `await job.run_async()` and `job.bmi.run()` decide what to run from
each node's state (developer, November 13 and 14, 2026). `node.run()` runs that node
together with the job nodes it depends on and returns a view of its rows; `job.run()` does
the same for every node of the job.

| State of a node | What it shows | A run | A load-only run |
|---|---|---|---|
| Not run in this process (a fresh or loaded job), cleared, or stale | nothing: `head()` says "not run" (`not_computed`) | runs it | loads it |
| Filled by a load-only run | the rows it loaded: status `loaded_only`, "N loaded, M inputs without a stored result" | runs it, computing what it skipped | holds it |
| Filled by a run | that run's rows (`rows`) | holds it | holds it |

A node that is held is not run: its rows feed the nodes after it, and nothing is computed,
read from the database, written or delivered for it. So running an unchanged job again does
nothing, also on the asynchronous orchestrator, and the summary says so per node:
"rowwise: 6 rows: held from the previous run" (`summary.nodes["rowwise"].held`). A load-only
run's rows are never held by a full run, nor are the rows of any node below them. A source
is read only when a node that runs reads it.

A node whose last run left failed rows (with the default `error_policy="continue"`) is not
held either: the next run computes only the failed rows and reads the rest from the database,
so running the job again after fixing a transient failure retries exactly those rows.

A node is stale, and runs, when:

- it has not run in this process, its last run raised, or the commit at the end of its run
  failed;
- `clear_cache()` was called on it, or on any job node above it;
- a job node above it ran again;
- its source was bound again (`job.bind(sources=...)`), or the bound source's own modified
  time moved (a `CachedSource` that read new rows, a `PollingSource` that found new rows;
  `PollingSource` is provisional, see [Provisional sources](sources.md#provisional-sources)).

Staleness comes from modified times only, so every run first asks each source feeding it,
once, whether its data changed (`check_for_new_data()`, ITL-1102): `job.run()`,
`run_async()` and a job node's `run()`, a load-only run too. A source that finds new data
takes it in and moves its modified time, and the nodes below it run; one that finds nothing
moves nothing, and a current job stays current. What each kind of source checks is in
[Sources](sources.md#what-a-source-does-at-a-run). A check that raises does not fail the
run: a `SourceCheckFailedWarning` names the source and the error, the run proceeds with the
data the source already holds, and the summary lists the source in `unchecked_sources` (a
node's `run()` that runs nothing makes no summary and keeps its `last_run`: the warning is
the report; a run that has to read a `PollingSource` whose check failed polls it again, and
a failing poll raises, ITL-1139). `head()` and the preview never check.

A source that cannot see its data change (an in-memory source: a `DictSource` copies the
list it is given) is not re-read: build a new source object and bind it
(`job.bind(sources=...)`); every node that reads it becomes stale and runs, while clearing
the nodes below would only read the same data again. To deliver a side effect again (with
`track_completion=False`), call `clear_cache()` on its node first.

`node.last_run` holds the counts of a `node.run()`, as `job.last_run` does for `job.run()`,
and a run's writes are committed when it ends; when everything is held there is nothing to
commit. If that commit fails, the nodes the run ran are cleared (they read as not run); the
nodes it held keep their rows. A held node fires no observer hook and cannot fail, so the
orchestrator's `error_policy` has nothing to apply to it.

### Stopping at the first failed row

Pass an orchestrator with `error_policy="fail_fast"` to stop the run at the first row whose
function raises. The run raises that row's own exception, on either orchestrator: the same
type and message, never an exception group. Nothing is skipped silently, no
`RowFailuresWarning` is issued and no summary is returned (`job.last_run` keeps the previous
run's).

```python
from orcapod.pipeline import AsyncPipelineOrchestrator, SyncPipelineOrchestrator

for orchestrator in (SyncPipelineOrchestrator, AsyncPipelineOrchestrator):
    job = PipelineJob(name="bmi_typo_fast", database=InMemoryArrowDatabase())
    with job:
        source = DictSource(data=mice, tag_columns=["subject_id"], tag_only_columns=True, source_id="mice")
        careless_bmi.pod(source, label="bmi")
    try:
        job.run(orchestrator=orchestrator(error_policy="fail_fast"))
    except NameError as error:
        print(type(error).__name__, error)
# NameError name 'heigth' is not defined
# NameError name 'heigth' is not defined
```

The synchronous orchestrator computes one row at a time, so it raises the first failing row
in input order, and the rows before it are computed and stored; the nodes after it never
start. The asynchronous orchestrator computes rows concurrently (up to the pod's
`max_concurrency`) and nodes run side by side: it raises the first row *to fail*, which is the
first in input order only with `max_concurrency=1`, cancels every row and node still running,
and closes their channels before it raises. A function already running in a worker thread
cannot be interrupted: its result is discarded, never stored, and `job.run()` returns once it
has finished. When rows of several nodes fail before the run stops, one error is raised and
the others are noted on it (`error.__notes__`): a database error first (see "When the database
cannot be written" below), then a `TypeIdentityError`, and otherwise the error of the node
that comes first in the pipeline. A node cancelled by the failure commits the results it
wrote before it stops. A run that raised defines no rows: afterwards every node the run ran,
the failing node and every node the run cancelled included, reads as a node that has not
run (empty; its stored rows are read with `as_source()`), and the next run runs it again.

What is stored after such a run:

After a fail_fast raise, every stored row is a correct, complete result of its own input
row, written in the ITL-878 commit order (results before pipeline records; writes that
succeeded are flushed before the raise). The failing row is never stored. Other rows of the
failing node, before or after it in input order, rows that downstream nodes computed from its
successful rows, and rows of other branches may be stored; the set stored is not specified
beyond that. When the cancellation falls between a row's result write and its pipeline-record
write, the result is stored without its record: a re-run reuses it without calling the
function, as after a crash.

A side-effect pod does not follow `error_policy`: its own `on_error` decides. With
`on_error="raise"` (the default) the run raises the delivery's own exception, on either
orchestrator; with `on_error="log"` the failure is logged at WARNING and the run goes on.

### When results are committed

Inside `job.run()`, each function node commits its results and pipeline records to the
store in batches: every `commit_every_rows` rows (default 100), when the node finishes,
before a failed run raises, and when the job ends. Committing in batches keeps a run's time
linear in its rows; on a `DeltaTableDatabase` each commit is one Delta version per table, so
a 1,000-row node writes 10 pipeline table versions instead of 1,000.
In an async run, the result store can group writes differently depending on which calls
have finished when a pipeline batch is ready to commit.

```python
job.run(commit_every_rows=500)  # fewer, larger commits
```

`commit_every_rows=1` commits after every row. A node or a cached pod used on its own,
outside `job.run()`, also commits after every row. On a `DeltaTableDatabase`,
`commit_every_rows` must be smaller than the database's `batch_size` (default 1000):
the database commits every pending table by itself once one table holds that many pending
rows, which would not keep the order described below, so `job.run()` refuses a larger value
with `ValueError`. Create the database with a larger `batch_size` to commit less often. For the same reason, `job.run()` first commits
whatever such a database already holds pending (writes made without a flush, or the batches of a
run that failed); if that fails, the run stops before computing anything.

**Memory.** A `DeltaTableDatabase` keeps the committed rows of every table it looks rows up
in (each function node's result and pipeline-record tables) in memory for as long as the
store object lives, so that a lookup never re-reads the table. These copies are held
together, so plan memory for all of them at once: for a function returning one `int`, about
1.6 KB per stored row per function node (result and pipeline-record tables together), more
for larger outputs. Before, each lookup read one whole table and released it. To release
the copies, use a new store object, for example one per job.

**What a hard crash loses.** If the process dies without raising (power loss, `kill -9`,
the machine restarts), a durable store such as `DeltaTableDatabase` keeps every batch
committed before the crash; at most the rows the running node processed since its last
commit are lost, and nothing stored is damaged. Run the job again: it computes only the rows
whose results were not committed. A node commits its results before their pipeline records,
so a crash between those two commits leaves results stored without pipeline records. Reading
the node (`as_table()`, `get_all_records()`) does not show those rows until the next run,
which finds their results in the database, computes nothing for them and writes their pipeline
records.

**Reads see the version this process loaded.** A `DeltaTableDatabase` keeps the committed
rows of each table it has read in memory and answers lookups from them, extending them with
its own commits. Rows another process commits to the same table are not seen by a database
object that has already loaded the table until its own next commit to that table reloads it;
a new `DeltaTableDatabase` object reads them at once. This was already the case before
batching; only the re-reading per lookup is gone.

**Several writers.** Two jobs, or two processes, may write to the same
`DeltaTableDatabase` directory at once. Each record id is stored once. A commit to an
existing table is a Delta MERGE that inserts only the ids the table does not hold, and it
fails when another writer added rows after the table was loaded. The database then loads
the table again and retries, so the later writer finds the id stored and leaves it. That
MERGE reads the stored rows, so a commit takes longer as the table grows, and longer still
when the rows hold large values (arrays, images). Commit in batches (the default
`commit_every_rows=100` is fine). Avoid `commit_every_rows=1`, or a node run on its own,
against large tables.

[Pipelines and Jobs](pipeline-job.md) covers jobs in full: nodes, databases, pipeline
blueprints, and saving and loading.

A node from a job that has run also provides:

- **`get_all_records()`** -- every record this step of the job has stored, as a PyArrow
  Table, including rows computed by earlier runs of the same job over the same source with
  other inputs. It is not an export of everything the function ever computed: results the
  function produced in a job with a different name, or from a source with a different
  `source_id`, are not included
- **`as_source()`** -- a `DerivedSource` backed by those stored records, usable as the input
  of another pipeline (not yet as a source of a new `PipelineJob` when the node is
  downstream of a join; see [`DerivedSource`](sources.md#derivedsource))

An operator node (a `Join`, `Batch`, column selection and so on, applied inside the job) is
read the same way: after `job.run()` its `as_table()` and `iter_data()` return the rows it
produced in the latest run, on both the synchronous and the asynchronous orchestrator. It
keeps that output in memory and, with the default `cache_mode=OFF`, stores nothing. Its
`get_all_records()` returns `None` when no matching records exist; records from an earlier
LOG run remain readable after switching to OFF. Calling `clear_cache()` on it discards the
output, and it then reads as a zero-row table, as before the first run, until the job runs again.
An operator node attached in `CacheMode.REPLAY` does not compute: its run replays the rows
stored under its key by `CacheMode.LOG` runs, every logged run of that key, not only the
latest; before its run it shows nothing, like every node (a narrower replay is ITL-1098).
An operator node that caches (`CacheMode.LOG` or `CacheMode.REPLAY`) cannot read a restricted
source (one restricted with `where` or `limit=`; see
[Restricting a source versus filtering in the pipeline](sources.md#restricting-a-source-versus-filtering-in-the-pipeline)):
its cache is kept under the node's identity, which a restriction is not part of, so it is
refused with `ValueError` before anything is read or written, and no log is ever written from
a restricted read. `CacheMode.OFF` is not concerned.

### When the database cannot be written

A failed write to the database always fails the run. If a node's results or records cannot be
stored -- the disk is full, the connection drops, or the database cannot hold one of the
output types -- `job.run()` raises `OrcapodDatabaseWriteError` (from `orcapod.errors`) at the first
failed write, on both the synchronous and the asynchronous orchestrator. A row's write that
fails names the node, the row being stored and the table, and the database's own exception
is chained as its cause. When committing pending writes fails, the error has `flush=True`
and names the node and the database instead of a row and table: a commit holds a batch of rows
(see *When results are committed*), and every view of a database shares its pending writes, so
the write that failed may belong to any row of the batch or another table. A run that
returns normally has stored every result that could be turned into a record; a result
rejected before that is a row failure (see below).

With batched commits, a database failure that only committing reveals (an unreadable table, a
full disk) surfaces at the node's next commit point, not at the row that caused it: the rows
the node computed since its last commit are not stored and are computed again on the next
run. `job.run(commit_every_rows=1)` commits after every row, so such a failure surfaces at
its row, at the cost of one commit per row.

This holds whatever `error_policy` the orchestrator was given. `error_policy="continue"` (the
default) skips rows whose *function* raised and keeps going; it never skips a row because it
could not be stored.

`OrcapodDatabaseWriteError` and `OrcapodDatabaseReadError` both derive from `orcapod.errors.OrcapodDatabaseError`, so
`except OrcapodDatabaseError` handles either. The error you get is always one plain database error, never
an exception group and never another exception raised in its place. A post-run hook or
observer callback that fails while the database error is on its way out is logged and recorded
as a note on the error (`err.__notes__`). When several nodes fail at once on the asynchronous
orchestrator, read and write failures alike, you get the database error of the node that comes
first in the pipeline, the one the synchronous orchestrator would have stopped at; the other
failures are logged and noted on it. A node whose failure the asynchronous orchestrator
cancelled before it happened is not reported.

After the failure, rows stored before it are kept: every batch committed before the failure
stays, and `job.run()` tries once more to commit the writes still pending before it
re-raises (a failed commit's batch stays pending, so this is its one retry; if it fails
again, that is noted on the error), and nothing already stored is rewritten. Once the cause is
fixed, run the job again: stored function results are not recomputed, only the missing ones
are. An operator with `cache_mode=LOG` recomputes its output on every run, as it always does.
A side effect is different: if its delivery completed but the write to its invocation log
failed, there is no record that it completed, and `track_completion` delivers it again on the
re-run. Before re-running, check which side effects already completed, or make the side
effect safe to repeat.

A value your function returned for one row that cannot be turned into a record at all is a
different case: a naive `datetime`, a `str` from a function declared to return `int`, or an
`int` where a dataclass is declared. Such a value is rejected while the row's record is being
prepared, before anything is written, and it is a *row failure*: it is handled exactly like a
function that raised on that row. The observer gets `on_data_crash`, the failure is logged,
and `error_policy` decides -- `"continue"` skips the row, `"fail_fast"` raises the error
the conversion raised. It is not a `OrcapodDatabaseWriteError`, because the database is healthy and every
re-run would fail at the same row. Both orchestrators handle these rows the same way.

This is the contract for now. An opt-in mode that tolerates database failures may be added
later.

### Functions that take the invocation context

!!! warning "Provisional"
    In 0.4.0, function pods that take the invocation context (`ctx_arg`) are provisional.
    Their identity, when they are called, and where their results are stored may change
    in a later version. Stored tables at the pod and downstream may move, and a side
    effect may be repeated once after an upgrade.

Set `ctx_arg` to the parameter that receives the invocation context. The parameter
is supplied by Orcapod and needs no input column.

```python
from orcapod import InvocationContext, function_pod

reports = []

@function_pod(output_keys="rounded_weight", ctx_arg="ctx")
def report_weight(weight: float, ctx: InvocationContext) -> int:
    rounded = round(weight)
    reports.append((ctx.invocation_hash, rounded))  # stands for sending a report
    return rounded
```

See [Sharing function results between jobs](pipeline-job.md#sharing-function-results-between-jobs) for when a job
calls the function.

### Side effects in a job: delivered by a run, never by a read

!!! warning "Provisional"
    In 0.4.0, `SideEffectPod` and its decorators are provisional: the pod's identity,
    when it delivers, and the layout of its delivery log may change in a later version.
    Stored tables at the pod and downstream may move, and a delivery may be repeated once
    after an upgrade.

A `SideEffectPod` (or `side_effect_pod`, `sink_pod`, `tap_pod`) calls its function for every
row for what the call does outside Orcapod (send an email, write a file) and passes the row
on unchanged. In a job, side effects are delivered only by running: `job.run()`, or
`run()` on the side-effect node. Reading the node never delivers (ITL-1091): `as_table()`,
`iter_data()`, the dataframe methods, `flow()`, `head()`, the notebook preview, and a node
downstream reading its input all return the rows the node's last run passed on, which the
node holds in memory:

```python
from orcapod.side_effects import SideEffectPod, SideEffectPodConfig

sent = []

def notify(ctx, weight: float, height: float) -> None:
    sent.append(weight)  # stands for sending a message

notify_job = PipelineJob(name="notify_demo", database=InMemoryArrowDatabase())
with notify_job:
    mice_source = DictSource(data=mice, tag_columns=["subject_id"], tag_only_columns=True, source_id="mice")
    SideEffectPod(notify)(mice_source, label="notify")

notify_job.run()
node = notify_job.notify
print(node.as_table().num_rows, len(list(node.iter_data())), len(sent))
# 3 3 3
node.run()  # holds a current run: runs nothing and delivers nothing
print(len(sent))
# 3
```

- With `track_completion=True` (the default), a run delivers only the rows whose delivery the
  node's invocation log does not record. With `track_completion=False`, a run delivers every
  row. A node that holds a current run is not run again, so a second `job.run()` or
  `node.run()` delivers nothing; call `clear_cache()` on the node first to deliver again.
  Reads never deliver.
- The rows a read returns are those the last run in this process passed on: under
  `on_error="log"`, a row whose delivery failed is left out with `drop_on_failure=True`
  (the default) and kept with `drop_on_failure=False`, as for the nodes downstream.
- Before any run in this process (a new job over a database that already records deliveries),
  after a run that raised, or once a node upstream has changed since the run, a read returns
  no rows and `head()` says that `run()` delivers. Run the job to get the rows.
- Outside a job, the stream a side-effect pod returns keeps nothing, so every consuming read
  of it (`iter_data()`, `as_table()`, the dataframe methods, `flow()`, `run()`) delivers every
  side effect again; its `head()` and notebook preview deliver nothing and show no rows. See
  [Streams](streams.md#computing-a-stream-outside-a-job-run).

### Saving and loading a job

`job.save(path)` writes the job to a JSON file: the graph, the database's location and how each
source was configured. `PipelineJob.load(path)` reads it back, for example in a later Python
session, so that you can read the results the job stored. The file also records
`orcapod_version`, the Orcapod release that wrote it (the same text as `orcapod.__version__`;
a development checkout gives a development version). It is informational: loading never
depends on it. The file format version is `0.4.0`, and a load reads only that version: a
file saved by an earlier release (format `0.1.0` to `0.3.0`) is refused, with a message
saying so. Rebuild the pipeline from code and save it again; taking older files to the
current format is the work of a separate migration tool, not of `load`.

For example:

```python
import tempfile
from pathlib import Path

from orcapod.databases import DeltaTableDatabase

workdir = Path(tempfile.mkdtemp())  # any directory you keep

job = PipelineJob(name="bmi_demo", database=DeltaTableDatabase(workdir / "store"))
with job:
    source = DictSource(data=mice, tag_columns=["subject_id"], tag_only_columns=True, source_id="mice")
    compute_bmi.pod(source, label="bmi")

job.run()
job.save(workdir / "bmi_job.json")

loaded = PipelineJob.load(workdir / "bmi_job.json")  # its nodes are empty until it runs
print(loaded.bmi.as_table().num_rows)  # not run in this process: empty
# 0
print(loaded.bmi.as_source().as_table().sort_by("subject_id").to_pandas())
#   subject_id          bmi
# 0   mouse_01  1756.944444
# 1   mouse_02  2210.000000
# 2   mouse_03  2297.520661
```

The nodes of a loaded job start empty. Each node's stored view, `node.as_source()`,
reads what the database holds. A full load imports each function using its saved Python
callable reference and rebuilds its pod with the saved logical name. A file without
that reference loads the function read-only. `loaded.run()`, `loaded.run_async()`, and
`node.run()` reuse stored
results and compute missing results where the code is available. A function that cannot be
restored issues a `FunctionRestorationWarning` and loads read-only. A full run raises when
that node has an input with no stored result. If the inputs only become known after other
nodes run, upstream nodes may already have stored results when the error is raised.

A blueprint loaded with `Pipeline.load()` can be converted with
`PipelineJob.from_pipeline()` when its function pods are available. If conversion finds
an unavailable function, it names the function in the error. Use `PipelineJob.load()`
with the saved job file to keep that node read-only and reuse its stored results.

`loaded.run(load_only=True)` fills its nodes from the database (see
*Loading without computing* above): the sources are read (an in-memory source must be bound
first, since its data is not saved), the rebuilt operators run, and each function node takes
the results stored for those inputs. Nodes below a source that is not available stay empty.
`node.run(load_only=True)` does the same for one node and what it depends on.

```python
loaded.bind(sources={"mice": DictSource(data=mice, tag_columns=["subject_id"], tag_only_columns=True, source_id="mice")})
summary = loaded.run(load_only=True)
print(loaded.bmi.as_table().num_rows, summary.nodes["bmi"].not_stored)
# 3 0
```

**Known limitation (ITL-2076).** Loading uses the saved version, output keys, and explicit
schema overrides with the installed function body and remaining annotations. If the
function changed since saving, its rebuilt identity can differ from both declarations,
and a cache miss runs the installed code. Keep published functions stable to reproduce
their behavior.

The database is the source of truth: a loaded job's stored views show what the database holds for
it. The job file names each run's rows by the content hash the run stored them under, so a
loaded node's stored view reads exactly what the same node built from your code would read
from that database, and no rows under that key is an empty result, not an error.

- A function node's `as_source()` and `get_all_records()` read the saved run when the
  job first loads. Each restored node that completes a full run then reads under
  its latest committed key, including after `clear_cache()`. Saving after a direct
  node run preserves the storage keys of untouched branches. Rows come in the
  order the database returns them; sort them if order matters. `as_source()` selects
  the most recent readable version per lineage. The node's in-memory views
  (`as_table()`, `iter_data()`, `head()`) start empty.
- Operators (a join, a filter) store outputs only when caching is enabled, under `odb_v3`.
  The saved file does not record an operator's cache mode (follow-up ITL-977), so attach a
  loaded operator node in `CacheMode.REPLAY` to read the rows its run stored:
  `loaded.joined.attach_databases(pipeline_database=store.at("<job name>"),
  cache_mode=CacheMode.REPLAY)`, then read its stored view, `as_source()`, which reads
  exactly as the same node built from your code would; when the database holds no rows under
  the node's key (no table, or none of its rows), the answer is an empty result, as for that
  node. During execution, REPLAY looks up the cache with the current inputs' content
  hash, and LOG writes under that same key. A loaded operator's in-memory view starts empty.
- A side-effect node is restored read-only, in its place in the graph, with its label,
  pipeline hash (which names its invocation log), output schema and the content hash the saved
  job's node had (a file saved before that hash was recorded gives the blueprint's), so the
  nodes below it keep their own identity. The file holds neither the
  side-effect function nor the pod's configuration (`on_error`, `track_completion`,
  `drop_on_failure`, `max_concurrency`), so a loaded side-effect node never delivers and never
  writes its invocation log. A load-only run passes its input rows on to the nodes below it
  and the node holds them (status `loaded_only`), as any side-effect job node does in a
  load-only run; before that its reads return no rows. A run that is not load-only
  (`loaded.run()`, `node.run()`) raises before anything runs.
- A loaded node has the pipeline hash, content hash, table path and output schema its run
  had (a source node whose data was not saved gets its run's content hash once its source is
  bound). The file records which columns may be null (`T | None`), because the Arrow type text
  of a schema cannot say it, and the content hash of each node's run, which the stored rows
  carry. Every saved file has these records: a file without one is malformed, and loading it
  raises and names the missing record, rather than reading every column as non-null or
  guessing a run's content hash. An empty record is not a missing one: it says that no column
  may be null.
- Sources that read files, such as `CSVSource` and `DeltaTableSource`, are rebuilt from their
  paths. In-memory sources (`DictSource`, `ListSource`, `ArrowTableSource`,
  `DataFrameSource`) keep their data only in memory, so they are not saved; loading logs
  this at INFO level. This does not affect reading the other nodes. To read such a source
  node itself, bind a source to it: `loaded.bind(sources={"mice": source})`. The source must
  have the slot's tag and data columns with the same Arrow types (the slot keeps the Arrow
  types of the source it was saved from), except that a column the slot declares nullable
  may be non-null (the slot then reads it as nullable); `bind` refuses any other
  (`SourceSpecMismatchError`, an `InputValidationError`), also a difference in Arrow width
  only (`int32` against `int64`). The pipeline determines every node's schema: binding a
  source never changes a node's stored path or the schema of any node's or stored table,
  only the values. A
  joined or merged stream (one pair of system-tag columns per input), or one with no
  system-tag columns, is refused too: make the join part of the pipeline, or store the joined
  stream and bind the stored source. A pipeline built directly over a raw `ArrowTableStream`
  is refused the same way: wrap its table as a source,
  `ArrowTableSource(stream.as_table(), tag_columns=[...])`.
- The results are read from the database recorded in the file. Pass
  `PipelineJob.load(path, database=...)` if the database has moved. A connector database
  (SQLite, PostgreSQL, SpiralDB) must always be passed: without it the load raises
  `ValueError` naming the argument to pass.
- A job given a separate result database
  ([Sharing function results between jobs](pipeline-job.md#sharing-function-results-between-jobs))
  records it in the file too, and loading rebuilds it the same way; pass
  `PipelineJob.load(path, result_database=...)` if it has moved or cannot be rebuilt from
  the file. An `InMemoryArrowDatabase` holds nothing after its process ends, so it is never
  rebuilt (a new one would be empty). A connector result database must be passed at load,
  as a connector `database` must. When the file names another
  result database that is not available and none is given, the loaded job's function nodes
  get no database (a warning says what to pass): they are never pointed at the job's own
  `_result` location, which holds none of their results. `job.bind(result_database=...)`
  gives it later, and saving the loaded job before that writes the saved result database
  back as it was, so loading that file refuses it the same way.
- The job file may also hold an optional, advisory section, `run.expected_rows`: for each
  node, how many rows the database held under its run's key when the job was saved (written
  only when that is certain: after a run that finished). Reading a loaded node's stored
  view always returns what the database holds; when the database holds another number of rows,
  the read issues one `OrcapodDatabaseContentWarning` per node, naming the node, both numbers and the database:
  the database may not be the one the run wrote, or it may have changed since. Deleting the
  section from the file changes nothing but this check.

Logical types in saved schema text carry their complete identifier, written as
`extension<name;hex-metadata>`, including inside nested containers. The loader checks the
identifier against the registered type. Known types such as `Path`, `File`, UUID and arrays
keep downstream operators available; a user class must be registered in the loading process.
An unknown type is reported with its node and column, and affected operators become read-only
stubs. An incompatible identifier raises `LogicalTypeIdentifierError` instead of using a stub.
Stored data independently validates its full identifier when values are read.

Only files of format `0.4.0` load, whatever their schema types: a file of an earlier format
is refused, as described above. Rebuild the pipeline from code and save it again under this
version.

### A store written by an older version

Every row Orcapod stores names the **data context** that wrote it, in the column
`__data_context`: `std:v1:default` since v0.3. The data context is one key for the whole of
Orcapod's hashing, so rows that share it were keyed in exactly the same way (see
[The data context of a stored row](../reference/hashing.md#the-data-context-of-a-stored-row)).
A table at another layout than this build's (another last path component; see
[Data function types](../reference/data-function-types.md) for the result table path) was
written by another build. Orcapod **does not read it as results**: it does not refuse the
store, and it does not reuse those rows.

- A run on such a store computes every input again and stores the rows in its own tables.
- Reading a node (`as_table()`, `iter_data()`, `get_all_records()`) returns the rows of the
  current data context only.
- The other tables are never changed or deleted. To see which data contexts a table holds,
  use `orcapod.contexts.stored_data_contexts`.
- The hashes in a table path can differ between builds, so such tables are looked for by
  name: Orcapod lists the tables stored under the job and function name and reports, once
  per node, every table there that is not at a current layout; a table of another function
  with the same name in the same job is included. Stores of the versions before 0.4 are not
  looked for otherwise: nobody has one (ITL-1259).
- Nodes that perform side effects are the exception: side-effect pods, and function pods
  that take the invocation context (`ctx_arg`). A side effect is an external action, and
  completions stored at another layout cannot be matched with current inputs, so running the
  node would do everything a second time. Instead the node raises
  `SideEffectLogDataContextError` (from `orcapod.errors`, a `OrcapodDatabaseError`), naming the
  tables, before it does anything. Every such table under the node's function or pod name
  in the job counts. Keep using the build that wrote them. A fresh database is not a safe
  way around the error: it holds no completions, so on it the node performs every side
  effect again; use one only when a repeated delivery is acceptable. If the database cannot
  list its tables, the node warns that it could not check, and runs.

Each result row also records the full version string of the function that produced it, in
the column `__pf_var_function_version` (for example `v3.7`); only the major part is in the
table path.

## Value types

A function pod's parameters and return values can be plain Python scalars (`int`, `float`,
`str`, `bool`, `bytes`), lists, dataclasses, pydantic models, and the built-in logical types
below. A logical type is stored as an Arrow extension type: the extension name is recorded
in the stored schema, so a value read back from a database comes back as the same Python
type.

| Python type | Extension name | Arrow storage |
|---|---|---|
| `pathlib.Path` | `orcapod.path` | `large_string` |
| `upath.UPath` | `orcapod.upath` | `large_string` |
| `uuid.UUID` | `orcapod.uuid` | `large_binary` |
| `orcapod.File` | `orcapod.file` | `large_string` |
| `orcapod.Directory` | `orcapod.directory` | `large_string` |
| `numpy.ndarray` | `orcapod.numpy.ndarray` | `large_binary` (`.npy` bytes, see [Arrays](arrays.md)) |
| `pandas.DataFrame` | `pandas.dataframe` | `large_binary` (Arrow IPC stream) |
| `pandas.Series` | `pandas.series` | `large_binary` (Arrow IPC stream) |
| `polars.DataFrame` | `orcapod.polars.dataframe` | `large_binary` (Polars IPC file, `write_ipc`) |
| `polars.Series` | `orcapod.polars.series` | `large_binary` (Polars IPC file, `write_ipc`) |

A `polars.DataFrame` comes back with exactly the schema it was stored with: column order and
names, integer and float widths, `Categorical`, `Enum` with its category order, `Decimal`
precision and scale, `Datetime` unit and time zone, `Duration` unit, `List`, `Array` shape,
`Struct` fields in their order and `Null`. A `polars.Series` keeps its name, dtype and values the same way.
Dtypes that cannot be stored and read back exactly (`Object`, `Int128`, `UInt128`, and Polars
extension dtypes) raise `ValueError` naming the column when the value is stored, so convert
such a column explicitly before returning the frame.

A Polars value's content hash, which is its cache key, covers the value's logical content: its
row count, column names and their order, dtypes (struct fields and their order included) and
values. So a pod that depends on column order, such as one returning `df.columns[0]`, gets a
separate cache entry for each order. Physical properties are not part of the hash: chunking
(`n_chunks()`) and sortedness flags (`Series.flags`, which are not stored either). A pod must
not depend on them, because equal frames that differ only there share a cache entry. See
[Polars DataFrame and Series values](../reference/hashing.md#1e-polars-dataframe-and-series-values)
for the exact scheme.

```python
import polars as pl

from orcapod import function_pod
from orcapod.sources import DictSource

@function_pod(output_keys="readings")
def load_readings(n_samples: int) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "sample": pl.Series(range(n_samples), dtype=pl.UInt16),
            "voltage": pl.Series([0.5] * n_samples, dtype=pl.Float32),
        }
    )

@function_pod(output_keys="n_rows")
def count_rows(readings: pl.DataFrame) -> int:
    return readings.height

recordings = DictSource(
    data=[{"session": "s1", "n_samples": 2}, {"session": "s2", "n_samples": 3}],
    tag_columns=["session"], tag_only_columns=True,
)
readings = load_readings.pod(recordings)
for tag, data in readings:
    print(tag["session"], dict(data["readings"].schema))
# s1 {'sample': UInt16, 'voltage': Float32}
# s2 {'sample': UInt16, 'voltage': Float32}

for tag, data in count_rows.pod(readings):
    print(tag["session"], data["n_rows"])
# s1 2
# s2 3
```

### A `None` inside a container

In data context v1, top-level `T` and `T | None` are distinct. Inside a column, Python
declarations produce nullable Arrow fields. For example, `list[int]` and
`list[int | None]` produce the same Arrow type. A function with a `list[int]` parameter
can receive a list containing `None` from a source or datagram. An explicit Arrow
non-null item flag is preserved by the source.

The declared output type constrains values at every depth. For example, a pod with
`-> list[int]` that returns `[1, None]` raises `OutputTypeError` naming the nested
position. If its explicit `output_schema` declares that output as `list[int | None]`,
the pod stores the list with the missing item. A declared `set[int]` similarly rejects
`{None}`, while `set[int | None]` accepts it. Fixed and heterogeneous tuples are
unsupported as a single pod output. A tuple annotation can describe several separate
outputs.

When the position admits `None`, it can be stored and read in a list, a set, a dict
value or a class field where its type is
a scalar (`int`, `float`, `str`, `bool`, `bytes`, `datetime`, ...) or a class of your own
(a dataclass, an `orcapod.dataclass` or a pydantic model): `list[int | None]`,
`dict[str, float | None]`, `list[MyData | None]` and a field `x: int | None` store and read
back exactly.

Where the type inside is a container (`list`, `set`, `dict`) or one of the logical types
above (`Path`, `UUID`, `numpy.ndarray`, ...), a stored `None` is not yet read back
faithfully: it would read as an empty container or fail. Such a declaration is refused when
the type is declared: `list[set[int] | None]`, `list[Path | None]`, `dict[str, list[int] |
None]` or a dataclass field `x: UUID | None`, as a function's parameter or return value, a
source's schema or a class field. The error names the column (or the class field) and the
type. Declare the inner type without `| None`, or hold the value in a dataclass and make
that optional (`list[MyData | None]`). A `None` at the top level of a column
(`list[Path] | None`, `UUID | None`) is accepted as before. Lifting this restriction is
ITL-1144.

```python
try:
    DictSource(
        data=[{"sample": "s1", "labels": [{1, 2}, None]}],
        tag_columns=["sample"], tag_only_columns=True,
        data_schema={"sample": str, "labels": list[set[int] | None]},
    )
except ValueError as error:
    print(str(error).split(": ")[0])
# Column 'labels' (list[set[int] | None])

labels = DictSource(
    data=[{"sample": "s1", "counts": [3, None, 1]}],
    tag_columns=["sample"], tag_only_columns=True,
    data_schema={"sample": str, "counts": list[int | None]},
)
for tag, data in labels:
    print(data["counts"])
# [3, None, 1]
```

A column that already holds such a `None` (an Arrow table given to `ArrowTableSource`, or
`GroupBy` or `Batch` over a column of a nullable list, set, `Path` or `UUID`) raises a
`ValueError` naming the column when its values are read as Python values, instead of
returning a wrong value. Before `GroupBy` or `Batch`, `DropNulls` on that column removes
the rows whose value is `None`, so no `None` reaches the lists they build. `DropNulls` reads
only whether a column's own value is null, so it cannot remove a `None` already nested inside
a list: remove it from an Arrow table before giving the table to `ArrowTableSource`. Keeping
the value in a dataclass (`list[MyData | None]`) works on both paths.

A `None` given where the declared type does not allow one (`[None, [1]]` for
`list[list[int]]`) is refused when a source is built from it, naming the column: it used to
be stored as an empty list. A function returning one is refused as described in
[Return values must match the declared type](#return-values-must-match-the-declared-type).

## Multiple input streams

If you pass multiple streams to a function pod, they are automatically joined (using
[Join](operators.md)) before the function is applied:

```python
weights = DictSource(
    data=[
        {"subject_id": "mouse_01", "weight": 25.3},
        {"subject_id": "mouse_02", "weight": 22.1},
    ],
    tag_columns=["subject_id"], tag_only_columns=True,
)
heights = DictSource(
    data=[
        {"subject_id": "mouse_01", "height": 0.12},
        {"subject_id": "mouse_02", "height": 0.10},
    ],
    tag_columns=["subject_id"], tag_only_columns=True,
)

result = compute_bmi.pod(weights, heights)
for tag, data in result:
    print(f"{tag.as_dict()} -> {data.as_dict()}")
# {'subject_id': 'mouse_01'} -> {'bmi': 1756.9444444444446}
# {'subject_id': 'mouse_02'} -> {'bmi': 2209.9999999999995}
```

The join happens on shared tag columns, and the merged data columns are fed to the function.
The [input column rules](#input-columns) apply to the joined stream: the join comes first,
then one automatic `SelectDataColumns` drops the joined columns the function does not take.
Written by hand, that is `a.join(b).select_data_columns([...])` passed to the pod.
Two consequences:

- Two inputs that carry the same data column are rejected by the join, whether or not the
  function takes that column. Drop it from one input yourself.
- A stream can be passed to restrict the rows by its tags: it is joined, and its data
  columns, which the function does not take, are then dropped.

```python
chosen = DictSource(
    data=[{"subject_id": "mouse_02", "cohort": "b"}],
    tag_columns=["subject_id"], tag_only_columns=True,
)

result = compute_bmi.pod(weights, heights, chosen)
for tag, data in result:
    print(f"{tag.as_dict()} -> {data.as_dict()}")
# {'subject_id': 'mouse_02'} -> {'bmi': 2209.9999999999995}
```

## DataFunction internals

Under the hood, the `function_pod` decorator creates a `PythonDataFunction`, which wraps a
Python callable with input/output schema metadata. When the pod runs inside a `PipelineJob`,
the job wraps it in a database-backed node (`FunctionJobNode`) that checks the database
before calling the underlying function.

These are implementation details -- the `@function_pod` decorator and `PipelineJob` are the
primary user-facing APIs.

## How it connects to other concepts

- Function pods consume and produce [Streams](streams.md)
- [Sources](sources.md) produce the input streams that function pods transform
- [Operators](operators.md) handle structural transforms (the complement of function pods)
- Function pods participate in the [identity chain](identity.md) -- each pod's hash includes
  the function's identity and its upstream pipeline hashes
- Function pods can take and return dataclasses and pydantic models; see
  [Your Own Data Types](your-own-data-types.md) for when two classes count as the same type
