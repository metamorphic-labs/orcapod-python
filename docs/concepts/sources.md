# Sources

Sources are the entry points for external data into an Orcapod pipeline. Every pipeline begins
with one or more sources that load raw data -- from Python dicts, lists, CSV files, Delta Lake
tables, or Pandas DataFrames -- and present it as an immutable
[stream](streams.md) of (Tag, Data) pairs. Sources also attach provenance metadata
(source-info columns and system tag columns) so that every downstream value can be traced back
to its origin.

## Key classes

### `RootSource` (abstract base)

All sources inherit from `RootSource`. A root source is a pure stream with no upstream
dependencies -- it sits at the root of the computational graph. Key properties:

- `source.producer` returns `None` (no upstream pod)
- `source.upstreams` is always an empty tuple
- `source.source_id` is a canonical name used for provenance tracking and the source registry

### Concrete source types

Names beginning with `_` are reserved for Orcapod. Rename or drop any such columns
before passing data or a schema to a source. If you have the original stream,
`stream.as_table()` gives you the user-facing columns for a new source.

All sources follow the same pattern: convert input data to a PyArrow Table, then pass it
through `SourceStreamBuilder` which handles enrichment (provenance columns, system tags,
hashing) and produces the final immutable stream.

| Source | Input type | Notes |
|---|---|---|
| `ArrowTableSource` | PyArrow `Table` | Accepts an Arrow table directly |
| `DictSource` | `list[dict]` | Each dict becomes one (Tag, Data) pair |
| `ListSource` | `list[Any]` | Each element stored under the data column given by `name`; the tag defaults to `element_index` |
| `DataFrameSource` | Pandas or Polars `DataFrame` | Converts via Arrow |
| `CSVSource` | File path | Reads CSV into Arrow |
| `DeltaTableSource` | Directory path | Reads Delta Lake table |

CSV, Delta, and SQLite sources accept strings and path-like objects such as
`pathlib.Path`. A local path is resolved once, when the source is built, following
symbolic links: the first read and every later check open that file or table, even
if the working directory changes. Saved jobs keep the supplied path text. When a
job is loaded, a relative path is interpreted from the working directory at load
time.

CSV and SQLite sources read local file-system paths only. A URI (a scheme followed
by `://`, such as `s3://bucket/data.csv`, or SQLite's `file:` form) raises
`ValueError` when the source is built. Delta also accepts table URIs such as
`s3://bucket/table` and passes them to `deltalake` unchanged.

`orcapod.sources` also provides database-backed sources (`SQLiteTableSource`,
`PostgreSQLTableSource`, `SpiralDBTableSource`) and `PollingSource` for data that arrives over
time (provisional in this release, see [Provisional sources](#provisional-sources)); see the
[API reference](../api/sources.md). Their default `source_id` names the table
where it lives (`sqlite_table_v1:<db path>:main.<table>`,
`postgresql_table_v1:<host>:<port>/<database>.<schema>.<table>`, with the server the
connection reached; the
[hashing reference](../reference/hashing.md#default-source-ids-and-row-identifiers) has
every form). A PostgreSQL DSN that names several servers (`host=a,b`), or gives a host
beside a different `hostaddr` (`host=db.example.org hostaddr=192.0.2.1`; with
`host=127.0.0.1 hostaddr=127.0.0.1` the default stays), has no default; the same holds when
`PGHOST`, `PGHOSTADDR` or a service file gives either value. Give such a source a
`source_id`. `DBTableSource`, the base they share, can also be used directly
over any connector; a connector gives no address of its database, so it then has no default
and needs a `source_id`.

### Source ids name the kind that reads the data

Every source id is `<kind>_v<N>:<name>`. The **kind part**, `<kind>_v<N>`, names the kind
of source that read the data (`csv`, `delta_table`, `sqlite_table`, `arrow_table`, ...; the
same word as the source's config type) and the version of that kind's implementation.
Orcapod always adds it. The **name** is the `source_id` you give, kept exactly, or the
source's default: where the data lives (a file path, a table) or a hash of an in-memory
table.

```python
import pyarrow as pa
from orcapod.sources import ArrowTableSource

units_table = pa.table({"unit": ["u1", "u2"], "rate": [3.5, 7.25]})
units = ArrowTableSource(
    units_table, tag_columns=["unit"], tag_only_columns=True, source_id="units"
)
print(units.source_name)
# units
print(units.source_id)
# arrow_table_v1:units
```

The source id, kind part included, is what the source's system tags and source-info tokens
hold (`arrow_table_v1:units::row_0::rate`), and it is part of the source's identity, so the
same rows read by another kind, or by another version of one kind, are another source. The
record id names a row within its source and never holds the source id. A job names an input
slot by the source's name (`job.bind(sources={"units": ...})`). For a stored-result source
without an explicit `source_id=`, the job names the slot after the origin node's label.

A source id names one dataset. You are responsible for keeping that association across jobs,
sessions and stores, where Orcapod cannot check it. If you give two different datasets the
same id, Orcapod can read the stored results of one as results of the other. Choose a
distinct id for each dataset.

Each source content hash is registered to one Python object per pipeline or job.
Build the source once and reuse that object wherever you read it. For sources
whose hash includes their `source_id`, each source can instead have its own ID.
Two distinct objects with the same content hash raise `InconsistentSourceError`.
This rule is deliberately strict for the first release and applies even to two
objects built over the same file. A later version may let each source kind define
when distinct objects are equivalent (ITL-1553).
Capture, binding, loading and execution all check for conflicts.
Rebinding replaces a slot's source. On load, slots with identical saved source
configurations share one reconstructed object.

A job accepts new steps only while every slot holds the exact source object
it held when that slot was first compiled. A slot originally compiled unbound
must be unbound. Rebinding or unbinding a slot blocks recording until all
original bindings are restored. InconsistentSourceError names the changed
slots. Restore the original bindings or build a new job. A job can compile
and run with its replacement bindings. ITL-1559 tracks capture after rebinding.

A slot holds one source object. Read a source either through an explicit slot
(`SourceNode.from_stream(source, name="units")`) or directly, never both in one pipeline
or job: the capture that brings the second form raises `InconsistentSourceError`, under
the same name or another, and also when the slot takes the source's own name
(`SourceNode.from_stream(source)`). Likewise, two slots that would have one node hash are
refused: an explicit slot `units` and another source object named `units`, or a source and
the slot another pipeline's compile built over it (`other_pipeline.units`). The
capture that brings the second one raises `InconsistentSourceError`. For two sources, read
the source through one of them, or give the second its own slot name
(`SourceNode.from_stream(other, name="units_2")`). For another pipeline's compiled slot,
which keeps its name, capture the source itself in its place, or read every use through one
slot declared from the source (`SourceNode.from_stream(source, name="units_2")`). Until source equivalence is
defined (ITL-1553), a slot holds one source object.

An output stream returned by a run uses the slot bindings that were in effect when
its rows were produced. Binding any slot that feeds it makes that output stale,
even if you bind A to B and then back to A, or never hashed the output before
rebinding. A stale output raises `StaleOutputError` when you read its rows, request
its identity, or call `head()`. The notebook preview shows the error message.
Read the node again to get an output for the current binding.

Standalone lazy operators and function pods over a job node discard their
cached rows after a contributing slot is rebound. The next read uses the
node's current rows. Run the job again to produce rows for the new binding.

A source created with `node.as_source()` reads the stored results for the
origin's current binding, including when wrapped in a `CachedSource`. The
rebind makes any job that uses this source stale so it recomputes on the next
run. If the origin has no stored results for its current binding, the source
returns an empty table with the origin's columns. A cache whose path was
used for an earlier binding reads the origin directly when that path would
otherwise mix bindings.

As a stopgap pending ITL-1559, a job refuses bindable source slots
(`SourceJobNode`) from another job or created standalone, including through a
stream built from one. Pass the source itself, or use `node.as_source()` to read
another job's stored results. A schema-only `SourceNode` declares a new unbound
slot for each job that captures it.

The ITL-1559 stopgap also refuses a prebuilt stream over the receiving job's
own slot. Pass that slot directly into a step inside the job, or pass the
source itself.

Binding through a live input to any bindable slot, or binding to a node of the
receiving job even through `as_source()`, raises `SourceSpecMismatchError`
(ITL-1559). Another job's `node.as_source()` can provide stored results when its
inputs are independent of the receiving job's nodes, including through other
jobs' bindings. The error names the dependency or the slots involved in a
cycle. A refused batch preserves all existing bindings.
Direct reads and job and node runs, including load-only runs, recheck the
binding because an operator or wrapper can change its inputs after binding.

The capture and restriction checks follow wrappers that can read live inputs.
This includes tag-copy `DerivedSource` over a live source. A `DerivedSource`
over a job node reads stored results. Capture checks for an origin from the
receiving job, and binding validation follows the origin's inputs because the
derived source still uses the node's live schema and keys. Restriction checks
stop at the wrapper, and source object registration uses the wrapper itself
and its content hash.

Capturing into a loaded job or recompiling it can lose its restored graph
(ITL-1560). Recompilation preserves the loaded job's public `sources` mapping.

The same rule applies to wrappers. Each of these pairs raises
`InconsistentSourceError` when the objects share one content hash.

| Sources used together | How to share the source |
| --- | --- |
| A source and a `CachedSource` over it | Build the cache once and use it in both places. |
| Two caches over one source, or a cache and its inner cache | Choose one cache object and reuse it. |
| Two calls to `node.as_source()` on one node | Call `as_source()` once and reuse the result. |
| Two `DerivedSource(tags_as_data=...)` objects with the same hash | Build one derived source and reuse it. |
| A source or its cache paired with a `SourceProxy` restored for it | Choose one source object and reuse it. |

```python
from orcapod import Pipeline, function_pod
from orcapod.errors import InconsistentSourceError
from orcapod.sources import DictSource


@function_pod(output_keys="adjusted")
def adjust(rate: float) -> float:
    return rate + 1


first = DictSource([{"rate": 3.5}], source_id="rates")
second = DictSource([{"rate": 3.5}], source_id="rates")
try:
    with Pipeline("rates"):
        adjust.pod(first, label="first")
        adjust.pod(second, label="second")
except InconsistentSourceError as error:
    print(error)
# Source 'dict_v1:rates' has distinct source objects with one content hash in step 'first' and step 'second'. Build the source once and reuse the object. If the source ID contributes to the hash, give each source its own source_id.
```

A kind's version moves when a row read before a change of its implementation could read
differently after it (other values, other Arrow types, another record id). Saved jobs keep
each source's name and version apart; a job loaded where a kind's version moved rebuilds the
source with the new version's id and warns (`SourceVersionWarning`).
The provisional `DerivedSource` is an exception. It retains `derived_v1` when its default
record IDs move from positional IDs to folded upstream lineage (ITL-1564).

Two construction rules apply to every source and are the most common first errors:

- Every name in `tag_columns` must be a column of the data, otherwise the source raises
  `ValueError: tag_columns not found in table`.
- At least one data column must remain, otherwise the source raises
  `ValueError: No data columns found in the table`. A data-tag is also a data column, so
  this happens only when every tag is kept plain (`tag_only_columns`) and no other column
  is left.

**Data-tags and plain tags: `tag_only_columns`.** The sources built from a table
(`ArrowTableSource`, `DictSource`, `DataFrameSource`, `CSVSource`, `DeltaTableSource` and the
database sources), along with `PollingSource`, take the keyword-only option
`tag_only_columns`. By default every declared tag is a data-tag and is also available as
the data column of the same name (see
[Data-tags](data-tags.md)). `tag_only_columns` names the tags kept plain, a tag
only and never a data column, as every tag was in v0.3; `tag_only_columns=True` keeps all of
them plain. A source with plain tags and one with data-tags over one table have the same source id and record
ids, but different schemas and pipeline hashes.

```python
from orcapod.sources import DictSource

with_data_tags = DictSource(data=[{"k": "a", "x": 1}], tag_columns=["k"])
print(with_data_tags.keys())
# (('k',), ('k', 'x'))
plain = DictSource(
    data=[{"k": "a", "x": 1}], tag_columns=["k"], tag_only_columns=True
)
print(plain.keys())
# (('k',), ('x',))
```

Data with no rows has no columns to read, so `DictSource(data=[], ...)` raises
`ValueError: Table is empty`. To build a source with no rows, pass `data_schema=` so the
columns are known.

### Arrow types of a source

Every source gives the large variants of string, binary and list types (`large_string`,
`large_binary`, `large_list`, recursively), whatever its input: an Arrow table of your own
(`ArrowTableSource`), an Arrow schema you pass (`schema=` or `data_schema=`), Python values,
a data frame, a CSV file or a database table. A `string` column you give comes back as
`large_string`. Only the layout changes: names, nullability, widths (`int8` stays `int8`) and
logical types are kept, and the two variants hash identically, so no hash depends on which
one you gave. The Arrow `list_view` and `large_list_view` types, unions (dense or sparse) and
run-end-encoded types are not supported: a source, and a stream built from an Arrow table of
your own, refuses a column whose type is or holds one, naming it (a stream's identity is its
Arrow schema hash, which cannot hold them). Cast a list view to the large list of the same
items, and expand a run-end-encoded column with `pyarrow.compute.run_end_decode`.

Top-level `T` and `T | None` describe different column fields. Python declarations
leave nested Arrow fields nullable in data context v1, so `list[int]` and
`list[int | None]` use one Arrow type. A source can carry null items in either case
for supported types. If you supply an Arrow schema, Orcapod keeps its nested flags.
For example, `pa.large_list(pa.field("item", pa.int64(), nullable=False))` declares
required items. That field has a different Arrow schema identity from the default
nullable item. Use matching nested flags when joining sources or binding a slot.

The inner field's `nullable` flag is part of a list column's type. Orcapod preserves the
inner field's name and metadata in the source's Arrow schema. When hashing the schema,
Orcapod ignores the item name and ordinary metadata. An Arrow extension identifier
contributes to the schema hash. If a plain storage field carries that identifier only in
`ARROW:extension:*` metadata, the source refuses it, including on a list item.

Streaming joins compare the types of incoming user columns without considering list item
names or metadata. They check source-info columns more strictly. When validating a
materialized operator result against its declared schema before caching it, Orcapod also
checks the item names and metadata of the fields it validates.

This example compares pipeline hashes for ordinary list item changes and shows what happens
when a stored logical type reaches the source.

```python
import pyarrow as pa

from orcapod.errors import InputValidationError
from orcapod.sources import ArrowTableSource


def list_source(field_name="item", *, nullable=True, metadata=None):
    item = pa.field(field_name, pa.binary(16), nullable=nullable, metadata=metadata)
    values = pa.array([[bytes(16)]], type=pa.large_list(item))
    return ArrowTableSource(pa.table({"values": values}))


original = list_source().pipeline_hash()
print("Renamed item:", original == list_source("element").pipeline_hash())
# Renamed item: True
with_note = list_source(metadata={"note": "example"}).pipeline_hash()
print("Ordinary metadata:", original == with_note)
# Ordinary metadata: True
print("Required item:", original == list_source(nullable=False).pipeline_hash())
# Required item: False

uuid_metadata = {"ARROW:extension:name": "arrow.uuid", "ARROW:extension:metadata": ""}
try:
    list_source(metadata=uuid_metadata)
except InputValidationError as exc:
    print(exc)
# Source column(s) 'values'.'item' ('arrow.uuid' (b'')) carry logical types in stored form. Pass each column as its logical Arrow extension type, or drop the annotation if the column is meant as plain data.
```

When `DictSource` or `ListSource` builds a source from Python values, it checks the
first row for a Python `float` in a top-level column declared `numpy.float32` or
`numpy.float32 | None` in the Python schema. If it finds one, Orcapod issues a
`ValueConversionWarning` at the caller's line. Python shows it once per call site
by default. Arrow can round values such as `0.1` to `0.10000000149011612` or
`1e-50` to `0.0`.
Pass `numpy.float32` values to control the conversion, or declare the column
`float` to retain Python float precision. A null or missing first value leaves
the column quiet. NumPy scalars, Arrow input (including reused Arrow-backed rows
or tags), Arrow schema declarations, and nested float32 elements are quiet.
Datagram construction, updates, and transforms are quiet.

Dictionary-encoded columns are not currently supported in Orcapod, tags and data alike. A
column whose Arrow type is a `dictionary`, or holds one inside it (a list of dictionary values,
a struct with a dictionary field), is refused with `InputValidationError` when the source or
stream is built. The message names every such column with its role (tag, data-tag or data), its
type and the type it decodes to, then says how to decode it. Such columns come from an Arrow
table of your own, a pandas `Categorical` of strings, or a polars `Categorical` or `Enum`; CSV
files, Delta tables, database tables and Python values never give one. If keeping the encoding
is not important, decode the column before building the source:

```python
import pyarrow as pa

from orcapod.errors import InputValidationError
from orcapod.sources import ArrowTableSource

coded = pa.table(
    {
        "session": pa.array(["s1", "s2", "s1"]).dictionary_encode(),
        "trial": [1, 1, 2],
        "response": pa.array([0.4, 0.7, 0.5]).dictionary_encode(),
    }
)
try:
    ArrowTableSource(coded, tag_columns=["session", "trial"], tag_only_columns=True)
except InputValidationError as exc:
    print("\n".join(str(exc).splitlines()[:3]))
# dictionary-encoded columns are not currently supported in Orcapod:
#   - tag column 'session' has type dictionary<values=string, indices=int32, ordered=0> (decoded: string)
#   - data column 'response' has type dictionary<values=double, indices=int32, ordered=0> (decoded: double)

decoded = coded
for name in ("session", "response"):
    field = decoded.schema.field(name)
    value_type = field.type.value_type
    # The field keeps its name, nullability and metadata; set_column returns a new table.
    decoded = decoded.set_column(
        decoded.schema.get_field_index(name),
        field.with_type(value_type),
        decoded[name].cast(value_type),
    )
source = ArrowTableSource(decoded, tag_columns=["session", "trial"], tag_only_columns=True)
print(source.as_table().schema.field("session").type)
# large_string
```

With polars, `pl.col("session").cast(pl.String)` decodes a `Categorical` or `Enum` column.
With pandas, `astype` with the categories' dtype decodes a `Categorical` of strings. Both
return a new frame or column: keep it before building the source.

```python
import pandas as pd
import polars as pl

from orcapod.sources import DataFrameSource

frame = pl.DataFrame({"session": ["s1", "s2", "s1"], "trial": [1, 1, 2]}).with_columns(
    pl.col("session").cast(pl.Categorical())
)
frame = frame.with_columns(pl.col("session").cast(pl.String))
print(DataFrameSource(frame, tag_columns=["session"], tag_only_columns=True).keys())
# (('session',), ('trial',))

table = pd.DataFrame({"session": ["s1", "s2", "s1"], "trial": [1, 1, 2]})
table["session"] = table["session"].astype("category")
table["session"] = table["session"].astype(table["session"].cat.categories.dtype)
print(DataFrameSource(table, tag_columns=["session"], tag_only_columns=True).keys())
# (('session',), ('trial',))
```

A pandas `Categorical` of integers that holds a missing value cannot be cast to an integer
dtype this way (fill or drop the missing values first). A pandas `Categorical` of integers
reaches the source as plain integers, so it needs no decoding.

A data frame kept whole as a value in a cell (a pandas or polars `DataFrame` holding a
categorical column) is not a dictionary column: it is a library value, stored and hashed as one
(see [Arrays and other library values](arrays.md)), and is accepted. Supporting
dictionary-encoded columns themselves is future work (ITL-1277).

`DataFrameSource` uses Polars to infer the columns of Python inputs and checks the
resulting column names for reserved names.

### A bare list of key/value structs is a dict

A `dict[K, V]` column is stored as a list of structs with the two fields `key` and `value`,
and Orcapod reads a bare Arrow list of that shape (a list, large list or fixed-size list of
`struct<key, value>`, the fields in either order) as a `dict[K, V]`. Native lists and
sets of dataclasses follow their element's declared type, including classes with fields
named `key` and `value`. A dict holds each key once. An Arrow table built
outside Orcapod can hold a cell with one key twice; read as a Python `dict` it would lose an
entry. A source refuses such a column before presenting its rows, with
`RepeatedDictKeyError` (an `InputValidationError`) naming the column and key. It checks
dicts nested in lists, sets, dict values, structs and user-class fields. Polling and SpiralDB sources
check each batch. Cached and derived sources also check the stored rows they present.

Two keys are repeated when a Python `dict` would keep one of them. For example, `0.0`
and `-0.0` are one key, two `date64` values of the same day read as one `date`, and
two NaN keys stay distinct. A raw `ArrowTableStream` retains the original rows in
`as_table()`. Reading a repeated key as a `dict` with `as_dict()` or a function pod raises
the same error. Remove the repeated entries first, or, if the column is meant as a list of
pairs, give the struct's fields other names.

```python
import pyarrow as pa

from orcapod.errors import RepeatedDictKeyError
from orcapod.sources import ArrowTableSource

counts_type = pa.large_list(
    pa.struct([("key", pa.large_string()), ("value", pa.int64())])
)
counts = pa.table(
    {
        "session": ["s1", "s2"],
        "counts": pa.array(
            [
                [{"key": "left", "value": 3}, {"key": "right", "value": 5}],
                [{"key": "left", "value": 1}, {"key": "left", "value": 4}],
            ],
            counts_type,
        ),
    }
)
try:
    ArrowTableSource(counts, tag_columns=["session"], tag_only_columns=True)
except RepeatedDictKeyError as exc:
    print(exc.column, exc.key)
# counts left

source = ArrowTableSource(
    counts.slice(0, 1), tag_columns=["session"], tag_only_columns=True
)
print(source.output_schema()[1])
# Schema({'counts': dict[str, int] | None})
print([data.as_dict() for _, data in source.iter_data()])
# [{'counts': {'left': 3, 'right': 5}}]
```

### A CSV file's types: `schema=`

A CSV file holds text only, so `CSVSource` infers each column's type from the file, and
infers it again on every read: a column of whole numbers is `int64`, and it may be null only
if the file has an empty cell in it. Pass an Arrow `schema=` to choose the types instead: its
fields name the file's columns in the file's order, each with its type, width and
nullability. The source then has exactly those types (in their large variants, as above).

Each cell's text is read as its column's declared type, never as an inferred type converted
afterwards: `007` under a string type stays `"007"`, `1e3` stays `"1e3"`, and `1.005` under
`decimal128(10, 3)` is exactly `1.005`. A cell that is not a value of its declared type (`1.0`
under an integer, a date and time under `date32`, `1.005` under two decimal places) raises
`ValueError`, naming the column and the file. The schema names every column of the file, in
the file's order. A string or binary column (`string`, `large_string`, `binary`,
`large_binary`, `fixed_size_binary`) holds a cell's text as written; what reads as null:

| Cell in the file | Under a string or binary type | Under any other type |
|---|---|---|
| empty: `a,,b` | null | null |
| quoted empty: `a,"",b` | `""` (`b""`) | null |
| `NA`, `null`, `N/A`, `NaN` | the text as written | null |
| any other text | the text as written, spaces included | parsed as the type, or raises |

A float column cannot take a NaN from the text `NaN`, which reads as null; an infinity can be
spelled (`inf`, `-Infinity`).

A null in a field declared non-nullable raises. Under a float type, an infinity spelled in the
file (`inf`, `-Infinity`) is kept, a finite value is rounded to the type as usual, and a finite
value too large for the type (`70000` under `float16`, `1e39` under `float32`) raises instead
of becoming an infinity. `float16` and `decimal256` (which pyarrow's CSV reader does not
parse) are read as text and converted with a checked conversion. A type the reader cannot
parse at all (`decimal32`, `string_view`, an interval) and a list, struct or other nested type
raise, naming the column. The file is read once into memory and parsed from that copy, so a
file replaced while it is read cannot mix two versions.

The schema is part of the source's configuration: `to_config()` saves it, field by field
(Arrow type text, nested fields included, and which fields may be null), and `from_config()`
and a saved job (`PipelineJob.save` / `PipelineJob.load`) read the file with it again, so the
reloaded source has the same schema, content hash and pipeline hash as the one you built. A
source built without `schema=` saves no schema and infers again when it is reloaded. Only
a missing entry means that: a saved entry that is not what `to_config()` writes (`null`, a
string where the list of nullable fields belongs, an unknown key) raises `ValueError`, and
`PipelineJob.load` refuses the file.

```python
import json
import tempfile
from pathlib import Path

import pyarrow as pa

from orcapod.sources import CSVSource

csv_dir = Path(tempfile.mkdtemp())
(csv_dir / "trials.csv").write_text("session,trial,response\ns1,1,0.4\ns1,2,0.7\n")
trial_schema = pa.schema(
    [
        pa.field("session", pa.string(), nullable=False),
        pa.field("trial", pa.int16(), nullable=False),
        pa.field("response", pa.float32()),  # nullable: a later file may lack a value
    ]
)
trials = CSVSource(
    csv_dir / "trials.csv",
    tag_columns=["session", "trial"],
    tag_only_columns=True,
    schema=trial_schema,
)
print(trials.to_config()["schema"])
# {'columns': {'session': 'string', 'trial': 'int16', 'response': 'float'}, 'nullable': ['response']}
reloaded = CSVSource.from_config(json.loads(json.dumps(trials.to_config())))
print(reloaded.output_schema())
# (Schema({'session': str, 'trial': int}), Schema({'response': float | None}))
print(reloaded.content_hash() == trials.content_hash())
# True
```

Arrow metadata cannot be saved. A schema whose fields (at any depth) or whose schema itself
carry Arrow metadata is accepted by the constructor, and the source's table keeps it, but
`to_config()` and so `PipelineJob.save` raise `ValueError` naming the field, and the job file
is not written: build the schema without the metadata to save the source, or do not save it.
A source never saves a schema it would read back differently.

### SpiralDB tables

`SpiralDBTableSource` exposes a table in a [SpiralDB](https://spiraldb.com) project as a
source. It reads SpiralDB's keyed tables through
[spiral-sdk](https://docs.spiraldb.com/docs/sdks/python). Install the extra and log in once;
the `spiral` command comes with the extra:

```bash
uv add "orcapod[spiraldb]"      # or, without uv: pip install "orcapod[spiraldb]"
uv run spiral login
```

`pyspiral`, the older client, provides a Python module of the same name: never install both
in one environment. spiral-sdk has wheels for macOS on Apple silicon and for Linux.

spiral-sdk takes credentials from the environment (`SPIRAL_TOKEN`, or `SPIRAL_CLIENT_ID` with
`SPIRAL_PRIVATE_KEY` for a workload, or `SPIRAL_WORKLOAD_ID` with a platform identity), then
from the saved login. With neither, Orcapod raises `SpiralDBSignInError` instead of letting
the client start a sign-in. A saved login that has expired is not detected: the client may
then print a sign-in prompt and wait. Stop it and run `uv run spiral login` again.

The SpiralDB sources of one process that use one service address and one sign-in share one
spiral-sdk client, and a dataset's schema table is read once for each of its versions: a new
source of an already-read dataset opens the schema table to see its version, and reads it
again only when the version moved. A changed environment or saved login, or a client one of
whose calls failed, gives the next new source a new client. Closing a source affects no other;
the client goes with the last source that uses it, and a forked process starts with none.

A plain `SpiralDBKeyedConnector` only reads: a write through it (or a job whose database is on
one) raises `SpiralDBWriteNotSupportedError`. Use `SpiralDatabase` to store job tables
in SpiralDB. See
[Keyed SpiralDB as a Job's Database](spiraldb-keyed-database.md).

Replace the example project, dataset and table names with identifiers you can access.
To find the tables of a dataset and their key columns:

<!-- docs-test: skip -->
```python
from orcapod.databases import SpiralDBKeyedConnector

with SpiralDBKeyedConnector("my-project-123456", dataset="my_dataset") as spiral:
    print(spiral.get_table_names())
    print(spiral.get_pk_columns("sensor_reading"))
```

The table's key columns become the tag columns, and every other column is a data column:

<!-- docs-test: skip -->
```python
from orcapod.sources import SpiralDBTableSource

readings = SpiralDBTableSource("my-project-123456", "sensor_reading", dataset="my_dataset")
print(readings.output_schema())
readings.as_df()  # also as_polars_df(), as_pandas_df(), as_lazy_frame(), as_table()
```

Things to know about Spiral tables:

- **The schema is recorded beside the tables.** See
  [The schema of a Spiral table](#the-schema-of-a-spiral-table): a column recorded as
  non-nullable has the type `T`, every other column `T | None`.
- **Types are kept.** Arrow types come through unchanged (`uint32` stays `uint32`), except
  that strings, binaries and lists become their large variants. Joining two Spiral tables on
  their shared key columns works; joining with another source requires the same Arrow types on
  both sides (`uint32` against `int64` is an error, not a conversion).
- **Not supported:** columns of type `map`, which the Arrow hasher does not hash. Building
  the source raises `ValueError` naming each such column and its type; drop or convert
  those columns first. `fixed_size_list` columns are supported.
- **Source identity.** A Spiral source is identified by where its table is, never by its
  rows. The default `source_id` is `spiraldb_table_v1:<project id>.<dataset>.<table>@<Spiral
  table id>`, for example
  `spiraldb_table_v1:my-project-123456.my_dataset.sensor_reading@table_example12345`. The table id is
  SpiralDB's own, so tables with the same name in different projects stay apart, and a table
  that is dropped and created again under the same name is a different source: nothing
  recorded for the old table is reused. A renamed table also gets a new `source_id`.
- **Record identity.** A row is identified by its primary key: its record ID is the
  canonical JSON of its key columns (`{"sensor_id":106,"site_id":2,"timestamp":0}`). A row keeps its record ID when
  other rows are added, and has
  the same one whichever read returned it.

#### Writing a Spiral table

Use `SpiralDBTableSource.create()` to define a parameter table once in an existing
dataset. Give it the ordered names of non-nullable primary-key columns and a
nonempty Arrow table of initial rows. Creation uses the initial table's schema by
default. If you pass `schema=`, the rows must match that declaration. Construct
each batch from Python with the same Arrow schema. Use Arrow's large string,
binary, and list types so the batches match the types the source reads.
Use string or integer keys for new tables and native Arrow types for their data
columns. The keyed creation API accepts fewer key types than the reader.
SpiralDB may record struct fields in its own order. Inserts match nested struct
fields by name and put them in the recorded order.

<!-- docs-test: skip -->
```python
import pyarrow as pa

from orcapod import PipelineJob, function_pod
from orcapod.databases import DeltaTableDatabase
from orcapod.sources import SpiralDBTableSource

schema = pa.schema([
    pa.field("method_id", pa.large_string(), nullable=False),
    pa.field("minimum_count", pa.int64(), nullable=False),
    pa.field("weight", pa.float64(), nullable=False),
])
methods = SpiralDBTableSource.create(
    "my-project-123456",
    "analysis_methods",
    dataset="my_dataset",
    primary_key=("method_id", "minimum_count"),
    rows=pa.Table.from_pylist([
        {"method_id": "baseline", "minimum_count": 3, "weight": 1.0},
    ], schema=schema),
)
methods.insert(pa.Table.from_pylist([
    {"method_id": "strict", "minimum_count": 5, "weight": 0.5},
], schema=schema))

@function_pod(output_keys="weighted_minimum")
def weighted_minimum(minimum_count: int, weight: float) -> float:
    """Compute the weighted threshold for one method."""
    return minimum_count * weight

job = PipelineJob(name="method_settings", database=DeltaTableDatabase("job_store"))
with job:
    weighted_minimum.pod(methods, label="weighted_minimum")
job.run()
```

On later runs, open the table with the ordinary `SpiralDBTableSource` constructor.
`insert()` returns the number of new rows and skips rows the table already holds
with identical contents. A different value for an existing key rejects the whole
batch. Each batch must match the table's column names, Arrow types and nullability.
For a table with a `date64` key, pass midnight values. The conflict check scans
key columns for the same prefix and calendar day of the first `date64` key
column. It reads payload columns only for matching full keys. For a composite
key, the prefix comprises the columns before that date column. Even a single-row
retry may scan many keys on a busy day for that prefix.
Serialize writers to the same table across processes and clients. During creation,
serialize writes to the dataset's schema registry as well.

Create checks the declaration and seed with the source's schema and hashing rules
before writing. If SpiralDB refuses the seed or stores a schema that differs from
the declaration, Orcapod tries to drop the table it just created and raises the
original error. If the table may remain after a failure, the error identifies its
address and includes the table ID when available. If the create response was lost,
an administrator should check the address in SpiralDB and drop the table by its
verified ID only after confirming the failed request created it. For a failure
after the create response, an administrator should verify whether the seed rows and
schema record committed. If the schema registry is incomplete, restore it with a valid
completion marker. If the seed rows committed without a schema record, add the
declared Arrow schema for that table ID before opening the table again.

Write through a source with the primary key as its record ID and without `where`,
`limit`, or `asof`. Both the writer and any
other readers keep reading their pinned versions until `check_for_new_data()`
advances them. A job calls that check before running.

#### Reading a Spiral table

Building a `SpiralDBTableSource` reads no rows. It reads the table's schema, key columns and
table id, which takes about a second whatever the table's size. `output_schema()`, `keys()`,
`content_hash()` and `pipeline_hash()` read no rows either. Rows are read when you ask for
them, and every read scans the table again. What the build read about the table (the table
of the pinned version, its schema and its recorded schema) is kept and reused, so a read
makes no metadata round trip and reads only the pinned version; a check
([What a source does at a run](#what-a-source-does-at-a-run)) reads the metadata again:

- `iter_data()` and a pipeline job hand the rows on in batches of at most `batch_rows`
  rows (default 8,192). SpiralDB sends a scan in batches that follow its stored fragments,
  whose sizes cannot be chosen; one of them is held while its rows are handed on.
- `as_table()`, `as_df()`, `as_polars_df()`, `as_pandas_df()` and `as_lazy_frame()` read
  the rows into memory and return them all.

To read part of a table, say so when you build the source. SpiralDB applies both
restrictions before any row is transferred (except a condition on a `float16` column, which
Orcapod applies to the rows it receives, and then the limit):

<!-- docs-test: skip -->
```python
first = SpiralDBTableSource(
    "my-project-123456", "sensor_reading", dataset="my_dataset", limit=1000
)
sensor = SpiralDBTableSource(
    "my-project-123456", "sensor_reading", dataset="my_dataset", where={"sensor_id": 106}
)
print(first.row_count_estimate)  # rows in the whole table; reads every key to count them
```

- `limit=n` reads the first `n` rows in key order.
- `where={column: value, ...}` reads the rows in which every named column equals its value
  (`source.where(...)` adds conditions to a built source, and also takes ranges of integer,
  timestamp and date columns, such as a window of time; see
  [Restricting a source versus filtering in the pipeline](#restricting-a-source-versus-filtering-in-the-pipeline)).
- `asof=` reads the table as of an earlier version, and keeps reading it. Without it, a
  source reads the version the table had when the source was built, in every read, until a
  run finds a newer one (see [What a source does at a run](#what-a-source-does-at-a-run)):
  `head()`, `as_table()` and the preview outside a run never move it. To know, outside a
  run, whether the reads are behind the table: `source.pinned_version` is the version every
  read scans, and `source.has_newer_version()` says whether the table has a newer one (one
  metadata lookup; it reads no row and moves nothing). `check_for_new_data()`, which every
  run calls first, moves the pin. `head()` and the preview never ask.

**Reading only the columns a selection keeps.** A column selection placed directly on the
source (`select_data_columns`, `drop_data_columns`, `select_columns`, `drop_columns`, or the
selection a function pod adds before itself for columns it does not take) asks SpiralDB for
the columns it keeps, so a wide column it drops (images, long arrays) is never transferred.
Every tag column, every key column and the columns of a `where` condition are still read.
This is only how the rows are read: the result, its hashes, schema and record ids are those
of the whole read followed by the selection. In a pipeline job, a source node reads only
the columns its steps keep when every step that reads it directly is a `select_data_columns`
or `select_columns` (several such steps read the union of their columns); any other step on
the source (a drop, a join, a function pod given the source's every column) means the whole
table is read. With `run_async()`, the narrowed rows are read and sent batch by batch, as a
whole read's are: the first row reaches the next step before the scan ends, and one batch
is held at a time. The job's rows, stored rows, hashes and stored paths are the same either way.
The source node's own output, as an orchestrator collects it (`node_outputs`), still stands
for every column: reading it whole (its `as_table()`, its rows, or any read that needs the
columns the selections left out) reads the source again, whole, the first time, and so
transfers those columns after all. That read is of the version the run used, also after
a later check or run has pinned a newer version, so it gives the rows a whole read gave
when the run made the output. Describing that output reads nothing: its keys, schemas,
hashes, `explain()` and a `head(0)` that asks for no row hash, and a step built on it reads only when its own rows
are read.

**The row cap.** One read returns at most `max_rows` rows (default 100,000). A read that
would return more raises `SpiralDBTooManyRowsError`, which says so and gives the ways out:
`limit=`, `where=`, or a larger `max_rows` (`max_rows=None` removes the cap). It and
`SpiralDBScanTooLargeError` (below) are `SpiralDBReadTooLargeError`s, importable from
`orcapod.sources`; the error's `source` is the refused source, so a caller with more to
say (the job, the step) catches it and adds a note with `add_note`. When nothing
but `limit=` bounds the read, the source decides before it hands on any row, by counting the
table's keys. SpiralDB keeps no row count of a keyed table, so the count is a read of one key
column; it stops one past the cap and is remembered for the version. `as_table()` hands on no
row before it ends, so it does not count first: it reads at most one row past the cap and
raises the same error. The cap is there
because a pipeline job keeps every row it processes in memory, about 5 KB per row for each
node, so 100,000 rows cost about 0.5 GB per node. A table of millions of rows can be iterated
with `max_rows=None`, but it cannot yet be run through a job on a laptop.

**Looking at a table in a notebook.** A Spiral source shown at the end of a notebook cell
(its `head()`, see [Looking at data](streams.md#looking-at-data)) reads only its first 10
rows, with no row cap on that read. `head(n)` shows up to `n`. The preview shows the rows
it read in tag order (it asks for
`sort_by_tags`, as does `head(columns={"sort_by_tags": True})` or `all_info=True`): the rows
read, sorted, not the first `n` of the table in tag order. The header line says what is
shown, for example `SpiralDBTableSource[sensor_reading] — 10 rows read, sorted by tags, of
about 25,000` (the table's row count, from its keys; above 100,000 rows, or `max_rows` when
that is smaller, it says `of more than 100,000`), `all 4 rows, sorted
by tags` when the unrestricted source reads no more than that, or `10 matching rows read,
sorted by tags (where sensor_id=106); total not counted` with `where=`. A restricted
preview uses one scan to get the rows and leaves the matching total unknown. The unsorted
unrestricted `head()` says `first 10 rows of about 25,000`. On a large table written in
many overlapping writes, SpiralDB may refuse the count of its keys for its request memory
budget: the notebook preview then shows its rows and says `10 rows read, sorted by tags;
row count not available` (an unsorted `head()` says `first 10 rows; row count not
available`).
Tag columns come first, and the line above the table names them. To see more rows, use
`as_df()` with a `limit=` or `where=` source.

**Restrictions are not part of identity.** `where`, `limit` and `asof` choose rows of the
same table, so two sources on one table have the same `source_id` and `content_hash`
whatever their restrictions, and a row's result is computed once and shared. One
consequence: with a shared store, reading a job node's stored records back
with `get_all_records()` includes rows from all restrictions read by jobs with that
same pipeline. `node.as_source()` keeps the most recent readable version of each lineage. The rows
sent downstream during a run are only the rows that run read.

#### Restricting a source versus filtering in the pipeline

`source.where(column=value, ...)` returns a new source on the same table that reads only the
rows in which every named column equals its value. Several conditions can be given in one
call, as keywords or as a mapping, or across chained calls:
`readings.where(sensor_id=106, site_id=2)` and
`readings.where(sensor_id=106).where(site_id=2)` are the same restriction, reading the
same rows. `where(...)` builds a `Condition` (`orcapod.types`) or accepts one built
beforehand (`readings.where(Condition.of(sensor_id=106, site_id=2))`). A source
restricted by a condition, a `limit=`, or both is **restricted**. Every source states its
restriction through two read-only properties: `condition` (the empty `Condition` when it
reads every row) and `row_limit` (`None` without a limit).

**Ranges.** Source range restrictions are available only on `SpiralDBTableSource` (other
sources are tracked in ITL-1219). `where` takes a range of an integer, timestamp or date
column, written with `col` as in `filter`. A half-open window, `>= start` and `< stop`, lets
adjacent windows meet without gaps or overlaps. `col(c).between(a, b)` includes both ends.

The `timestamp` column in this example stores microsecond counts as `uint64`. An Arrow
timestamp column takes `datetime` bounds, aware when the column has a time zone and naive
when it has none.

<!-- docs-test: skip -->
```python
from orcapod import col

hour = 3_600_000_000
first_hour = readings.where(col("timestamp") >= 0, col("timestamp") < hour)
second_hour = readings.where(col("timestamp") >= hour, col("timestamp") < 2 * hour)
one_sensor = first_hour.where(sensor_id=106)  # a range and an equality
```

Ranges, equalities and memberships all must hold, on one column or several, given in one call or across
chained calls in any order: the order never changes the rows, the condition or how it is
saved. Ranges that cannot all hold are kept and read no row. A null meets no range. SpiralDB
applies a range in the scan, so only the window's rows are transferred, and the row cap
counts them. A bound is checked as an equality value is: exactly of the column's Python type
(`int`, `datetime`, `date`), held exactly by its Arrow type (`-1` is refused for an unsigned
column, a microsecond for `timestamp[s]`, a naive `datetime` for a zoned column), never
converted, rounded or clamped. Ranges of strings, binary values, booleans and other
unsupported types are refused. The source also refuses null tests, `!=`, comparisons
between columns, negation of a comparison, and any `|` other than an or of windows of one
column (below).

SpiralDB can use a key range to narrow a scan before applying its filter. A restriction
can fix a leading key prefix by equality, add a range on the next key column, or range
over the first key column directly. Equality bounds support string, binary, boolean,
integer, date and microsecond timestamp keys. Range bounds support integers, dates and
microsecond timestamps. A gap or a condition on a later key column prevents this
optimization. Timestamps in other units still use scan filters.

**Tuples of key values.** Memberships of two columns, `col("probe").is_in(["A", "B"])` and
`col("unit_id").is_in([5, 9, 12])`, keep every combination of the two sets: their cross
product. When `unit_id` is unique only within a `probe` and the rows wanted are
`("A", 5)`, `("A", 9)` and `("B", 12)`, those two memberships also read `("A", 12)`,
`("B", 5)` and `("B", 9)`. `cols(...).is_in(...)` (`orcapod.types`) restricts several columns
together, exactly to a set of tuples:

<!-- docs-test: skip -->
```python
from orcapod.sources import SpiralDBTableSource
from orcapod.types import cols

# A keyed table with the columns probe, timestamp, unit_id and spike_count.
units = SpiralDBTableSource("my-project-123456", "unit_activity", dataset="my_dataset")
wanted = units.where(cols("probe", "unit_id").is_in({("A", 5), ("A", 9), ("B", 12)}))
```

Each tuple holds one value per column, in the order the columns are named. The order of the
columns and of the tuples never counts: `cols("unit_id", "probe").is_in({(5, "A"), ...})`
is the same restriction. Each value follows the rules of `col(c).is_in` (exactly of its
column's type, never `None`, no `-0.0` or NaN); an empty set or a tuple of another length is
refused. It combines with every other condition of `where`, in one call or across chained
calls: `col("unit_id").is_in([5, 12])` after it keeps `("A", 5)` and `("B", 12)`. SpiralDB
reads one point range per tuple over the leading key columns the conditions fix together
(tuples, equalities and memberships, in whatever order `where` was given them): with key
`(probe, unit_id)` exactly the wanted keys are read. With key
`(probe, timestamp, unit_id)` only `probe` is a key prefix. Tuples that share a prefix share
one range. A range on the key column right after the prefix (`col("timestamp") >= start`,
`< stop`; with several bounds, the tightest) narrows each tuple's range too, so only that
window of each wanted probe is read. Without such a range the scan may also filter on the
values each column outside the prefix may hold (`unit_id` in `{5, 9, 12}`), so only those
rows are transferred; a column's filter is left out when the SDK cannot encode its values
or they exceed the scan's shared budget of 512 membership equalities. Either way the whole tuple is matched exactly after the read, on the
values as stored (dates and timestamps by their stored counts), before any `limit`. Only a
source's `where` takes this form (`SpiralDBTableSource`, and `PollingSource`, below);
`filter` refuses it.

**Several windows of one column.** `col(c).in_ranges(rows, by=..., closed=...)` keeps the rows
whose `c` lies in one of several windows; with `by`, each window applies to the rows with the
`by` values its row starts with. The same restriction can be written as an or (`|`) of
ranges of that column:

<!-- docs-test: skip -->
```python
from orcapod.types import col

# A keyed table (session, timestamp, unit_id): events in a few windows of each session.
events = SpiralDBTableSource("my-project-123456", "events", dataset="my_dataset")
windows = [("s1", 1_000, 2_000), ("s1", 5_000, 6_000), ("s2", 0, 500)]
in_windows = events.where(
    col("timestamp").in_ranges(windows, by="session", closed="left")
)
# The same restriction, written as an or of ranges:
same = events.where(
    ((col("session") == "s1") & (col("timestamp") >= 1_000) & (col("timestamp") < 2_000))
    | ((col("session") == "s1") & (col("timestamp") >= 5_000) & (col("timestamp") < 6_000))
    | ((col("session") == "s2") & (col("timestamp") >= 0) & (col("timestamp") < 500))
)
assert same.condition == in_windows.condition
```

`closed` is required and says which ends a window includes: `"left"` (`low <= v < high`,
the usual choice for windows placed one after another), `"both"`, `"right"` or `"none"`; in
the `|` form the operators say it (`>=` with `<` is `"left"`), and every alternative must use
the same ones. Each row is `(*by values, low, high)`, the `by` values in the order the `by`
columns are named; `by` is a set, so naming its columns in another order (with the rows'
values in that order) is the same restriction, and so is any order of the rows. The bounds
are integers, dates or datetimes (float ranges are not taken yet); each `by` value follows
the rules of `col(c).is_in`. Windows of one prefix that overlap, or touch (unless `closed` is
`"none"`), are merged, so two spellings of one union are one condition; one window left is
the plain range. In the `|` form each alternative is one lower bound and one upper bound of
the column, with equalities on the same other columns in every alternative; any other `|`
(different columns, one bound, a membership inside an alternative, an or of equalities, a
nested or) is refused with the reason. Outside a source's `where`, `|` keeps its general
meaning, and `filter` takes it unchanged; `filter` refuses `in_ranges` itself.

When the ranged column is the key column right after the key prefix that the `by` values
(and other conditions) fix, each window of each prefix is one key range: with key
`(session, timestamp, unit_id)`, only the rows inside the windows are read. Up to 4,096
ranges are sent; past that, the windows of one prefix nearest each other are joined, never
two prefixes' windows. The one exception: when the prefixes alone reach that number, each
sends one range over its windows, so as many ranges are sent as there are prefixes. Otherwise the scan filter takes the least low end and the greatest
high end of the windows. Either way, every row is matched exactly after the read, before any
`limit`.

**A join in a job reads only the keys it can match.** A view that joins a small input (a
node's results for a few units, a short list of probes) with a large keyed table would read
every row of the table, although only the rows whose join keys the small input holds can
be matched. In a job, the table is instead read after the small input is complete, with
`cols(...).is_in(...)` over the small input's key tuples:

<!-- docs-test: skip -->
```python
import orcapod as op
from orcapod.sources import SpiralDBTableSource

units = SpiralDBTableSource(
    "my-project-123456", "unit_activity", dataset="my_dataset", max_rows=None
)
job = op.PipelineJob(name="views", database=op.databases.InMemoryArrowDatabase())
with job:
    results = summarize.pod(probes, label="results")  # a few (probe, unit_id) rows
    results.join(units, label="view")
job.run()  # reads only the units' rows of the probes and units in `results`
```

The join's rows, record ids, system tags, source info tokens, hashes and stored rows are
exactly those of a whole read; only the order the join's rows come out in can differ (a join
promises no row order: sort its table, or compare rows as a set). The restriction is an
execution detail. It appears in no hash, saved job, `condition` of the source or
`RunSummary`, and it is combined with the table's own `where()`. The table node's own output
is still the whole table, read only if it is read. A job pushes the keys only in this case:
a `SpiralDBTableSource` with `max_rows=None`, no `limit`, and record IDs that
include the table's primary key and need no extra validation, whose one consumer is a
`Join` of two inputs,
joined on tag columns that are all integers, strings, binary values, booleans, dates or
microsecond timestamps (never floats, whose `0.0` and `-0.0` a join matches), and a small
input of at most 65,536 rows with at most 256 distinct key tuples that can be
represented in a scan restriction. With a finite `max_scan_bytes`, the combined
restriction must name the leading primary-key column, and the source's own
restriction must be empty or already name that column. This preserves the scan
budget check on the original read. In all other cases, the source is read with
its original restriction. To rule it out when diagnosing, turn it off on the
orchestrator: `job.run(orchestrator=op.SyncPipelineOrchestrator(join_key_pushdown=False))`
(or `AsyncPipelineOrchestrator(join_key_pushdown=False)`).

Use `filter` for float ranges. Orcapod evaluates `filter` after the read, treating `0.0` and
`-0.0` as equal and all NaNs as one value ordered after every number. `where` pushes the
condition into SpiralDB, whose IEEE 754 total order puts `-0.0` below `0.0`. For example,
`filter(col("x") >= 0.0)` keeps rows with `-0.0`. SpiralDB would drop those rows if it
applied the same condition. `where` refuses float ranges for now (ITL-1477).

A restriction is not an operator:

- An operator (`Filter`, `SemiJoin`) is a step of the pipeline. It is a node of the
  graph and part of the pipeline's identity: a pipeline with a filter computes something
  else than one without, and its nodes have other hashes and other stored tables.
- A restriction is attached to the source. It chooses which of the source's rows flow and
  changes nothing else: the restricted source has the same `source_id`, `content_hash`,
  `pipeline_hash`, schema and system-tag columns as the unrestricted one, and every row it
  reads is a row of the table with every column, record ID included, as the unrestricted
  source reads it. With `limit=`, the conditions apply before the limit, so a restricted read
  with a limit is not a part of an unrestricted read with the same limit; each matching row
  still keeps its record ID. It adds no node, so a job bound to a restricted source is the
  same job, run over fewer rows.

Use a restriction to work on part of a table (one sensor, one site) with the pipeline you
will later run on all of it: results computed under the restriction are stored under the same
identities and reused by the full run. Use an operator when selecting rows is part of what
the pipeline computes. Restrict on tag (key) columns where you can; a condition on a data
column is allowed.

`where` and `stream.filter` accept the same equality syntax. For float columns, `where`
uses SpiralDB's equality and, for now, refuses a value the column cannot hold exactly.
`where(x=0.0)` selects positive zero only. For now, `where` also refuses `-0.0` and NaN.
ITL-1480 tracks revisiting these refusals. See [Filter](operators.md#filter) for
Orcapod's equality rules. `filter` takes
`label=` (the step's label, as every stream method does), so a column named `label` is written
`filter({"label": "x"})` or `filter(col("label") == "x")`, while `where(label="x")` restricts
that column. Neither takes `None` as a value: both raise `ValueError` and point to
`col(c).is_null()`, a null test that only `filter` takes. The difference is where the
selection lives:

<!-- docs-test: skip -->
```python
from orcapod import col

readings = SpiralDBTableSource(
    "my-project-123456", "sensor_reading", dataset="my_dataset", source_id="readings"
)

# Exploring: the source reads only these rows; no step is added and no hash moves.
explore = readings.where(sensor_id=106, site_id=2)

# The pipeline: the same selection as a step, part of every downstream identity.
kept = readings.filter(sensor_id=106, site_id=2)

# Restrict the read to several sensors and a time window.
late = readings.where(col("sensor_id").is_in([106, 107]), col("timestamp") >= 1_000_000)
```

A filter directly over a source reads every row the source reads (the whole table, or what
the source's own `where` and `limit` select) and then filters them; its condition is never
pushed into the source. `where` returns only matching rows. A pushed predicate can
reduce transfer, while a locally checked membership can transfer nonmatching rows.
For an equality that SpiralDB can push down on a large table, use `where` at the source and
the same `filter` in the pipeline for its identity: the rows are the same, and the restriction rules
above apply to the source. This holds for equalities on integer, string, bytes, bool, date and
timestamp columns, on a source without a `limit`. With a `limit` it does not: the source
reads the first rows that match the `where`, so the `filter` sees other rows than it would
over the source alone (with `limit=2` and sensor ids `[1, 2, 2]`, `filter(sensor_id=2)` alone
keeps one row, the `where` and the `filter` together keep two). On a float column it does
not either when the value is `0.0`: `where` matches by the table system's equality (`0.0`
does not match `-0.0`), `filter` by Orcapod's (it does), so `where` can drop rows the `filter`
alone would keep. For such a value, use `filter` on its own.

<!-- docs-test: skip -->
```python
readings = SpiralDBTableSource(
    "my-project-123456", "sensor_reading", dataset="my_dataset", source_id="readings"
)
one_sensor = readings.where(sensor_id=106)  # or readings.where({"sensor_id": 106})
one_site = one_sensor.where(site_id=2)  # conditions add up
same_site = readings.where(sensor_id=106, site_id=2)  # both in one call
print(one_site.condition)
# sensor_id=106, site_id=2
print(one_site.row_limit)
# None

assert same_site.to_config() == one_site.to_config()
assert one_sensor.content_hash() == readings.content_hash()
job.bind(sources={"readings": one_sensor})  # the slot the unrestricted source fills
summary = job.run()
print(summary.conditions)
# {'readings': Condition.of({'sensor_id': 106})}
print(summary.restricted_source_ids)
# {'readings': 'readings'}
```

(This sample needs a SpiralDB project, so it is not run with the documentation; `job` is a
job built over `readings`, whose slot is named by the source id.)

To restrict on two columns, pass separate equality keywords such as
`readings.where(sensor_id=106, site_id=2)`. Combining comparisons as
`(col("sensor_id") == 106) and (col("site_id") == 2)` raises `TypeError`.
When building a `Condition` to pass to `where()`, combine parenthesized equalities with `&`.

```python
from orcapod import col
from orcapod.types import Condition

try:
    Condition.of((col("sensor_id") == 106) and (col("site_id") == 2))
except TypeError as error:
    print(str(error).split(".")[0])
# Condition has no truth value

both = (col("sensor_id") == 106) & (col("site_id") == 2)
assert both == Condition.of(sensor_id=106, site_id=2)
```

A date or a time written as text is converted explicitly, with the function of its column's
type: `date.fromisoformat` for a date column, `datetime.fromisoformat` for a timestamp
column, with an offset (an aware value) for a column with a time zone.

```python
import datetime as dt

day = dt.date.fromisoformat("2026-11-20")  # a date column
started = dt.datetime.fromisoformat("2026-11-20T09:30:00")  # a timestamp, no zone
recorded = dt.datetime.fromisoformat("2026-11-20T09:30:00+00:00")  # a zoned timestamp
print(Condition.of(day=day, started=started, recorded=recorded))
# day=datetime.date(2026, 11, 20), started=datetime.datetime(2026, 11, 20, 9, 30), recorded=datetime.datetime(2026, 11, 20, 9, 30, tzinfo=datetime.timezone.utc)
```

- **One mechanism.** `where()` adds to the conditions given with `where=` (a mapping or a
  `Condition`) when the source was built (`Condition.combined`), and SpiralDB applies them
  in the scan. If you call `SpiralDBKeyedConnector.scan_batches` directly, its PROVISIONAL
  `where` parameter takes a `Condition`. Use `Condition.of(...)` to wrap a mapping.
  A column already restricted to another value is refused, as is a column the table
  does not have, `None` (a null equals nothing) and
  `where()` with no condition. Everything else of the source is carried over: the pinned
  table version, `limit`, `max_rows`, `max_scan_bytes`, the tags and data-tags, `tags_as_data`, the key
  columns, the source id and the label. The original source is not changed.
- **Set membership.** Use `where(col("sensor_id").is_in([106, 107]))` to read rows
  with any of the named values. You can combine membership with equalities, ranges or
  other memberships. Mapping and keyword values can also be lists, tuples, sets or
  frozensets, such as `where(sensor_id=[106, 107])`. The collection must contain at least
  one value and cannot contain `None`. The equality type and exactness rules apply to every
  member. Duplicate values and value order have no effect on the selected rows or how
  the membership is displayed or saved. On the leading primary-key column, or on a
  later key column with an equality on every preceding key column, Orcapod sends sorted
  exact point ranges in one scan at every list size. Other pushed predicates still apply.
  Float keys and prefixes containing float keys use the existing scan filters while
  signed-zero behavior in point ranges remains unverified. For other memberships,
  Orcapod can send a balanced OR of equalities, with a shared budget of up to 512
  membership equalities. For larger memberships or literals the SDK cannot represent,
  such as `float16` values, Orcapod checks membership locally before applying the limit.
  On an integer, timestamp or date key, it can also push the range from the least to
  greatest member into the scan.
  A wide range can transfer many nonmatching rows. When a locally checked membership
  has no usable range or other pushed predicate, the source may scan the entire table.
  `max_rows` caps matching output rows. It does not cap the rows SpiralDB transfers.
- **A restriction that plans no key range.** When nothing in the restriction fixes or
  bounds the table's leading key column, SpiralDB has no key range to read: it scans the
  whole table and filters it. Before such a read starts, the source checks SpiralDB's
  estimate of the planned scan against `max_scan_bytes` (512 MiB by default, the
  service's budget for one request) and raises `SpiralDBScanTooLargeError` (a
  `SpiralDBReadTooLargeError`) above it, naming the leading key column. Fix that column by an
  equality or a one-value membership, or bound it by a range; pass
  `max_scan_bytes=None` to the source for an intended full scan. When SpiralDB gives
  no estimate, the read goes on with a `SpiralDBScanEstimateWarning`. A keyed table
  plans no splits today, so SpiralDB gives no estimate for it: such a read warns and is
  never refused. A read with a key range, an unrestricted read (`max_rows` governs it)
  and `head()` are not checked.
- **A table too large for one scan.** SpiralDB answers each read request within a
  memory budget (512 MiB). A keyed table written in many writes over overlapping keys
  can need more than that for one scan of its wide columns, even when the table is
  smaller: SpiralDB then refuses the read (`Scandal:BudgetExceeded`), often after handing
  out some rows, or before any row, while it plans a scan of many key ranges. A scan of
  the key columns alone, and a scan of a few keys' full rows, stay far below the
  budget. So every read is one scan first, as before; when SpiralDB
  refuses it for its budget, the source switches to a *key-planned read*:
    1. One scan of the key columns, with the conditions of the restriction on key
       columns applied by SpiralDB (all keys for a restriction on data columns only).
       When SpiralDB refuses it, its key ranges are read in two halves, each halved
       again when refused, down to one key range a request.
    2. The matching keys, in key order, are split into pieces: each piece holds keys of
       one value of the leading key column, at most a piece size (1,024 keys at first).
    3. Each piece's full rows are read by one scan of its key range, with the whole
       restriction applied, data columns included; a membership of key columns keeps
       only the values the piece's keys hold, so a smaller piece asks SpiralDB for
       fewer key values. A restriction on a later key column
       whose rows share one leading value is one narrow key range.
  The refused read goes on after its last row, at the same table version, so no row
  is repeated or left out. A piece SpiralDB refuses goes on after its last row,
  halved; another failure of a piece is retried twice. When one key alone is still
  refused, the key scan is refused for one key range, or a piece keeps failing, the read raises `SpiralDBKeyPlannedReadError`
  naming the table and the key or the piece: a read never ends incomplete as if it
  were complete. After a refusal the table is marked in memory, by its SpiralDB table
  id, with the piece size that read: every later read of that table in the same
  process, by any source object, takes the key-planned path at once, except a read of
  key columns only, which stays one scan. A table whose key column takes no key range
  (a float, for example) is never marked: the refused read raises
  `SpiralDBKeyPlannedReadError` and later reads stay one scan. The mark is in no
  hash, identity, configuration or saved job, and a new process starts with none. The
  rows, their hashes and record IDs are those of one scan.
  A key-planned read warns as above, with a `max_scan_bytes`, whenever one scan would:
  when the restriction leaves the leading key column free. The layout that reads
  fastest puts the selective key columns first in the key: a restriction on them is a
  key range from the start. Writing a table in fewer writes over disjoint keys (each at
  most 512 MiB, SpiralDB's limit for one write) lets SpiralDB read it in one scan.
- **The first rows of a large table.** On such a table SpiralDB's work for a request
  grows with the rows it asks for, and a large enough table refuses even the scan of its
  key columns. So a read of the first rows (`limit=` with no `where=`, and `head()`)
  does not start with the key-planned read: it asks SpiralDB directly for the first `n`
  rows, in batches of at most `n` rows. When SpiralDB refuses a request for its budget,
  the next request asks for half as many rows and goes on after the last row read, at
  the same table version, so no row is repeated or left out. When even a request of one
  row is refused, the rest is read in key-planned pieces that stop at `n` rows, after
  the last row read, where SpiralDB reads the scan of the first `n` keys; when it
  refuses that too, the read raises `SpiralDBScanTooLargeError`, naming the table, the
  limit and the rows read before the refusal (a smaller limit may still read). A key
  column that takes no key range (a float) cannot go on after a row read: there the read
  raises at once. Where SpiralDB refuses even a request of one row and a scan or a piece
  of one key, the read raises `SpiralDBScanTooLargeError` (naming the table, the limit
  and the rows read) and no read gets past it: that needs a change on SpiralDB's side.
  Such a read neither uses nor sets the table's key-planned mark. `limit=` with `where=`
  reads as described above, and so does an unrestricted read that only `max_rows`
  bounds.
- **Exact values.** An integer column takes a Python `int`, a float column takes a Python
  `float`, a date column takes a `datetime.date`, and a timestamp column takes a
  `datetime.datetime`. A float column without a logical type also takes a Python `int`.
  A timestamp column with a time zone takes an aware `datetime`.
  A timestamp column without a zone takes a naive `datetime`. To use a NumPy scalar,
  call `.item()` first. For float equality, `where()` currently raises `TypeError` at the
  call if the column's Arrow type cannot hold the value exactly. For example, on a
  `float32` column, `where(x=0.5)` is valid and `where(x=0.1)` raises. ITL-1480 tracks
  revisiting this refusal. Lists and structs take no condition.
- **The table system's equality.** Each equality or membership value uses SpiralDB's
  own equality. For a float column,
  `0.0` does not select the `-0.0` rows (seen on the service, not documented by it). An
  equality or membership containing `-0.0` or a NaN raises `TypeError` and points to
  `filter`. SpiralDB matches
  them by their bits, while Orcapod counts `-0.0` equal to `0.0` and NaN equal to NaN, so
  the rows read would depend on which of two equal values a condition kept. ITL-1480 tracks
  revisiting the float refusals. SpiralDB cannot compare a `float16` column, so Orcapod reads the rows the
  other conditions select and compares them itself, by the same rule and before `limit`. To
  select rows by such values as Orcapod matches them, filter
  inside the pipeline (`Filter`). An infinite value is saved as `{"float": "inf"}` or
  `{"float": "-inf"}`, since JSON has no such number.
- **One restriction per source identity in a pipeline.** Restrictions are equal by statement.
  On an integer column, `t >= 3` and `t > 2` select the same rows but count as two
  restrictions. A restriction leaves the `source_id` and `content_hash` unchanged. Each
  call to `where()` returns a new source object. Call `where()` once and reuse its result
  when several parts of the pipeline need the same restriction. Distinct source objects
  with the same content hash raise `InconsistentSourceError` even when their restrictions
  are equal. The separate one-restriction check looks through projections, operator
  chains and live source wrappers. It rejects different restrictions on the same source,
  including a restricted and an unrestricted read. Give each window its own `source_id`
  to use both in the same pipeline. These checks run at construction, compilation,
  binding and the start of each run.
- **With `limit=`.** A source built with `limit=n` reads the first `n` rows that match, in
  key order: the conditions are applied first.
- **Conditions as values.** Equality compares the columns, operators and values in any
  order. Values of different types differ (`1`, `True` and
  `1.0`); floats compare as Orcapod matches them (`0.0` equals `-0.0`, NaN equals NaN); an
  aware `datetime` is its instant, so one instant written in two zones is one value, and the
  two 01:30 of a daylight-saving overlap (`fold`) are two. This equality decides whether two
  restrictions are one restriction (for the one-restriction rule above); it does not decide
  which rows a source returns.
  `str(condition)` (or `condition.text()`) reads `sensor_id=106, site_id=2`, and
  `condition.equalities` maps each column to its value. A `Condition` has a Python hash,
  consistent with that equality, so it can be a dictionary key or a set member; it never
  enters an Orcapod source or pipeline hash.
- **Recorded.** `RunSummary.conditions` maps the slot of each source read under a condition
  to its `Condition`, `RunSummary.limits` the slot of each source read with a `limit=` to the
  limit, and `RunSummary.restricted_source_ids` every such slot to its source id; the
  summary shows them in alphabetical order by slot name or direct source label
  (`spikes (spikes): where unit_id=106, limit 3`). A saved job records them in
  the source's config, and a loaded job reads with them. A slot's new restriction need
  not match its previous one: a restricted source fits the slot of the unrestricted one, and
  `bind` does not compare the two. But a bind after which two slots would read one source
  identity under different restrictions is refused before any binding is replaced (one
  restriction per table, above). A slot keeps one entry: a slot bound to a stream over two
  restricted tables (a `semi_join` of two restricted sources) reports one condition and one
  limit, those of the first table found (a known limit, ITL-1293), although every check reads
  both.
- **No cache over a restriction.** `CachedSource` (and `source.cached(...)`) refuses a
  restricted source with `ValueError`, naming the restriction: a cache keeps the table's rows
  under the table's identity, which a restriction is not part of, so a restricted read would
  be read back as the whole table by every cache of it. Cache the unrestricted source, or read
  without a cache. For the same reason an operator node that caches (`CacheMode.LOG` or
  `CacheMode.REPLAY`) is refused when a source feeding it is restricted: its cache is kept
  under the node's identity, so a log written from a restricted read would be replayed for
  another restriction or none. The `ValueError` names the node and each restriction, and is
  raised when both are known, before anything is read or written: when the cache mode is set
  over a restricted source, when `bind` binds a restricted source under a caching node, or
  else when a run starts. Use `CacheMode.OFF` there, or read the unrestricted source. A
  function node stores its results row by row and is not concerned.
- **Under an aggregation.** A `GroupBy`, `Batch` or `MergeJoin` below a restricted source
  builds its groups from the rows the restriction lets through. That is allowed (each
  aggregated row lists its members), and a job run issues one
  `RestrictedAggregationWarning` listing each source and step in alphabetical order by slot
  name or direct source label, then by step label.
- **Stored rows stay.** A run over a restricted source deletes nothing: a job node shows the
  rows of its current run, and `node.as_source()` reads the latest stored row per lineage.

`where()` copies the source and applies the restriction to the copy. ITL-1219 tracks exposing
the two steps separately and extending restrictions to other source types.

**Running again.** A run first checks the source: when the table has a newer version (rows
added since the source was built or last checked), the source reads that version from then
on, and the job's nodes below it run. The added rows are new keys, the only rows computed;
the rows already seen are reused. With nothing added, a second run computes nothing. A
source given `asof=` keeps its version: build a new source to read a later one.

**Key columns as data.** A function pod never receives a tag, and in a time-series table the
time is part of the key, so it is a tag. `tags_as_data` also offers named key columns as data
columns, copied as each batch is read (so the source still reads no rows when built, and
`limit=`, `where=`, `max_rows` and the notebook preview work as before). The tag keeps its
name; you name the copy, which comes after the table's data columns, with the key column's
type, never null:

!!! warning "Provisional"
    `tags_as_data` may change or be removed in a later version. When in doubt, start
    with a data-tag at the source, or start with data and promote it to a data-tag
    if needed. How to promote a plain tag to a data-tag is still being designed.

<!-- docs-test: skip -->
```python
readings = SpiralDBTableSource(
    "my-project-123456",
    "sensor_reading",
    dataset="my_dataset",
    tag_only_columns=True,
    tags_as_data={"timestamp": "reading_time"},
)
per_sensor = readings.group_by(["sensor_id", "site_id"])
print(per_sensor.keys())
# (('sensor_id', 'site_id'), ('temperature', 'reading_time'))
```

The example table is keyed by `sensor_id`, `site_id` and `timestamp` and stores `temperature`.
`per_sensor` has one row per sensor and site. `group_by` orders the members by `timestamp`,
the only tag outside the group key. It drops the `timestamp` tag and keeps its copy as the
time-ordered `reading_time` list. Grouping by `sensor_id` alone would order the members by
`site_id` and then `timestamp`, so time order would hold only within a site.

The copies are data columns, so they are part of the schema, the `content_hash` and the
`pipeline_hash`; the mapping itself is part of the `content_hash` too, because two mappings
can give the same schema while the copy holds different values. The `source_id` and every
row's record id are the same as without the option. Compared with
`DerivedSource(readings, tags_as_data=...)`, which reads the whole table as soon as its schema
or rows are asked for (building a job asks for the schema), the option keeps a Spiral source,
whose schema is known without a scan.

**Known limitations.**

- Each row's key is hashed with one call, about 0.2 ms per row (about 18 s per 100,000
  rows), in addition to about 0.1 ms per row to build the row.
- A job keeps its rows in memory (see the row cap above).
- Only equality on column values can be pushed down; there is no key range, no column
  selection (use `SelectDataColumns` after the source), and no polling for new rows within
  one run.
- A table that has only its key columns (for example one never written to) has no data
  column and cannot be a source.

#### A restriction that defines a source

A restriction usually only chooses which rows one run reads, and publishing a job
(`PipelineRepository.publish`) leaves it out. Sometimes the restriction is what a source
is: a dataset defined as some rows of a larger table, with a name of its own. Say so with
`restriction_defines_source=True`; it needs a `source_id` (the dataset is not the table,
so it does not take the table's name) and a `where=` or a `limit=`:

<!-- docs-test: skip -->
```python
calibration = SpiralDBTableSource(
    "my-project-123456",
    "sensor_reading",
    dataset="my_dataset",
    where={"site_id": 2},
    source_id="calibration_readings",
    restriction_defines_source=True,
)
one_sensor = calibration.where(sensor_id=106)  # a run restriction on top
```

A publication keeps the defining restriction (`where=` and `limit=` given when the source
was built) and leaves out the conditions a later `where()` added, so a job over
`one_sensor` publishes `calibration` as it was built. The source's saved configuration holds
the definition apart (`defining_restriction`), and `restriction_defines_source` reads the
flag. The definition is still part of no hash: the given `source_id` is what tells this
dataset apart from the table.

When `limit=` is part of the definition, the first rows matching that definition form
the dataset. A later `where()` raises `ValueError` because filtering before the limit
could select rows outside that dataset. Use a downstream `Filter` to select rows from
the defined dataset as part of the pipeline.

#### The schema of a Spiral table

SpiralDB reports every column as nullable, key columns included, and every field of a struct
column too, whatever nullability the data was written with; and it keeps no Arrow metadata
(except a Vortex encoding's, see [below](#columns-stored-in-a-vortex-encoding)).
Orcapod therefore reads each table with a schema that is recorded in one more table of its
dataset, `__orcapod_schemas__`: a row per table, with its column names, types, nullability at
every depth and metadata. The name is reserved, and listings leave it out.

- **A recorded table** is read with exactly that schema. A non-nullable column has the type
  `T`, so a function pod can take `x: float`. Every batch read is checked: a null in such a
  column raises `NullInNonNullableColumnError` naming the table and the column, so a wrong
  record never hides a null.
- **A table that disagrees with its row** is refused with `TableSchemaError`, which names both
  sides: other columns or types, other key columns, another name. The row belongs to the
  table's id, so a table dropped and created again is not read with the old row. An older
  version (`asof=`) whose columns differ from the row is refused too.
- **A table that is not recorded** (its dataset has no `__orcapod_schemas__`, or no row for
  it) reads as SpiralDB reports it: every column has the type `T | None` and no metadata, and
  a function pod must accept `None` (`x: float | None`). `UnrecordedTableSchemaWarning` says
  so, usually once per table and process (threads reading it at the same time may each
  show it; once shown, it is not shown again).
- **A record that is not complete** is refused: the last row written says for which project
  and dataset, how many tables, and a digest of their rows. When it is missing or does not
  fit, every read that opens a table of the dataset raises `TableSchemaError`, and so does a
  schema table that cannot be read. A connector's table handle that has already read one
  version keeps the schema it read it with, and so does a `SpiralDBTableSource`: it reads
  the record when it is built and at each check, and refuses every read after a check that
  raised `TableSchemaError`, until a check accepts the table again.
- **Joins are type strict.** A key column that is `T` in a recorded table and `T | None` in one
  that is not is an error, not a conversion.

**An intended column change.** Opening a table never records its schema. When a table
gains columns on purpose outside Orcapod (a program writes it with the SpiralDB SDK
directly), every read of it is refused (`in the table but not recorded: [...]`) until its
row is recorded again, explicitly, through a plain (not writable) connector:

<!-- docs-test: skip -->
```python
from orcapod.databases import SpiralDBKeyedConnector

with SpiralDBKeyedConnector("my-project-123456", dataset="default") as connector:
    added = connector.record_table_schema("units")  # e.g. ["quality"]
```

`record_table_schema` accepts only added columns: every recorded column must still be in the
table with its type and Vortex encoding, in the same relative order, and the key columns and
the table's name must be those of its row. The recorded columns keep their nullability and
metadata; an added column is recorded as SpiralDB reports it, nullable (`T | None`), so the
table's schema, and with it the hashes of its sources, change, as for any other change of a
source's schema. It writes the table's new row and a completion marker that fits every row,
and leaves the other tables' rows as they are. When the columns already match it writes
nothing and returns an empty list. A removed, retyped, re-encoded or reordered column, a key
change, a renamed table, a table with no row (a table gets one when
`SpiralDBTableSource.create` makes it, or when its dataset is migrated) and a record that is
not complete are refused with `TableSchemaError`, and nothing is written. The one recorded
schema still reads every version, so a version written before the change (`asof=`) is
refused after it. Keep one writer of a dataset's schema table at a time (this call,
`SpiralDBTableSource.create`, the migration script): writers in one process wait for each
other, writers in several processes do not. After writing, the call reads the schema table
again and raises `TableSchemaError` if another writer broke its completion marker at the
same time; the dataset is then refused until its rows and marker fit again, and no
supported step repairs that yet.

The schema is part of a source's `pipeline_hash` and `content_hash`. So a table that becomes
recorded with non-nullable columns gets other hashes, as do the nodes built on it: they compute
again, and nothing stored is changed or deleted.

**Tables written by an Orcapod release on pyspiral** kept this in the table's own metadata,
which spiral-sdk does not read. Until their dataset is migrated they read as not recorded.
`scripts/migrate_spiral_schemas.py` migrates a dataset once: it records for every table the
schema that release read it with, so schemas, hashes and source ids stay the same
([the steps](https://github.com/metamorphic-labs/orcapod-python/blob/main/RELEASING.md#migrating-a-spiraldb-dataset-from-pyspiral)).

#### Columns stored in a Vortex encoding

SpiralDB entry references are provisional as a whole in 0.4.0, so `orcapod.SpiralDBEntry`
and its fields, `read()`, `scan()`, `prefetch`, the trusted-service rule for automatic
sign-in, `SpiralDBUntrustedServiceError`, `SpiralDBEntryMissingError`,
the entry cache and its limits, and the `orcapod.spiraldb.entry` value hash and stored
identity may change in a later release.

SpiralDB can store a column in an encoding of its own, such as `vortex.turboquant`, a lossy
quantized form of a float vector. SpiralDB reports such a column with its encoding's Arrow
extension name and parameters on a field. `spiraldb_entries.encoded_columns` finds
these encodings on top-level fields and inside nested fields. For supported layouts,
Orcapod presents the whole column as **references**, one per row.
Dictionary-wrapped Vortex encodings raise `TableSchemaError` when opening the source.
A source scan can select rows and
read the other columns without transferring or decoding the encoded values. A function
that needs the original Arrow representation can read just the entry it needs.

- The column keeps its name and position, and its type is `orcapod.SpiralDBEntry` (Arrow
  extension `orcapod.spiraldb.entry`), never null. A struct column with an encoded field
  becomes one reference column: the reference names the whole struct column, because
  Orcapod puts no logical type inside a struct field.
- `SpiralDBTableSource._with_references` and `spiraldb_entries.reference_column` build
  the locator from the table's id (`table_id`), the exact snapshot the source read
  (`version`), the row's primary-key values (`key`), the column name (`column`), and
  the SpiralDB service address (`service`, such as `https://spiral.example.invalid`).
  The locator holds no credentials. The entry it names may itself hold a null.
- The scan does not read the encoded columns. Every other column, and every record ID, is
  read exactly as from the same table without them.
- `entry.read()` returns the entry: a `pyarrow.Table` of one row and one column, the value
  as SpiralDB stores it, with its encoding's extension name and parameters on the field.
  It reads the table by its id at exactly the reference's version, so it returns the same
  value whenever it is called. While the process still holds an entry it hashed or read
  (a value is held up to a budget of 512 MiB, least recently used first), it is not read
  again; otherwise it is read again at that version. The table returned is yours:
  changing it changes nothing the process holds. `entry.scan()` returns spiral-sdk's
  own scan of that one key and that one column, to use the SDK's functions on it. Both
  take an optional `client` (a `spiral.Client`); without one they connect to the
  reference's service address and sign in as spiral-sdk does (the `SPIRAL_*` environment
  variables, or a saved `spiral login`), and never ask a person to sign in. A read through
  a given `client` always goes to SpiralDB and computes no hash, and entries are held per
  sign-in.
- A reference's service address is data, and can name any host. Without a `client`,
  Orcapod signs in only to an address this process reached through a `SpiralDBKeyedConnector`
  or a SpiralDB source it built (compared without regard to the case of the scheme and
  host, a default port or a trailing `/`). Reading, scanning or hashing a reference to
  any other address raises `orcapod.errors.SpiralDBUntrustedServiceError` before a client
  is made or a credential taken (`SpiralDBEntry.prefetch` included): build a source of
  that service first, or pass a client of it (`entry.read(client=...)`). A process forked
  from one that reached an address trusts it too, as the same program with the same
  credentials, but holds none of its parent's clients or entries. The address check controls
  where Orcapod uses the worker's sign-in. Accept references only from producers you trust
  to select data the worker can read, including the table, version, key, and column.
- When the version no longer holds a row with the key, or the table or that exact
  version no longer exists, `spiraldb_entries.read_entry` and
  `spiraldb_entries.cached_content_hash` raise `orcapod.errors.SpiralDBEntryMissingError`
  (a `LookupError`) naming the reference. Reads require the exact version.
  `entry.scan()` raises it only when the table or the version does not exist: the scan
  is lazy, and for a key the version does not hold it yields no row, which its caller
  must handle. `spiraldb_keyed.connector.open_table_version` checks that the SDK
  returned exactly the requested version, since the SDK can resolve a version cutoff
  to a different snapshot. A transport or sign-in failure propagates through
  `read()`, `scan()` and hashing.
- A function pod over the source receives `SpiralDBEntry` objects, and can return one: it is
  stored as the reference. An encoded column cannot be a tag or key column, and `where`
  cannot name it.

<!-- docs-test: skip -->
```python
import orcapod as op
from orcapod import function_pod
from orcapod.sources import SpiralDBTableSource

# The encoded cells and their block_0, norms, and count fields must be non-null.
# "rate" is a nullable plain column.
items = SpiralDBTableSource("my-project-123456", "items")


@function_pod(output_keys=("first_norm", "count"))
def summarize(
    vector: op.SpiralDBEntry, embeddings: op.SpiralDBEntry, rate: float | None
) -> tuple[float, int]:
    vector_value = vector.read().column("vector")[0].as_py()
    embedding_value = embeddings.read().column("embeddings")[0].as_py()
    if vector_value is None:
        raise ValueError("vector must be non-null")
    if embedding_value is None:
        raise ValueError("embeddings must be non-null")
    block = vector_value["block_0"]
    if block is None:
        raise ValueError("vector.block_0 must be non-null")
    norm = block["norms"]
    if norm is None:
        raise ValueError("vector.block_0.norms must be non-null")
    count = embedding_value["count"]
    if count is None:
        raise ValueError("embeddings.count must be non-null")
    return norm * (1.0 if rate is None else rate), count


summaries = summarize.pod(items.select_data_columns(["vector", "embeddings", "rate"]))
```

This sample needs a SpiralDB service. The test suite runs it against a fake SpiralDB
(`test_the_documented_sample_runs` in
`tests/test_core/sources/test_spiraldb_table_source_encoded.py`).

##### Entry identity and provenance

`LogicalSpiralDBEntry.get_arrow_extension_type` declares the logical type identifier.
It consists of the extension name `orcapod.spiraldb.entry` and the extension metadata
`{"value_hash":"spiraldb_entry_v1","version":1}`. The metadata version identifies the
logical type's storage and hashing contract. The locator's `version` identifies a
SpiralDB table snapshot.

`spiraldb_entry_type.entry_content_hash` builds a fresh Arrow table of one row and one
column from the value returned by spiral-sdk. Its field is named `entry` and keeps
the original field's type, nullability and metadata, including the Vortex extension name
and parameters. The table has no schema-level metadata from the original scan.
`starfix_digest.digest_library_value` computes the strict Starfix digest with metadata
and ordered fields, so value bits and nested struct field order count. The resulting
`ContentHash` is labelled `spiraldb_entry_v1`. The table ID, snapshot version, key,
original column name, and service address are all excluded from the preimage.

The snapshot version fixes where to read the entry. Excluding it lets unchanged
content retain its hash when `SpiralDBTableSource.check_for_new_data()` moves the pin
to a newer version. The key locates the row. Excluding it lets equal content in different
rows share a value hash. A function pod can reuse a stored result when the rest of its
cache key also matches, including plain inputs such as `rate`. If the result depends
on a locator field such as `entry.key`, pass that locator field as a separate plain input
so it participates in cache lookup.

The default source ID names the table as described under [SpiralDB tables](#spiraldb-tables).
Its table ID is the same ID stored in `entry.table_id`. The record ID names the row
within that source. `SpiralDBTableSource._key_tokens` and
`spiraldb_entries.reference_keys` both use `stream_builder.row_identifiers`.
By default, the record ID and `entry.key` are the same canonical JSON string of the
primary-key values in key order. If you give `record_id_columns`, the record ID uses
those columns and `entry.key` still uses the table's primary key. A `date64` primary
key must be at midnight to form a reference. A sub-day component raises
`RowIdentifierError` when the source reads the row.
`SourceStreamBuilder._attach_provenance` supplies the row's provenance and
`arrow_utils.add_source_info` appends the column name. Each reference column has a
source-info token of the form `<source_id>::<record_id>::<column>`. These identifiers
preserve provenance even when two entries have identical content hashes.

##### When entry content is read

Hashing needs the content, so a job first reads the entries it is
about to hash, together: one SpiralDB scan per table version for the rows a function node
takes at once (all its input rows on the synchronous path and in a load-only run,
`run(load_only=True)`, on either path; when an asynchronous run executes, the rows that
have arrived, at most 256 at a time, so 257 rows waiting in one version take two scans,
of 256 and 1 keys), and hashes those rows from what that scan read. The
bound is per function-node batch, not per batch a source reads. The references a
function returns are read the same way before its results are recorded (each result's
hash is part of its record): one scan per table version for the results a node holds at
once. Synchronous runs can hold up to 256 results under `continue`. Under `fail_fast`
or for a function that takes an invocation context to deliver side effects, a synchronous
run finishes one row before computing the next. An asynchronous run reads up to 256
results that have arrived under either policy. Under `fail_fast`, this can include
results computed beside a failing one. A synchronous run reports a row's end after
hashing its result and submitting its record. An asynchronous run hashes the result,
reports the row's end, submits the record, and sends the row downstream. A node whose
inputs hold no reference takes its rows one by one, as before. The entries read also
stay in a cache for the process, per sign-in (up to a
million hashes and 256 MiB charged for them, and 512 MiB of values, least recently used
first; each charged its key, its missing reason or its bytes with their field metadata).
An entry that is no longer held is read again on its own, at its version, when it is
hashed outside such a batch or read; when the process's sign-in cannot be told apart,
nothing is kept after the batch. Building the source, a plain read (`as_table()` or
`iter_data()`), a default `head()`, and the notebook preview read no entry content.
A call that explicitly requests row content hashes can fetch entries to compute them.
For `head()`, including `head(all_info=True)`, this applies only to the displayed rows.
Sorting held rows and filtering a preview select those rows before hashing.
`head(0)` fetches no entry content even when row hashes are requested.
`SpiralDBEntry.read()` fetches on a value-cache miss. `SpiralDBEntry.scan()` plans an
SDK scan whose content is read when consumed.

Entries are kept per sign-in as Orcapod sees it when a read starts and ends: the
environment and the saved login. What a batch read serves only that sign-in: after a
change, an entry is read again under the new one. A kept entry is served without asking
the service again (a table version never changes), so a change of permissions under the
same sign-in is not seen while the process keeps it. Changing the sign-in while reads run in other threads of
the same process is not supported: spiral-sdk does not say which sign-in a client used, so
a read that saw the sign-in change and change back could keep what it read under the
earlier one.

In a job, an entry that cannot be read (`SpiralDBEntryMissingError`) fails its own input
row, under the node's error policy (`continue` records it and goes on; `fail_fast` stops
the run); so does a returned reference whose entry cannot be read. Any other error (a
failed scan, a refused service address, a reference to a column the table's version does
not have, which concerns that reference only) stops the run, whatever the policy: for an input,
at the first row whose hash needs that entry, with the column named; for a returned
reference, at the row whose result names it. The run keeps results recorded before it
stops. On the asynchronous path, results reach the recorder in arrival order, so an
earlier input row can still be computing when a later row stops the run.

**A source over references needs a source id.** A source built from a table, rows or
Python values that hold `SpiralDBEntry` references (an `ArrowTableSource`, `DictSource`,
`ListSource` and the like), also inside a list, has no default source id, because the
default hashes every value, which would read every entry: give it a `source_id`. The error
names the columns.

**A reference lives in a column of its own.** A `SpiralDBEntry` is supported as a column's
type, and inside `list[...]` there. It is refused anywhere else: as a field of a dataclass,
a pydantic model or an `orcapod.dataclass` (at any depth, also in a list field), raised
where the class is declared for a source or a function pod
(`NestedTypeNotStorableError`, a `ValueError`); as a dict key or value or a tuple field,
as any logical type there; and inside an Arrow struct or map column, raised when the source
is built (`InputValidationError`). A class is stored and hashed as its fields are stored,
so a reference inside one would be hashed by its fields, not by its entry's content.

Using a reference issues [`ProvisionalHashWarning`](arrays.md#provisional-value-hashes). Any
other stored extension type that is not a Vortex encoding is still refused when the source
is built (`InputValidationError`).

### `CachedSource`: a record id names one row

A `CachedSource` (`source.cached(cache_database=...)`) keeps every row its wrapped source
ever delivered: a row later removed from the source stays in the cache. A record id names
one row, so the cache never takes a second, different row under a record id it holds:

- **The same row again** (same record id, same content) is the normal case: nothing is
  written.
- **A row under a new record id** is added.
- **A changed row under a record id the cache holds** is refused, with
  `CachedSourceChangedRowError`. The refusing cache writes none of the delivery and
  presents no rows. The job fails without storing results from the run. The error names the
  source id, the first five record ids concerned and how many rows changed. "Changed" means
  any stored value of the row differs: a tag, a data column, a system tag or a source-info
  token.

Nested caches check each delivery against the rows they already hold. The enclosing
cache uses the inner cache's actual readback, so an inner cache may commit its accepted
delivery before an enclosing cache refuses its own. A derivation that assigns record ids
by position uses its origin cache's database read order.

Use a new `cache_path` or cache database for changed data. With an automatic cache path,
giving the source a new `source_id` also selects a new cache.

A cache table can still come to hold two different rows for one record id: two processes
that both checked their delivery before either wrote, or a table written by hand. Such a
cache is refused on read when the stored schema identifies the generated record-id
column. The `CachedSourceChangedRowError` names the source, the first five conflicting
record IDs and the count. The check runs on sync and async jobs, `as_table()`,
`iter_data()`, `run()`, nested cache reads and `head()`. The head reads only the record
IDs and hashes for this check, and the notebook preview displays the error. Rebuild a
conflicted cache from the source in a new cache. Identical duplicate rows are accepted.
If the writer's field order is unavailable, the read continues without the conflict
check. A physical read such as `get_all_records()` refuses a conflicting snapshot.
Calls such as `as_table()` and `head()` can still reuse rows the source already holds
while its wrapped source is unchanged.

The caches of one job are checked one by one. When two cached sources feed a job and one
is refused, the other may already have added its own new rows to its cache; the run fails
and no result of it is stored.

The rule is the same for every wrapped source, whatever its record ids are made from:

| Record ids | Accepted | Refused |
|---|---|---|
| Key columns (`record_id_columns=["subject", "session"]`) | the same rows in any order, a row under a new key, a missing row | another value under a key the cache holds |
| Position (no key columns) | unchanged content at every delivered position the cache holds, plus any rows at new positions | an edit, reorder, insertion or removal that changes the content delivered at a cached position |

Each cached row also records when the cache wrote it, in the stored column
`__recorded_at` (a UTC timestamp). It is bookkeeping of the cache table only: no read of the
cached source presents it, and it is part of no record id, source-info token or hash. A row
delivered again keeps its first write time. Nothing selects rows by it
today.

The cache database must support the `__recorded_at` timestamp type (`timestamp[us, tz=UTC]`).
SQLite lacks this support, so constructing a cached source with a SQLite cache raises
`UnstorableColumnError` (ITL-1766).

### `DerivedSource`

A `DerivedSource` is a source whose rows come from something Orcapod already has: another
source, or a node of a job. It has two uses. It is [provisional](#provisional-sources) in both
forms: its identity may change in a later release.

**Reading a job's results.** A `DerivedSource` reads the stored results of a node of a
[`PipelineJob`](function-pods.md#pipelinejob-database-backed-cached-execution) that has run
and presents them as a new source. You get one by calling `as_source()` on the node, for
example `job.bmi.as_source()`. This is useful for chaining pipeline stages: run a
job, then use one of its outputs as the input of a new pipeline.

The default source id includes the job's name and the node's content hash, for example
`derived_v1:analysis/nightly:content_hash_v1:<hex>`. Job name components are joined with `/`.
A missing or empty job name, or a name component containing `/` or `:`, requires an
explicit `source_id`. Jobs with the same name and node content hash get the same default
id across databases.

The origin's stored tables keep their provenance. The derived source creates one system-tag
pair from its own source id and the row's folded upstream system tags. Every data column
gets a fresh source-info token from that pair. This also lets a source derived from a
`Join` or `MergeJoin` bind to a new job as a source with one pair.

When a node has stored several versions of the same input lineage, the default is to read
the most recent readable version. A function node breaks recording-time ties by the greater
result UUIDv7. Rows that still tie are refused. The error gives the lineage fold and
both candidates' stored row indices, recording times, and result IDs when available:

- an operator's rows of one lineage with one recording time, as can happen when one batch
  repeats those tags;
- a function's rows of one lineage that share both the recording time and the result id
  (one result stored for two versions of the lineage in the same instant).

Older rows of other lineages still appear. Other selection rules are planned. A nonempty
origin read must supply complete, non-null source/record pairs.

With the default lineage-based record IDs, a
`CachedSource` over `node.as_source()` refuses the entire delivery with
`CachedSourceChangedRowError` if a newer stored result changes a lineage the cache already
holds, so use a new cache path for the updated results.

**Discovering results in a database.** Use `discover_function_results(database)` when
you have the database and want to find its stored function results. Each entry identifies
the pipeline, function and node content hash, and exposes the stored table paths and
tag and data Arrow schemas. Opening an entry returns a provisional `DerivedSource` you can pass to another
job. Discovery reads the current layout and data context. It needs access to both the
pipeline records and the function results and performs no writes or computation.
Discovery recovers the pipeline name relative to the database view. A job named
`"daily"` written through `database.at("shared")` is named `daily` from that view
and `shared/daily` from the root. Use the same database view as the job to recover
the identity of `node.as_source()`. Pass `entry.as_source(pipeline_name="alias")`
to open it under a surrogate name. A surrogate changes the source ID, content hash
and provenance values that contain the source ID. A job with no enclosing pipeline
folder is listed with `pipeline_name=None` and needs a surrogate to open.
For a job that used a separate result store, pass its `result_database=` as well.
Discovery relies on the stored field declarations, including Arrow types, nullability
and data-tag markers. It uses exact table paths from in-memory, Delta on POSIX or
cloud storage, SQLite, PostgreSQL, and writable keyed SpiralDB databases. Discovery
refuses connectors whose listing only exposes sanitized names.
The original job's database must also support writing its result schema.
A discovered source shows the rows committed when it is first read. To see rows the
original job commits after that first read, call `discover_function_results` again and
open a new source from the returned entry.

```python
from tempfile import TemporaryDirectory

from orcapod import PipelineJob, discover_function_results, function_pod
from orcapod.databases import DeltaTableDatabase
from orcapod.sources import DictSource


@function_pod(output_keys=["meters", "kilograms"])
def to_metric(centimeters: int, grams: int) -> tuple[float, float]:
    return centimeters / 100, grams / 1000


with TemporaryDirectory() as directory:
    job = PipelineJob(name="measurements", database=DeltaTableDatabase(directory))
    readings = DictSource(
        [
            {"site": "north", "sample": "a", "centimeters": 160, "grams": 900},
            {"site": "south", "sample": "b", "centimeters": 180, "grams": 1200},
        ],
        tag_columns=["site", "sample"],
        tag_only_columns=True,
        source_id="readings",
    )
    with job:
        to_metric.pod(readings)
    job.run()

    (entry,) = discover_function_results(DeltaTableDatabase(directory))
    print(entry.function_name)
    rows = entry.as_source().as_table().sort_by([("site", "ascending"), ("sample", "ascending")])
    print(rows.to_pylist())
# to_metric
# [{'site': 'north', 'sample': 'a', 'meters': 1.6, 'kilograms': 0.9}, {'site': 'south', 'sample': 'b', 'meters': 1.8, 'kilograms': 1.2}]
```

**Using a tag value as an input to a computation.** Tags identify a row and data is what a
function computes on. A data-tag (the default for a declared tag) is both: a function
reads it through its data role, under the same name (see
[Data-tags](data-tags.md)). A plain tag is a tag only, and a function pod
never receives it. When a plain tag's value is also needed as data (a session's start time
identifies the session, and it is also what you subtract to get an elapsed time), or you want
the value as a data column under another name, pass `tags_as_data` to get a source that keeps
the tag and also offers its value as a data column under a name you choose.
See the [provisional status of `tags_as_data`](#provisional-sources).

```python
from datetime import datetime, timezone

from orcapod import function_pod
from orcapod.sources import DerivedSource, DictSource

start_1 = datetime(2026, 1, 5, 9, 0, tzinfo=timezone.utc)
start_2 = datetime(2026, 1, 6, 9, 30, tzinfo=timezone.utc)

experiments = DictSource(
    data=[
        {"subject_id": "m1", "session_start": start_1, "experiment_index": 0,
         "experiment_start": datetime(2026, 1, 5, 9, 1, tzinfo=timezone.utc)},
        {"subject_id": "m1", "session_start": start_1, "experiment_index": 1,
         "experiment_start": datetime(2026, 1, 5, 9, 15, tzinfo=timezone.utc)},
        {"subject_id": "m1", "session_start": start_2, "experiment_index": 0,
         "experiment_start": datetime(2026, 1, 6, 9, 32, tzinfo=timezone.utc)},
    ],
    tag_columns=["subject_id", "session_start", "experiment_index"], tag_only_columns=True,
    source_id="experiments",
)

with_start = DerivedSource(
    experiments,
    tags_as_data={"session_start": "session_start_value"},
    source_id="experiments_with_start",
)

tag_keys, data_keys = with_start.keys()
print(tag_keys)
# ('subject_id', 'session_start', 'experiment_index')
print(data_keys)
# ('experiment_start', 'session_start_value')

@function_pod(output_keys="onset_s")
def onset_s(session_start_value: datetime, experiment_start: datetime) -> float:
    return (experiment_start - session_start_value).total_seconds()

onsets = onset_s.pod(with_start)
print(onsets.as_table().select(["subject_id", "experiment_index", "onset_s"]).to_pandas())
#   subject_id  experiment_index  onset_s
# 0         m1                 0     60.0
# 1         m1                 1    900.0
# 2         m1                 0    120.0
```

The result still has `session_start` as a tag, so it joins with other tables on that key as
before. The mapping may copy several tags at once; the copies are placed in the order of their
new names, whatever order the mapping lists them in:

```python
with_keys = DerivedSource(
    experiments,
    tags_as_data={"session_start": "session_start_value", "experiment_index": "index_value"},
    source_id="experiments_with_keys",
)
print(with_keys.keys()[1])
# ('experiment_start', 'index_value', 'session_start_value')
print(with_keys.as_table().select(["experiment_index", "index_value"]).to_pylist())
# [{'experiment_index': 0, 'index_value': 0}, {'experiment_index': 1, 'index_value': 1}, {'experiment_index': 0, 'index_value': 0}]
```

Things to know:

- The mapping is `{tag column: new data column}`. The new name must not already be a column
  and must not start with `_`; a wrong name raises `InputValidationError` when the source is
  built.
- The origin's tag and data columns keep the origin's layout, and the copies follow them, in
  the order of their new names. The mapping names a set of copies: the order you give it in
  changes neither the columns, their order, nor any hash.
- The copy has exactly the tag's type, including whether it may be null. If the tag may be
  null, annotate the function parameter as optional (`datetime | None`).
- The copy equals the tag when the source is read. After that it is ordinary data: a function
  may replace it and `map_data` may rename it, while the tag stays as it was.
- It works on any source (`DerivedSource(source, tags_as_data=...)`) and on a job node
  (`job.bmi.as_source(tags_as_data=...)`).
- It is a **new source**, not a step in the origin's pipeline: `upstreams` is empty, and it
  has provenance columns of its own, like the result of handing the same rows to
  `ArrowTableSource`. Use it in place of the origin. Pass `source_id` when deriving from another source
  (ITL-1313). When deriving from a job node, the default is the same with or without
  tag copies. Give sources distinct explicit names if you use different copy mappings
  from the same node in one job. The source is
  identified by that name and the mapping, like any named source: the mapping is part of its
  `content_hash`, so two mappings never share one. Its record id folds the upstream
  system tags by default, just like the plain form. Set `record_id_columns` to choose key
  columns, or pass `()` to keep positional IDs. The record-id policy is part of the
  `content_hash` (folded, positional or the key columns), so each has its own default cache
  path. A `CachedSource` config saved before its path was recorded as automatic or
  given, whose automatic path followed a derived source with default record IDs, opens
  the path of the rebuilt source's content hash when the source ID is unchanged; every
  other saved cache, and a cache-only reconstruction, keeps the saved base path.
  For a nonempty copy mapping, an explicit cache path adds a component based on the sorted
  tag-copy pairs before the layout version. Changing the mapping opens a different table.
  A cache-only reconstruction uses the mapping from the saved source config. At the resulting
  path, stored derived record IDs in the current data context are checked before ingest.
  If their encoding indicates a different policy, use a new cache path. The pipeline hash
  is schema-only.
- When the origin source holds several rows with the same lineage, derived reads refuse
  them under every key policy. `head()` and the notebook preview validate all held rows
  before showing any, even when the repeated row falls outside the displayed slice.
- A saved job reloads a derived source whenever its origin can be reloaded (a CSV file, a
  Delta table, a database table). Over an in-memory source it is saved but not reloaded, like
  the in-memory source itself.

```python
print(with_start.upstreams)
# ()
print(with_start.source_id)
# derived_v1:experiments_with_start
```

Only a source can do this. An operator rearranges rows and columns, and every data value it
emits was already a data value of its input; turning a tag value into a data value creates
new data, which is what a source is for.

### `Constant`: values every row receives

A function sometimes needs a value that is the same for every row: a threshold, a mode, a
scale. `Constant` is a named source of one row with no tag column and one data column per
value. Its name, the first argument, is required.
Given to a function pod beside a stream with tags, the pod's automatic join is a cross
product, so every row receives the values. A value is data like any other: it enters each
row's hash, so stored results stay correct when it changes.

```python
import pyarrow as pa

from orcapod import function_pod
from orcapod.sources import ArrowTableSource, Constant


@function_pod(output_keys="score")
def score(brightness: float, threshold: float, mode: str) -> float:
    factor = 2.0 if mode == "fast" else 1.0
    return (brightness - threshold) * factor


images = ArrowTableSource(
    pa.table(
        {
            "subject": ["m1", "m1", "m2"],
            "session": [1, 2, 1],
            "brightness": [0.75, 1.25, 1.5],
            "exposure": [10, 20, 30],
        }
    ),
    tag_columns=["subject", "session"],
    tag_only_columns=True,
    infer_nullable=True,
    source_id="images",
)
settings = Constant("settings", threshold=0.5, mode="fast")
scores = score.pod(images, settings)
print(scores.as_table().sort_by([("subject", "ascending"), ("session", "ascending")]).to_pylist())
# [{'subject': 'm1', 'session': 1, 'score': 0.5}, {'subject': 'm1', 'session': 2, 'score': 1.5}, {'subject': 'm2', 'session': 1, 'score': 2.0}]
print(settings.keys())
# ((), ('mode', 'threshold'))
print(settings.source_id)
# constant_v1:settings
```

The rules:

- The name is the source's name: the source id is `constant_v1:<name>`, and in a job the
  name is the source's slot.
- A value is exactly a `bool`, `int`, `float`, `str` or `bytes` (Arrow `bool`, `int64`,
  `double`, `large_string`, `large_binary`), and every column is non-nullable. Anything
  else is refused when the `Constant` is built, as is an `int` outside the `int64` range.
  A NaN or infinite `float` is accepted.
- The columns are in name order, whatever order the values are given in, so the order of
  the keywords changes nothing. Values are given as keywords or as one mapping, never
  both; the mapping form is for a name a keyword cannot spell.
- The row's record id is an opaque identifier derived from the hash of its values (names,
  Arrow types and values, `arrow_v1:<hex>`), so `True`, `1` and `1.0` give three record
  ids. Values are compared as Orcapod hashes them: `-0.0` gives the record id of `0.0`,
  and every NaN the same one; the value itself is stored as given. The source's content
  hash is an address (its source id and schema), not the values.
- **Build a `Constant` once and reuse the object.** Two `Constant`s built separately with
  one name are two objects for one source, which a job refuses
  (`InconsistentSourceError`), even when their values are equal.
- A `Constant` is never cached: `CachedSource` refuses one (`ValueError`), also beneath
  a proxy or another cache and in a saved job (a cache over a proxy bound to a `Constant`
  later refuses every read), since a cache kept under the name would
  hold the rows of every value given that name.

```python
same = Constant("settings", {"mode": "fast", "threshold": 0.5})
print(same is settings, same.content_hash() == settings.content_hash())
# False True
odd = Constant("odd", {"with space": "x", "limit": float("inf")})
print(odd.as_table().to_pylist())
# [{'limit': inf, 'with space': 'x'}]
```

The slot of a `Constant` takes another value with `bind`:
`job.bind(sources={"settings": Constant("settings", threshold=2.0, mode="fast")})` gives
it the new value, and the next `job.run()` computes the job's steps again with it; binding
back the first value and calling `job.run()` serves its rows from the stored results. `Constant` is provisional (below).

### Provisional sources

Data context v1 freezes the hashes of Orcapod at the 0.4.0 release. A provisional source is
outside that freeze: its default `source_id` and its content hash are still being decided, so
a later release may change them, and with them the system tags, stored paths and record ids
of its rows and of every step downstream of it, which then compute their results again
(nothing stored is lost or wrong). It works as any source does otherwise.

```python
from orcapod.sources import PROVISIONAL_SOURCES

print(sorted(PROVISIONAL_SOURCES))
# ['Constant', 'DerivedSource', 'PollingSource']
```

| Source | What is still open |
|---|---|
| `PollingSource` | Its default source id hashes the implementation's identity. Its provisional content hash holds the source id, implementation identity, sorted tag names and record ID columns. The tag and data schemas, including data-tags, enter the pipeline hash. |
| `Constant` | Its identity, its record ids and its value types (ITL-2213) |
| `DerivedSource`, both forms | the plain form (`node.as_source()`) hashes its full source id, Arrow schema identity, empty key tuple and record-id policy (ITL-1564); the `tags_as_data` form changed just before this release (ITL-1317) |

So everything built on a `DerivedSource`, whether it came from `node.as_source()` or from
`DerivedSource(origin, tags_as_data=...)`, is provisional too: every step downstream of it
keeps its hashes only until its identity is decided.

Building one, directly, through `node.as_source()` on a function or operator node, from a
saved config or by loading a saved job, issues `orcapod.errors.ProvisionalHashWarning` once
per source kind per process; filter its class to silence it, as for
[provisional operators](operators.md#provisional-operators).

!!! warning "Provisional"
    `tags_as_data` may change or be removed in a later version. When in doubt, start
    with a data-tag at the source, or start with data and promote it to a data-tag
    if needed. How to promote a plain tag to a data-tag is still being designed.

    A non-empty mapping warns on first use per process for each of
    `DerivedSource`, `node.as_source()` (shared by function and operator nodes),
    and `SpiralDBTableSource`. Loading a job with such a mapping also warns for
    that route, even if the source stays unbound. Saved node-backed sources use
    the `node.as_source()` route. The warning about `DerivedSource` identity is
    still issued separately.

## What a source does at a run

A job node that has run holds its rows until it is stale, and staleness comes from modified
times only (see [Running one node](function-pods.md)). So every run (`job.run()`,
`run_async()`, a job node's `run()`, a load-only run too) first asks each source feeding it,
once, whether its data changed: `source.check_for_new_data()` (developer, November 14, 2026,
ITL-1102). A source that finds new data takes it in and moves its modified time to that
moment, so every node below it runs; a source that finds nothing changes nothing, so a job
whose sources are unchanged computes nothing. `head()` and the notebook preview never check,
and neither does a source's own `run()` outside a job (`source.run()` does what
`source.as_table()` does); call `source.check_for_new_data()` to check a source by hand.

| Source | What the check does |
|---|---|
| `ArrowTableSource`, `DictSource`, `ListSource`, `DataFrameSource` | nothing: data held in memory cannot change; build a new source and bind it to run on new data |
| `PollingSource` | polls once (and fetches when the poll reports new data); its modified time moves only when the fetch returned rows, to the moment it found them (a cursor's `modified_at` is informational) |
| `DeltaTableSource` | reads the Delta log only; when the table's version moved, reads the table again and, if its rows changed (row order counts only without key columns, see below; a version that only compacted files changes nothing), holds the new rows |
| `SpiralDBTableSource` | holds no rows (every read scans the pinned version); reads the table's current version (no row of it, and `max_rows` does not apply) and pins it when it is newer, so the next read returns the new rows; an `asof` you gave never moves; record ids are the canonical JSON of the key columns, so only new or changed rows are new entries (a version that moves without a change, if SpiralDB moves it on compaction, re-runs the nodes below and reuses every stored result) |
| `CSVSource` | reads the file's modification time and size; when either changed, reads the file again and holds the new rows if they changed (row order counts only without key columns) |
| `SQLiteTableSource`, `PostgreSQLTableSource`, `DBTableSource` | reads the whole table again and holds the new rows if they changed (with key columns in any order, so an unordered `SELECT` is not a change) |
| `CachedSource` | checks the source it wraps; when that source's modified time moved since the cache last took in its rows (also when another source over it made the check), compares the rows' record hashes with the rows it presents (before its first read, with the cache: a read; nothing is written) and moves only when it will present new rows, (a row removed from the wrapped source stays cached; a changed row under a record id the cache holds refuses the next read, see [a record id names one row](#cachedsource-a-record-id-names-one-row)); the check guarantees nothing for two cached sources that share one cache (the same `cache_path` or table): give each its own cache (ITL-1143) |
| `DerivedSource` | over a source, checks it; reads the origin's rows again when the origin's modified time moved since this source read them (a source that took in new data, a job node that ran again); holds the new rows if they changed; one that holds no rows (over a job node that had not run) moves when its origin's time moves |
| `SourceProxy` | checks the source bound to it; its modified time follows that source's, and binding or unbinding moves it |

A check compares every column from the original table or file, value by value. NaN equals
NaN and -0.0 equals 0.0 for this comparison. A check that raises part way changes nothing, so the next run checks again.

Row order follows the source's record id rule (developer, November 14, 2026). Without
key columns a row's record id is its position: a change of row order is a change, so
the source takes the rows in their new order and every row gets the id of its new position
at once (the nodes below run again and reuse every stored function result, because results
are stored by the hash of the row's data). With key columns, only content counts:
the same rows in another order are no change. A source that cannot tell which rule applies
counts order. The model is deliberately simple; a fuller design is ITL-1103 / ITL-1104.

A database table has no cheap and exact sign of a change, so each check of a SQLite or
PostgreSQL source reads the whole table, one full read per run, as building the source did.
For a large table, build the source over a narrower table or view, or keep the data in a
store that records versions: a Delta check whose version did not move reads only the Delta
log (one whose version moved reads the table again, as above), and a SpiralDB check reads
only the table's metadata.

A table or file whose columns changed (a CSV file's types are inferred again on each read,
so a null in a column that had none is a change of type), a table that is gone or empty, or a
SpiralDB table dropped and created again, fails the check: the source's schema and table are
part of its identity, so build a new source to read it. A SpiralDB source whose check failed
this way (or because the table is gone) refuses every read after it too, before scanning; a
source built with `asof` is checked the same way, and its pin never moves. A SpiralDB read
outside a run
(`as_table()`, `iter_data()`, `head()`) makes no lookup of its own: it reads the pinned
version of the table the source was built on, and finds a replaced table only at the next
check. A column that loses its nulls keeps
its nullable type (where nullability is inferred from the rows: a CSV file read without
`schema=`, a database whose connector gives no column information), so it is not a
change of columns.

A `CachedSourceChangedRowError` during a freshness check fails the run (ITL-1396).
A cached source that has already read its rows skips the cache scan when the wrapped
source's modified time is unchanged. The next read of the cache validates the stored rows.
For other check failures, the run issues one `SourceCheckFailedWarning` per source,
naming the source and the error. The source keeps its data and modified time, the
run proceeds with the data the source already holds, and its `RunSummary` lists the source
in `unchecked_sources` ("sources not checked for new data (see the warning): ..."). A job
node's `run()` that then runs nothing (the node holds a current run) makes no summary and
keeps its `last_run`: the warning is the report. A later failure to read the source raises
as it always has. A `PollingSource` reads by polling: a run that has to read it (a node
below it runs) polls it again, and a poll that fails again raises, as it did before the
check existed; a run whose nodes are all current proceeds. Reading a polling source's held
rows after a failed check is ITL-1139.

**How long a `PollingSource` polls (ITL-2253).** By default a sync run (`job.run()`)
reads a polling source by polling it once. An async run (`await job.run_async()`) runs the source's polling
loop, which by default is live: it polls every `PollingConfig.interval` seconds and ends
only when `duration` elapses (`duration=0`, the default, never elapses), an error or
overrun limit is reached, or the run is cancelled. So an async run over a backend that
has run out of rows does not end on its own. For a backend that is finite, set
`PollingConfig(stop_when_idle=True)`: the loop then ends at the first poll that finds no
new rows (`poll()` returns `False`, or `fetch()` returns no rows), after passing on every
row fetched. A sync read of such a source (the start-of-run check, `job.run()`,
`node.run()`, `as_table()`) also polls and fetches until a poll finds no new rows, so
the sync and the async run give the same rows; a positive `duration` caps that sync
read in wall-clock seconds too, counted from before its first poll. On both paths
`duration` prevents new polls after expiry, including async ticks and retries.
A `poll()` or `fetch()` already running is allowed to finish, so a hard deadline
needs a timeout in the backend itself.
An empty fetch (`{}`, columns of empty lists, an empty Arrow table) is no new rows
when its column names are valid for the source. A backend with no rows at all gives zero
rows of its declared schema on both paths (without the option, a sync read of a source
that has fetched no rows raises `ValueError`). `duration` and the error and overrun
limits still apply to the async loop, and an exception that is not transient (a
`CursorInvalidatedError`, a schema mismatch) ends it at once. The backend's `close()`
runs to its end even when the run is cancelled while it closes. With `stop_when_idle`,
the last active reader closes the backend after an async iterator exits. This covers
sync and async readers of the source and its `where()` views. Reads that start during
shutdown or after an idle close raise `RuntimeError` before polling or fetching.
Use `head()` to inspect held rows after idle shutdown. To poll again, build a new
source with a working backend.
This is the async
route of the polling source itself; a `CachedSource` or `DerivedSource` over it reads
it with sync reads. A saved job keeps the option with the source's `polling_config`.

A source that takes in new data keeps its record id rule. Without key columns, a
row's record id comes from its position, so a row that moves (a reorder or rows inserted
before it) gets another id and is recorded as a new entry; its function result is still reused, because
results are stored by the hash of the row's data. Give a source that will take in new data
key columns that are unique per row (ITL-1104). A `PollingSource` requires them: its
rows arrive in batches, so a key identifies a polled row, and a batch that repeats a key
already polled is refused. Further revisions of what each kind checks are collected in
ITL-1103.

When the record ID columns are also in `tag_columns`, function pods can read them by
default. For a source with `tag_columns=["site", "event", "region"]`, set
`tag_only_columns=["site", "region"]` to keep those two tags plain and let pods read
`event`. A job saves this setting with the source and preserves the tag roles in its
loaded schema. To resume reading from that source, rebuild it with
`PollingSource.from_config()` using its trusted config, then bind it to the loaded job.

### Restricting a `PollingSource`

`PollingSource.where(...)` restricts a polling source as `SpiralDBTableSource.where` restricts
a table (ITL-2254): the same `Condition`, the same forms (equalities, `col(c).is_in(...)`,
`cols(a, b).is_in(tuples)`, ranges of integer, timestamp and date columns, and several
windows of one column, `col(c).in_ranges(...)` or an or of ranges) and the same refusals. It is a restriction, not an operator: the restricted source has the unrestricted
one's source id, content hash, pipeline hash, schema, system tags and record ids, and adds no
step to a pipeline. Every batch `fetch()` returns is matched exactly, in Orcapod, before its
rows are committed, on the sync and the async path alike; the implementation is not told the
condition and still fetches every row. A batch is checked whole first, so a key polled again
is refused even when its row does not match. A float value matches `-0.0` as well as `0.0`,
as `filter` compares floats. The condition is checked against the declared schema, so the
implementation must declare one (`impl.schema()`).

```python
import pyarrow as pa
from orcapod.sources import PollingSource
from orcapod.types import Cursor, cols


class ServiceList:
    """A service returning (unit, trial) pairs in batches."""

    batches = [
        {"unit": ["a", "a", "b"], "trial": [1, 2, 1], "score": [0.5, 1.5, 2.5]},
        {"unit": ["b", "c"], "trial": [2, 1], "score": [3.5, 4.5]},
    ]

    def identity(self):
        return "service-list"

    def to_config(self):
        return None

    @classmethod
    def from_config(cls, config):
        return cls()

    def schema(self):
        return pa.schema(
            [("unit", pa.large_string()), ("trial", pa.int64()), ("score", pa.float64())]
        )

    async def poll(self, cursor=None):
        return (cursor.value if cursor else 0) < len(self.batches)

    async def fetch(self, cursor=None):
        index = cursor.value if cursor else 0
        return Cursor(value=index + 1), self.batches[index]

    async def close(self):
        pass


service = PollingSource(
    ServiceList(),
    tag_columns=["unit", "trial"],
    record_id_columns=["unit", "trial"],
    tag_only_columns=True,
    source_id="service_list",
)
wanted = service.where(cols("unit", "trial").is_in({("a", 1), ("b", 2)}))
for _ in range(2):
    wanted.check_for_new_data()
print(sorted(wanted.as_table().to_pylist(), key=lambda r: r["unit"]))
# [{'unit': 'a', 'trial': 1, 'score': 0.5}, {'unit': 'b', 'trial': 2, 'score': 3.5}]
print(wanted.content_hash() == service.content_hash())
# True
```

Only the pairs asked for are kept, never `(a, 2)` or `(b, 1)`, which
`where(unit=["a", "b"], trial=[1, 2])` would also keep. A job saves the condition with the
source (`where` in its config) and reports it in `RunSummary.conditions`, and one source is
read under one restriction in a pipeline, as for a SpiralDB table.

## How sources add provenance columns

When you create a source, Orcapod automatically adds two kinds of hidden columns to track
data lineage:

**Source-info columns** (prefix `_source_`) store a provenance token for each data column.
For example, a data column `weight` gets a companion `_source_weight` column. These tokens
identify which source originally produced each value.

**System tag columns** track which source and which source row contributed each row. Every
source adds two of them, `_tag_source_id::<hash>` and `_tag_record_id::<hash>`, where `<hash>`
is the source's pipeline hash. These columns are used internally during
[joins](operators.md) to maintain provenance through multi-stream operations.

Each row carries two system tags: the source's `source_id` and the row's record ID, the row
identifier itself (ITL-1154). By default the record ID of a row of an in-memory, CSV or Delta
source is its position, `row_<n>`, so a row that moves to another position under the same
`source_id` gets a different record ID; a database or SpiralDB table names its rows by their
primary key, as canonical JSON (`{"trial":17}`). Downstream pipeline entries
and `sink_pod` completion records are keyed on the system tags together with a hash of the
row's data, so the moved row is treated as a new entry: a function node records it again,
and its stored table then shows two entries with identical tag values but distinct record
IDs, and a `sink_pod` delivers it again. Because every key includes the hash of the row's own
data, no result is ever paired with the wrong row; a function's stored result for that data
is reused rather than recomputed.

!!! warning "Provisional"
    In 0.4.0, `SideEffectPod` and its decorators are provisional: the pod's identity,
    when it delivers, and the layout of its delivery log may change in a later version.
    Stored tables at the pod and downstream may move, and a delivery may be repeated once
    after an upgrade.

Every source accepts `record_id_columns`, one or several key columns whose values name the
row instead (`{"unit":"u1","time":1700000000}`), so the record ID follows the row. Both
system tags must be stable: when you omit `source_id` an in-memory source is named after a
hash of its table, as `<kind part>:<algorithm label>:<hex>` (for example
`dict_v1:arrow_v1:000002fe…`), which changes when any row changes or is reordered. Whenever row
order or content can vary between runs, pass an explicit, stable `source_id` **and** name
key columns that are unique per row; this avoids both the duplicate entries and the repeated
deliveries.

Sources with one `source_id` must agree on their Arrow schema and key columns.
Differences raise `InconsistentSourceError` during capture, binding, loading and
execution through `job.run()` or a node's `run()`. ITL-1506 tracks support for
distinct readings of one dataset in distinct named slots. Give each reading its
own `source_id` for now.

An in-memory source with key columns and no `source_id` can instead hash its rows in key
order: pass `hash_in_key_order=True` (`ArrowTableSource`, `DictSource`, `DataFrameSource`,
`ListSource`; ITL-1272). The table is hashed sorted by the key columns, in the order you list
them, so the same rows in any order give one default `source_id` and one content hash; the
rows are still presented in the order you gave. It is off by default, because the order you
gave may matter to you. It requires key columns and a hash-derived source ID. With a
supplied `source_id`, construction skips the full table digest and still checks Arrow types,
nullability and value-handler errors. Tables whose hashes would fetch entry references
continue to require a supplied name and skip the table-hash checks. The order of the key
columns is part of the content hash either way. It changes the default `source_id` only
when the two orders sort the table differently.

```python
from orcapod.sources import DictSource

rows = [
    {"subject": "s1", "trial": 1, "weight": 20.5, "count": 3},
    {"subject": "s1", "trial": 2, "weight": 22.25, "count": 1},
    {"subject": "s2", "trial": 1, "weight": 19.0, "count": 4},
]
orders = (rows, rows[::-1], [rows[1], rows[2], rows[0]])
keyed = [
    DictSource(order, tag_columns=["subject", "trial"],
               record_id_columns=["subject", "trial"], hash_in_key_order=True)
    for order in orders
]
print(len({s.source_id for s in keyed}), len({s.content_hash() for s in keyed}))
# 1 1
print(keyed[1].as_table().column("weight").to_pylist())
# [19.0, 22.25, 20.5]
other_key_order = DictSource(rows, tag_columns=["subject", "trial"],
                             record_id_columns=["trial", "subject"],
                             hash_in_key_order=True)
print(other_key_order.source_id == keyed[0].source_id)
# False
as_given = [
    DictSource(order, tag_columns=["subject", "trial"],
               record_id_columns=["subject", "trial"])
    for order in orders
]
print(len({s.source_id for s in as_given}))
# 3
```

A named root source uses the base content hash recipe `(full source id, Arrow schema identity, key columns)`.
The full ID includes the source kind and implementation version. With the same name and key
columns, a change to the rows affects the content hash only if it changes the Arrow schema.
See [`DerivedSource`](#derivedsource) for how the tag-copy mapping and record-ID policy
extend this recipe.
This recipe applies to `ListSource` too (developer,
November 21, 2026, ITL-1272): its elements and its tag function enter its identity only through
its default `source_id` and its output schema.

These columns are hidden by default. You can reveal them using `ColumnConfig`:

```python
from orcapod.sources import DictSource

source = DictSource(
    data=[{"subject_id": "mouse_01", "age": 12, "weight": 25.3}],
    tag_columns=["subject_id"], tag_only_columns=True,
    source_id="mice",
)

# Show source-info columns
table = source.as_table(columns={"source": True})
print(table.column_names)
# ['subject_id', 'age', 'weight', '_source_age', '_source_weight']
print(table.column("_source_weight").to_pylist())
# ['dict_v1:mice::row_0::weight']

# Show system tag columns
tag_schema, data_schema = source.output_schema(columns={"system_tags": True})
print(list(tag_schema))
# ['subject_id', '_tag_source_id::...', '_tag_record_id::...']

# Show everything
table = source.as_table(all_info=True)
print(table.column_names)
# ['subject_id', 'age', 'weight', '_tag_source_id::...', '_tag_record_id::...', '_content_hash', '_context_key', '_source_age', '_source_weight']
```

Pass `source_id` to give the source a readable name in these provenance tokens. Without it,
Orcapod derives an id from a hash of the source's table, as described above.

## Code example

Create a `DictSource`, inspect its schema, and iterate over its stream:

```python
from orcapod.sources import DictSource

source = DictSource(
    data=[
        {"subject_id": "mouse_01", "age": 12, "weight": 25.3},
        {"subject_id": "mouse_02", "age": 8, "weight": 22.1},
        {"subject_id": "mouse_03", "age": 15, "weight": 27.8},
    ],
    tag_columns=["subject_id"], tag_only_columns=True,
)

# Inspect the schema
tag_schema, data_schema = source.output_schema()
print("Tag schema:", dict(tag_schema))
# Tag schema: {'subject_id': <class 'str'>}
print("Data schema:", dict(data_schema))
# Data schema: {'age': <class 'int'>, 'weight': <class 'float'>}

# Get column names
tag_keys, data_keys = source.keys()
print("Tag keys:", tag_keys)
# Tag keys: ('subject_id',)
print("Data keys:", data_keys)
# Data keys: ('age', 'weight')

# Iterate over (Tag, Data) pairs
for tag, data in source:
    print(f"  Tag: {tag.as_dict()}, Data: {data.as_dict()}")
# Tag: {'subject_id': 'mouse_01'}, Data: {'age': 12, 'weight': 25.3}
# Tag: {'subject_id': 'mouse_02'}, Data: {'age': 8, 'weight': 22.1}
# Tag: {'subject_id': 'mouse_03'}, Data: {'age': 15, 'weight': 27.8}

# Convert to a PyArrow table
table = source.as_table()
print(table.to_pandas())
#   subject_id  age  weight
# 0   mouse_01   12    25.3
# 1   mouse_02    8    22.1
# 2   mouse_03   15    27.8
```

## How it connects to other concepts

- Sources produce [Streams](streams.md) -- immutable sequences of (Tag, Data) pairs
- Streams flow into [Operators](operators.md) for structural transforms (joins, filters,
  column selection)
- Streams flow into [Function Pods](function-pods.md) for value-level transforms
- Every source has a `content_hash()` and `pipeline_hash()` -- see
  [Identity & Hashing](identity.md) for how these work
