# Logical Type Identifiers

A *logical type* binds a Python class to the way its values are stored in an Arrow column:
`pathlib.Path` is stored as a string, `numpy.ndarray` as a `.npy` file, a dataclass as a struct
of its fields. Orcapod ships logical types for paths, files, directories, UUIDs, NumPy
arrays and pandas objects, and you can register your own.

Every logical type has an **identifier**: its Arrow extension name together with its
Arrow extension metadata.

```python
import pathlib

from orcapod.contexts import get_default_context
from orcapod.logical_types import logical_type_identifier

converter = get_default_context().type_converter
path_type = converter.get_logical_type(pathlib.Path)
identifier = logical_type_identifier(path_type)
print(identifier.name)
# orcapod.path
print(identifier.metadata)
# b'{"value_hash":"stored","version":1}'
```

Two columns with the same identifier declare the same stored layout and hashing
procedure. The type declares the procedure in its metadata as `value_hash`. The declaration
is the value hash label or `stored` when the stored bytes are the value's identity.
Orcapod stores and hashes the whole identifier and compares its metadata byte for byte.

When hashing a column, Orcapod reads the declaration from the identifier. A labelled
column requires a registered handler that exposes that label as `HASH_LABEL` and returns
a `ContentHash` with the same label. A column declaring `stored` uses its stored values.
Registering a column handler for that type is a mismatch. A handler that only describes
bare values as tagged data, such as the UUID handler, can coexist with `stored`.

Configured handlers are checked at context construction or when a deferred type loads.
Runtime registrations are checked when a value-bearing table is hashed, including tables
with zero rows or all-null columns. A labelled field supplied as an Arrow storage type
with extension metadata must be loaded as a live extension type before it can be hashed.
These mismatches raise `ValueHashMismatchError`, a subclass of
`LogicalTypeIdentifierError`. Schema hashing uses the identifier directly in either form.

When you supply Arrow data to a source, logical columns must use their live Arrow
extension types. A plain storage field with an extension annotation is refused, including
inside a list, struct or map. Pass the column as its logical type, or remove the extension
annotation if the column is meant to hold plain data. Orcapod continues to decode its own
stored results when reading caches and derived sources.

## Where the identifier goes

- **Stored with the column.** The name and metadata are written as the column's
  `ARROW:extension:name` and `ARROW:extension:metadata`, in memory and in every store.
- **One identifier in every form.** A field carries it either as a live Arrow extension
  type or as its storage type with those two metadata keys (a table read back from a store,
  or read by a process that has not registered the type). The schema hash brings both to
  the second form first, so a type has one schema hash however it arrives
  ([hashing reference](../reference/hashing.md#the-arrow-schema-hash)).
- **Part of the data type, so part of every hash the type takes part in.** The whole
  identifier enters the type hash, the schema hash (a schema is hashed as its Arrow schema,
  whose extension name and metadata are the identifier), the identity of a function whose
  signature names the type, the pipeline hash, and the hash of every row that holds a
  value of the type. In those hashes it is written as the extension name, a `;`, and the
  metadata bytes in hexadecimal:

```python
print(identifier.text)
# orcapod.path;7b2276616c75655f68617368223a2273746f726564222c2276657273696f6e223a317d
```

- **A change of identifier is a schema change.** Stored tables are placed under their
  schema and function hashes, so when a type's identifier changes, every table with a
  column of that type gets a new location. Results stored under the old identifier are not
  found, are computed again, and stay where they were. Tables without a column of that
  type are not affected.

## When to change an identifier

Change the identifier **when, and only when, an existing value would be stored or hashed
differently**.

| Change to the type | Identifier |
|---|---|
| The stored layout of existing values changes (other storage type, other encoding) | must change |
| The hash of an existing value changes | must change |
| The type learns to store values it used to reject; every old value is stored and hashed as before | keep |
| Bug fix, speed-up or refactoring with identical stored bytes and hashes | keep |
| New release of the package that implements the type, nothing else | keep |

The identifier is therefore not a package version. A type can go through many releases
under one identifier.

A built-in type's values are pinned as golden hashes. Once a release has shipped them, a new
identifier for that type moves released golden values, so it needs a new data context
version, like any other change to a released hash ([Golden Hashes](../reference/golden-hashes.md)).

## Built-in types

Orcapod's own types follow the same contract as yours. Their metadata is the JSON text
written by `version_metadata` or, for library value types, `ignore_metadata`.
`version` identifies the stored layout and `value_hash` identifies the hashing procedure.

| Python type | Extension name | Extension metadata |
|---|---|---|
| `pathlib.Path` | `orcapod.path` | `{"value_hash":"stored","version":1}` |
| `upath.UPath` | `orcapod.upath` | `{"value_hash":"stored","version":1}` |
| `uuid.UUID` | `orcapod.uuid` | `{"value_hash":"stored","version":1}` |
| `orcapod.File` | `orcapod.file` | `{"value_hash":"sha256","version":1}` |
| `orcapod.Directory` | `orcapod.directory` | `{"value_hash":"directory_v1","version":1}` |
| `numpy.ndarray` | `orcapod.numpy.ndarray` | `{"ignore":[],"value_hash":"ndarray_v1","version":1}` |
| `torch.Tensor` (optional, needs PyTorch) | `orcapod.torch.tensor` | `{"ignore":[],"value_hash":"torch_tensor_v1","version":1}` |
| `pandas.DataFrame` | `orcapod.pandas.dataframe` | `{"ignore":[],"value_hash":"pandas_dataframe_v1","version":1}` |
| `pandas.Series` | `orcapod.pandas.series` | `{"ignore":[],"value_hash":"pandas_series_v1","version":1}` |
| `polars.DataFrame` | `orcapod.polars.dataframe` | `{"ignore":[],"value_hash":"polars_dataframe_v1","version":1}` |
| `polars.Series` | `orcapod.polars.series` | `{"ignore":[],"value_hash":"polars_series_v1","version":1}` |

A third-party type can add its own keys to the JSON object. Registration requires
a valid `value_hash` declaration for every logical type except native containers.

### Library value types: the ignore list

A value from a library such as NumPy has properties beyond its content, for example memory
order and byte order. Its hash counts every property the storage keeps, and the type names
the properties a data context may choose to ignore. The names a data context ignores are the
type's *ignore list*, and the list is part of the identifier: the extension metadata is

```
{"ignore":[],"value_hash":"ndarray_v1","version":1}
{"ignore":["byte_order","memory_order"],"value_hash":"ndarray_v1","version":1}
```

with the names sorted, each once, the keys sorted and no whitespace; `ignore` is present
also when empty. So one type under two lists is two logical types: the schema hashes differ,
a join of two such columns is an error, and a data context reads only columns stored under
its own list (anything else raises `LogicalTypeIdentifierError`, naming the column and both
lists). Storage is the same under every list. `numpy.ndarray` is the first such type; its
property names are in [NumPy Arrays](arrays.md#the-ignore-list). `torch.Tensor` is another;
its names are in [PyTorch tensors](arrays.md#what-counts-as-the-same-tensor).

### Native containers: `list[T]` and `set[T]`

A column typed `list[T]` or `set[T]`, where `T` is a logical type, is stored under a wrapper
extension type named `list[<name of T>]` or `set[<name of T>]`. These two are the *native
containers*. They are logical types only because Arrow cannot hold an extension type inside
a list; conceptually they are an ordinary list or set of `T`. By design:

- **A native container takes its value hash from its innermost element.**
  It has no `version` or `value_hash` key. A plain Arrow element is hashed as stored. Its metadata is JSON with `category`
  (`list` or `set`) and the element's extension name and metadata (for a set of a primitive,
  the element's Arrow type; see below), and nothing else. Its
  identifier is the container kind plus the element's identifier, so it changes exactly when
  the element's identifier changes. Because the element's metadata is written into that
  JSON as text, a logical type used inside `list[T]` or `set[T]` must have extension
  metadata that is valid UTF-8, for its current identifier and for every older one it
  declares readable.
- **In the type hash it is hashed like any other generic type**, `list[int]` included: as its
  origin (`list` or `set`) and its argument. The element's identifier enters through the
  argument. In a schema hash, which hashes the Arrow schema, the container is its extension
  type, whose name and metadata hold the element's identifier.
- **A change to how native containers are stored or hashed is a change of Orcapod's core
  hashing**, recorded by the data context (the global hash version), never a change of a
  logical type.

**A set of a primitive is a native container too** (ITL-611). `set[T]` where `T` has no
logical type (`set[int]`, `set[str]`, `set[bytes]`, `set[datetime]`) is stored under the
wrapper `set[<element Arrow type>]`, so a set reads back as a set everywhere: from the
node, in a downstream pod, from `stored_source()` and from a job loaded in another process.
The element's identifier is its Arrow type in the large variants, as text, inside the
extension name, which is the key the type is registered under. The metadata does not repeat
it: `"element_kind": "arrow"` (never `element_ext_name`, which names a logical type) says
that the element is a plain Arrow type, which a reader takes from the storage
(`large_list<large_string>`). A stored column whose storage is not a list of the element its
name names is refused with `LogicalTypeIdentifierError`.

Orcapod 0.4.0 refuses native set conversion when the logical type for a set's user-class
elements stores them as Arrow structs. Use `list[T]` for these classes. Sets of primitives
and scalar-stored logical types such as `Path` and `UUID` are supported. A registered
logical type for the entire set defines its own storage. Existing Arrow data and saved
schemas can still be read.

```python
from orcapod.sources import DictSource

source = DictSource(
    data=[{"k": "r", "labels": {"b", "a"}}],
    tag_columns=["k"],
    data_schema={"k": str, "labels": set[str]},
)
labels_type = source.as_table().schema.field("labels").type
print(labels_type.extension_name)
# set[large_string]
print(labels_type.__arrow_ext_serialize__().decode())
# {"category": "set", "element_kind": "arrow"}
print(labels_type.storage_type)
# large_list<item: large_string>
```

- `list[T]` of a primitive is not a native container: it stays a plain `large_list`, because
  a list is a list in Arrow too.
- `set[T | None]` has the identifier of `set[T]`, as `set[Path | None]` has that of
  `set[Path]`: the element's nullability is not part of a native container's identifier.
- The elements are stored in the canonical set order (see the hashing reference, section 1e),
  so equal sets store, and hash, identically. A set row never hashes like the list row with
  the same elements, because the container's identifier is part of the row hash.
- A native container, like any logical type, cannot be a dict key or value or a tuple field
  yet (`dict[str, set[int]]`, `dict[str, list[set[int]]]`, `dict[set[int], int]`,
  `list[dict[str, set[int]]]`): Arrow cannot hold an extension type inside a struct field, so
  the value would read back as a list. Such a declared type is refused where it is declared
  (a pod's parameter or output, a source's schema, a user-class field), with a
  `NestedTypeNotStorableError` that names the column or `Class.field` (ITL-1150). Hold the set
  in a dataclass field, where it keeps its type, or declare the plain type
  (`dict[str, list[int]]`).
- A Python declaration like `set[np.float32]` or `set[np.float16]` raises
  `NarrowFloatKeyError` (ITL-1591). Two distinct floats can narrow to one stored
  element and lose an entry. Declare `set[float]` to retain double precision.
  The same rule applies to Python dictionary keys. Arrow inputs use the existing
  Arrow conversion path.
- `frozenset[T]` is not supported: declare `set[T]`. Support is to be evaluated in ITL-1140.

A container type you implement yourself is not a native container. It is an ordinary logical
type with its own identifier, which you declare and change like that of any other type.

## Declaring the identifier of your own type

The Arrow extension type your logical type returns from `get_arrow_extension_type()` *is*
the declaration: its extension name and its serialized metadata. There is no second place
to keep in step. `make_arrow_extension_type` builds such an extension type:

```python
from typing import Any

import polars as pl
import pyarrow as pa

from orcapod.logical_types import (
    make_arrow_extension_type,
    make_polars_extension_type,
)
from orcapod.logical_types.base_logical_type import BaseLogicalType


class Celsius:
    def __init__(self, degrees: float) -> None:
        self.degrees = degrees


class LogicalCelsius(BaseLogicalType):
    logical_type_name = "example.celsius"
    python_type = Celsius

    _metadata = b'{"layout":2,"value_hash":"stored"}'
    _arrow = make_arrow_extension_type(
        "example.celsius",
        pa.float64(),
        _metadata,
        also_reads=(b'{"layout":1,"value_hash":"stored"}',),
    )()
    _polars = make_polars_extension_type("example.celsius", pa.float64(), _metadata.decode())()

    def get_arrow_extension_type(self) -> pa.ExtensionType:
        return self._arrow

    def get_polars_extension_type(self) -> pl.BaseExtension:
        return self._polars

    def python_to_storage(self, value: Any, converter: Any = None) -> float:
        return value.degrees

    def storage_to_python(self, storage_value: Any, converter: Any = None) -> Celsius:
        return Celsius(storage_value)


celsius = LogicalCelsius()
print(logical_type_identifier(celsius).text)
# example.celsius;7b226c61796f7574223a322c2276616c75655f68617368223a2273746f726564227d
print(celsius.readable_extension_metadata())
# (b'{"layout":2,"value_hash":"stored"}', b'{"layout":1,"value_hash":"stored"}')
```

Rules for an identifier:

- The extension name must not contain `;` (registration raises `ValueError`).
- Use a JSON object with a fixed key order and spacing. Write `value_hash` as
  `stored`, `sha256`, or a label in the form `<algorithm>_v<N>` with a positive
  integer version. Import the label constant from the algorithm's module.

### Migrating a custom ignore-list type

Set `VALUE_HASH` in your `IgnoreListLogicalType` subclass to the same algorithm label
constant already used for `HASH_LABEL` in your `IgnoreListHandler` subclass. The logical
type's inherited metadata writer uses `VALUE_HASH`, and registration raises `ValueError`
if the declaration is missing. Your handler's `HASH_LABEL` stays the source of the label
on the digest it returns.

If you write metadata directly, pass the same label as the third argument to
`ignore_metadata(version, ignore, value_hash)`. When reading it, unpack
`parse_ignore_metadata(metadata)` as `(version, names, value_hash)`.

```python
import hashlib
import json
from dataclasses import dataclass

from orcapod.logical_types.ignore_list import (
    IgnoreListHandler,
    IgnoreListLogicalType,
    ignore_metadata,
    parse_ignore_metadata,
)
from orcapod.logical_types.registry import LogicalTypeRegistry

READING_HASH_LABEL = "reading_v1"


@dataclass
class Reading:
    amount: int
    unit: str


class LogicalReading(IgnoreListLogicalType):
    EXTENSION_NAME = "example.reading"
    STORAGE_TYPE = pa.large_string()
    VERSION = 1
    OPTIONS = frozenset({"unit"})
    VALUE_HASH = READING_HASH_LABEL
    python_type = Reading

    def python_to_storage(self, value: Reading, converter=None) -> str:
        return json.dumps([value.amount, value.unit])

    def storage_to_python(self, storage_value: str, converter=None) -> Reading:
        return Reading(*json.loads(storage_value))


class ReadingHandler(IgnoreListHandler):
    EXTENSION_NAME = LogicalReading.EXTENSION_NAME
    OPTIONS = LogicalReading.OPTIONS
    HASH_LABEL = READING_HASH_LABEL

    def digest(self, obj: Reading, ignore: frozenset[str]) -> bytes:
        unit = "" if "unit" in ignore else obj.unit
        return hashlib.sha256(json.dumps([obj.amount, unit]).encode()).digest()


reading_type = LogicalReading(ignore=["unit"])
LogicalTypeRegistry().register_logical_type(reading_type)
metadata = ignore_metadata(LogicalReading.VERSION, reading_type.ignore, READING_HASH_LABEL)
assert metadata == logical_type_identifier(reading_type).metadata
version, names, value_hash = parse_ignore_metadata(metadata)
print(version, names, value_hash)
# 1 ('unit',) reading_v1
assert ReadingHandler().hash_ignoring(Reading(20, "C"), names).method == value_hash
```

## Reading data stored under another identifier

`readable_extension_metadata()` returns every stored metadata value the type can read, the
current one first. `BaseLogicalType` takes it from `make_arrow_extension_type` (the type's
own metadata plus `also_reads`); override it if you build the extension type yourself.

When Orcapod reads a stored column it looks the logical type up by extension name, then
compares the stored metadata with that list:

- **Listed:** the column is read and given the type's *current* identifier. List an older
  value only if the current code decodes that layout correctly.
- **Not listed:** `LogicalTypeIdentifierError`, naming the column, the stored identifier
  and what this installation can read. Orcapod never falls back to the raw storage type or
  to the current version of the type.

```python
from orcapod.logical_types import LogicalTypeIdentifierError

stored = pa.table(
    [pa.array(["/data/a.txt"], pa.large_string())],
    schema=pa.schema(
        [
            pa.field(
                "location",
                pa.large_string(),
                metadata={
                    "ARROW:extension:name": "orcapod.path",
                    "ARROW:extension:metadata": '{"version":7}',
                },
            )
        ]
    ),
)
try:
    converter.load_logical_types(stored)
except LogicalTypeIdentifierError as error:
    print(error.column, error.stored.name, error.stored.metadata)
    print(error.readable)
# location orcapod.path b'{"version":7}'
# (b'{"value_hash":"stored","version":1}', b'')
```

### Data written before identifiers existed

Path, UPath, UUID, File and Directory still accept the empty metadata written before
identifiers were introduced.

### Migrating jobs and schemas from earlier development builds

The later versioned metadata without `value_hash` is
unreadable. A saved job or schema that references an identifier with that metadata fails
at load time. Use the Orcapod version that wrote the file if you need to open it. To
migrate, recreate the job or schema from the original pipeline under the current version,
save it again, and recompute the affected results.
