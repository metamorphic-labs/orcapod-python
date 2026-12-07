# ITL-1837: SpiralDB store, stage A (dependency, identity record, codec)

Stage A of using SpiralDB as a job's pipeline and result database (ITL-1446). It carries
the still-valid parts of PRs 589 (ITL-1495) and 590 (ITL-1497) onto current `main`, and the
manifest-in-metadata part of PR 595 (ITL-1498). Those branches were sources to copy from;
none is merged. Nothing here is public: no way to open a store exists, and
`SpiralDBKeyedConnector` still refuses every write (`SpiralDBWriteNotSupportedError`).

## The store format is provisional

Everything this stage defines about what a store table holds is **provisional**: outside
the 0.4.0 freeze, free to change until the store is switched on (a later stage, with a
developer decision). That covers the identity record's keys and values, the manifest's
header and chunking, the codec's physical encoding and its name escape. Both markers say
so: the identity record's format is `orcapod.spiral_store.draft`
(`spiral_store_identity.STORE_FORMAT`), the manifest's `orcapod.spiral_store.draft`
version 0 (`spiral_store.MANIFEST_FORMAT`). When the format is fixed it gets a new marker,
and what to do with draft tables is decided then. No golden value pins any of it.

## 1. spiral-sdk 0.16.80

Table metadata arrives in two steps: `KeyedTable.get_metadata` first appears in 0.16.76,
and `set_metadata` in 0.16.77 (neither is in 0.16.74 or 0.16.75). The table metadata, the
type rules and the entry limits were measured live with 0.16.78 (2026-11-26). Compared with
`main`'s 0.16.74, the Python layer changes only those two methods (and the generated service
schemas); the snapshot pinning (`keyed_table_by_id(..., asof=)`), projection
(`scan(columns=)`) and key ranges `main` uses are untouched.

The pin is 0.16.80 (2026-12-01), the newest release, at the developer's request: the newest
SDK, provided the keyed-table deprecation can be silenced in a targeted way. 0.16.79 marks
keyed tables deprecated: `Client.keyed_table`, `keyed_table_by_id` and
`Project.create_keyed_table` each call `warn("Keyed tables are deprecated.",
DeprecationWarning, stacklevel=3)`, so the warning is attributed to the module that calls
the SDK. 0.16.80 changes nothing else Orcapod uses (it removes the duration types, which
the store already refuses). Orcapod's only module that opens or creates keyed tables is
`orcapod.databases.spiraldb_keyed.connector` (the schema migration script opens and creates
through its helpers `_open_keyed_table` and `_create_keyed_table`); before each open or
creation it puts one filter FIRST in the filter list: action `ignore`, that exact message,
`DeprecationWarning`, and that module only (`_ignore_keyed_table_deprecation`). First, not
merely present, because the first matching filter wins: a filter added after an earlier
open (`simplefilter("error")`, `pytest.warns`, a recording `catch_warnings`) would
otherwise rank ahead of it. `filterwarnings` removes the older copy before inserting, so
the list never grows. A user's own call to the SDK, another message and another category
still warn. It is installed before each open, not once at import, because a
`warnings.catch_warnings` block (pytest wraps every test in one) drops a filter added
inside it, and it uses no `catch_warnings` itself, which is not safe with threads.
`tests/test_databases/test_spiraldb_keyed_table_deprecation.py` checks both sides with the
real SDK client over a stub native client, and the fake SDK warns as 0.16.80 does (rule
`deprecated`). Not tested: Python 3.14's context-aware warnings (the default of the
free-threaded build), where `catch_warnings` filters are context-local; CI covers Python
3.11 to 3.13 only.

The live conformance run on 0.16.80 (2026-12-01, as the agent workload, in the
conformance dataset of the test project) found one measured rule change: a keyed-table
write of a `duration[s]` column, which 0.16.78 refused, is accepted and read back with the
same unit and value (the same case run again with 0.16.78 is still refused, so the change
comes with the SDK, not the service). The fake follows 0.16.80 (rule `unsupported`), the
refusal test no longer lists durations, and
`test_a_duration_is_stored_and_read_back_as_given` checks the read-back. The store codec
still refuses durations: whether it stores them is ITL-1852. `main`'s CI keeps the 0.16.78
rules until this pin merges. Side effect of the run: the existing fixed table
`store_codec_refusals` got a new version at 2026-12-01 23:41:50 UTC with a new column
`d: duration[s]` and one row (`k = "r0"`, one second), and the read-back check wrote that
same row again at 23:44:22 UTC. No table was created. A SpiralDB source over a duration
column reads it as any source does: the Arrow type is kept and the Python type is `Any`;
no test pins it.

Keyed tables are on their way out; their replacement (Tables, with branches and commits)
has no primary key and no table metadata. The move is ITL-1846. The conformance tests ran
live on 0.16.80 before the pin moved.

The bump is a dependency change for the developer to approve; it is one commit of its own
(`pyproject.toml`, `uv.lock`, `RELEASING.md`, the filter and its tests).

## 2. The fake's table metadata

`tests/test_databases/fake_spiral_sdk.py`, rule `table-metadata` (measured live with
0.16.78 on 2026-11-26): bytes by text key; an upsert that never deletes (an empty value is
stored); not versioned (every snapshot, `asof` included, sees the latest; a metadata write
makes no snapshot); readable before any row; a key over 255 UTF-8 bytes, or a key and value
together over 8,192 bytes, is refused with status 400 and nothing is written. Upserts of
different keys from two clients are all kept, and a reader never sees a half-written file.

## 3. The identity record

`src/orcapod/databases/spiral_store_identity.py`, on `main`'s shared rule
(`store_table_names.py`, ITL-1552): the table name is
`store_table_name(path, hint_length=96, digest_length=64)`. The label
`SPIRAL_TABLE_NAME_LABEL` stays defined there only, and no golden group is added (PR 589's
`spiral_table_name` group is not carried over); `test_store_table_names.py` keeps the test
vector.

The table's metadata records, as four entries: the store format, the full path (compact
UTF-8 JSON array), the layout (the path's last component) and the data context of the
writer that created it. A table whose record is partial, of another format, unreadable, or
of another path than the one looked up raises `SpiralStoreTableCollisionError`; a table with
none of the entries is unmarked (`None`), for the caller to judge.

## 4. The codec

`src/orcapod/databases/spiral_store.py` (pure; no client), from PR 590 with PR 595's
manifest functions. Names (`encode_name`), types (`physical_schema`, `encode_rows`,
`decode_rows`), refusals before anything is written (`REFUSALS`), and the manifest: the
record path, the kind, the logical schema and the stored names at every depth, as one
payload (`manifest_bytes`) cut into metadata entries of at most 8,000 bytes
(`manifest_entries`) under a header naming the format, version, chunk count and a SHA-256 of
the payload (`payload_digest`; renamed from PR 595's `sha256` key, which the hash label rule
reads as a label literal). A header names exactly its chunks, so chunks of an earlier,
longer manifest are never read.

`main`'s type matrix gained four rows after PR 590 (ITL-1372): a live logical type in a
struct child, a list item and a map value, and in dictionary values. The codec refuses all
four, naming the column: it records a logical type only on a whole column, and a dictionary
is an encoding it refuses. They are now listed as expected refusals; the four rows and the
round trip of every other row in one manifest pass.

### Measured live with spiral-sdk 0.16.78 (2026-11-26, throwaway tables; PR 590)

| What | Result |
|---|---|
| booleans, integers (`uint64` max), floats (signed zeros and NaN payloads, `float16` too), `decimal128/256`, `date32`, `date64` off midnight, `null` | kept bit for bit |
| timestamps of every unit, with and without a zone, every `int64` value | kept bit for bit: written as they are |
| `time32` / `time64` within a day | kept; outside one day the whole write is refused, so times are written as integers |
| `decimal32/64` | come back as `decimal128`: written as such, restored |
| strings, binaries, lists | come back in their small variants: normalized on read |
| struct fields | sorted by name at the top level (not inside a list): restored by name |
| map `keys_sorted` | dropped: restored from the manifest |
| a null fixed-size list of structs | kept |
| a null struct item inside a list | kept by the service; refused by the codec, which does not carry a struct's validity yet |
| a null struct at the top level, an empty struct, `fixed_size_binary`, `duration`, `interval` | refused |
| column and struct field names | refused: a `__` or `$` prefix, any `.`, exactly `*`, the empty name; NUL is cut silently. The codec's escape covers each |
| a write of no rows | publishes nothing; a key-only write is refused |

## What is left (later stages of ITL-1446)

Store mode in `SpiralDBKeyedConnector` and `ConnectorArrowDatabase` (create on first write, find
by name, the identity and manifest checks, data-context checks, listing for stale layouts),
the write rules of ITL-1386 for the store, the one-writer lease, the public switch-on with
save and load, and every table kind end to end.
