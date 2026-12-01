# ITL-1837: SpiralDB store, stage A (dependency, identity record, codec)

Stage A of using SpiralDB as a job's pipeline and result database (ITL-1446). It carries
the still-valid parts of PRs 589 (ITL-1495) and 590 (ITL-1497) onto current `main`, and the
manifest-in-metadata part of PR 595 (ITL-1498). Those branches were sources to copy from;
none is merged. Nothing here is public: no way to open a store exists, and
`SpiralDBConnector` still refuses every write (`SpiralDBWriteNotSupportedError`).

## The store format is provisional

Everything this stage defines about what a store table holds is **provisional**: outside
the 0.4.0 freeze, free to change until the store is switched on (a later stage, with a
developer decision). That covers the identity record's keys and values, the manifest's
header and chunking, the codec's physical encoding and its name escape. Both markers say
so: the identity record's format is `orcapod.spiral_store.draft`
(`spiral_store_identity.STORE_FORMAT`), the manifest's `orcapod.spiral_store.draft`
version 0 (`spiral_store.MANIFEST_FORMAT`). When the format is fixed it gets a new marker,
and what to do with draft tables is decided then. No golden value pins any of it.

## 1. spiral-sdk 0.16.78

Table metadata arrives in two steps: `KeyedTable.get_metadata` first appears in 0.16.76,
and `set_metadata` in 0.16.77 (neither is in 0.16.74 or 0.16.75). The Python files of
0.16.77 and 0.16.78 are identical; only their native libraries differ. 0.16.78 is kept
because it is the release the table metadata, the type rules and the entry limits were
measured with (live, 2026-11-26), and it is the last release before the keyed-table
deprecation of 0.16.79. Compared with `main`'s 0.16.74, the Python layer of 0.16.78 changes
only those two methods (and the generated service schemas); the snapshot pinning
(`keyed_table_by_id(..., asof=)`), projection (`scan(columns=)`) and key ranges `main` uses
are untouched there.

0.16.79 (2026-11-27) is newer but not chosen: it marks keyed tables deprecated, and
`Client.keyed_table`, `keyed_table_by_id` and `Project.create_keyed_table` each issue a
`DeprecationWarning`. Every SpiralDB path of Orcapod (the source, the connector, the store)
is on keyed tables. Its other change is a description of the ingest writer's lifetime.

The bump is a dependency change for the developer to approve; it is one commit of its own
(`pyproject.toml`, `uv.lock`, `RELEASING.md`).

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

Store mode in `SpiralDBConnector` and `ConnectorArrowDatabase` (create on first write, find
by name, the identity and manifest checks, data-context checks, listing for stale layouts),
the write rules of ITL-1386 for the store, the one-writer lease, the public switch-on with
save and load, and every table kind end to end.
