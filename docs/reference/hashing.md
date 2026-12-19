# Hashing Reference

This document is a developer-facing reference for every hash computation site in the
orcapod-python framework. For conceptual background on pipeline, content, and node identity, see [Identity & Hashing](../concepts/identity.md).
Every hash listed here that Orcapod stores or embeds in a name is pinned as a golden value;
how released values are protected is described in [Golden Hashes](golden-hashes.md). A
release freezes the golden values outside the [provisional files](golden-hashes.md#provisional-files).
The identities of provisional features and hashes downstream may change in a later release.

---

## Hash Site Index

The table below summarises all 15 hash computation sites across the six usage groups
documented in the sections that follow. (Site 6b is numbered alongside site 6 rather than
appended, because it is a variant of the same system tag mechanism.)

| # | Site | Algorithm | Output format | One-line guarantee |
|---|------|-----------|---------------|--------------------|
| 1 | `content_hash()` | Streams, invocations and nodes combine the pipeline hash and source chain (`content_hash_v1`). Root sources, datagrams and standalone pods use their own identity rules (§1a) | `ContentHash` | Identifies the computation and its bound sources, or the object's own semantic identity |
| 2 | `pipeline_hash()` | `SemanticAwarePythonHasher` → JSON + SHA-256 | `ContentHash` | Unique per pipeline topology + schema; data-exclusive |
| 3 | Schema hash (system tag column naming) | `SemanticAwarePythonHasher.hash_object((hash_schema(tag), hash_schema(data))).to_hex()` over the Arrow schemas | Full hex digest (`str`) | Unique per Arrow `(tag, data)` schema pair; embedded in system tag column names |
| 4 | Default `source_id` of an in-memory source | `"<kind part>:" + StarfixArrowHasher.hash_table(table).to_string()` | `str`, `<kind>_v<N>:<algorithm label>:<hex>` | Unique per kind, implementation version and raw table content; the hash is the source's name when none is given |
| 5 | Per-row `record_id` (system tag value) | `stream_builder.row_identifiers` writes `row_<n>` or the canonical JSON of the key columns; a `Constant`'s is `stream_builder.value_row_identifiers`, the labelled `arrow_v1` hash of its row's values | `str` (`large_string`) | Names the row within its source; stable as long as its position, its key or (`Constant`) its values are |
| 6 | Join system tag suffix | `stream.pipeline_hash().to_hex()` + `:{idx}` appended to column name | Column name suffix | Unique per `(input topology, canonical join position)`; encodes full join lineage in column name |
| 6b | Aggregating operator system tag fold | SHA-256 of the canonical JSON list of member values, after the operation's label, for both system tags | `"<fold label>:<hex>"` `str`, plus a column name suffix | Deterministic per ordered member set; keeps system tags scalar through a many-to-one reduction |
| 7 | Entry id (`row_ids.entry_id`) | `StarfixArrowHasher.hash_table(tags + system_tags + INPUT_DATA_HASH_COL)` | `ContentHash`; stored as `bytes` (`b"method:digest"`) | Unique per `(tag lineage, input_data content)`: an entry of the pipeline table |
| 8 | Instance id (`row_ids.instance_id`) | `StarfixArrowHasher.hash_table(entry id + source-info tokens in name order)` | `ContentHash`; stored as `bytes` | Unique per `(entry, provenance of the input)`: one arrival of an entry; the pipeline table's lookup column |
| 8b | Record id (`row_ids.record_id`) | `StarfixArrowHasher.hash_table(node content hash + node hash + instance id + result id)` | `ContentHash`; stored as `bytes` | Unique per `(node, instance, result)`: names a pipeline table row and is the table's key |
| 9 | Side-effect log key | the entry id (site 7) of the delivered row | `bytes` | Unique per `(tag lineage, input_data content)`; pod-version scoped via table path (`uri` + `pipeline_hash()`) |
| 10 | `invocation_hash` | `f"{serialize(pipeline_hash_ch)}::{serialize(entry_id_hash_ch)}"` | `str` | Unique per `(pod topology, tag lineage, input_data content)`; pod-version scoped via table path |
| 11 | Output schema hash | `SemanticAwarePythonHasher.hash_object((hash_schema(output Arrow schema),)).to_hex()` | `str` (bare hex digest) | Unique per Arrow schema of the declared outputs; embedded in function URI |
| 12 | `run_id` | `uuid.uuid4().hex[:16]` | 16-char hex `str` | Non-deterministic; unique per pipeline execution |
| 13 | `snapshot_hash` | `hashlib.sha256(sorted labelled leaf content hashes joined by newline).hexdigest()[:16]` | 16-char hex `str` | Unique per `(DAG leaf topology + data state)` at run time |
| 14 | `datagram_uuid` | `uuid7()` normalised to `stdlib uuid.UUID` | `uuid.UUID` | Unique per datagram instance; time-ordered; not a content hash |

---

## The hash label rule

A `ContentHash` pairs a **label** (`method`) with a digest. One rule holds for every hash
Orcapod computes (developer, November 15, 2026; ITL-1154, revising ITL-945):

> **A hash always carries its label, except where it is written into a name, whose grammar
> fixes which algorithm produced it.**

| # | Rule |
|---|------|
| 1 | A label names the algorithm that produced the digest and nothing else. "Algorithm" is the whole hashing procedure: the canonical form, any preparation, the encoding and the digest function. |
| 2 | The format is `<algorithm>_v<N>` with an integer `N`; a label never contains `:`. In v0.3 every label is `_v1`. The file content hash keeps `sha256`, the name of the digest function applied to the file's bytes: the one exception. |
| 3 | A label changes only when its algorithm would give an existing input a different digest. A change that leaves existing digests alone keeps the label. |
| 4 | **A hash fed into another hash carries its label.** A nested hash in a structure is `{"__type__": "hash", "label": "<label>", "digest": "<hex>"}`; a value-hashed cell in a table is `<identifier>::<label>:<digest>`; the entry-id preimage, the operator-cache row, the pandas value hash and a directory's file entries take `b"<label>:" + digest`; the run snapshot takes `"<label>:<hex>"`. So two algorithms that happen to produce the same digest never feed the same input (a `File` whose bytes are some value's canonical JSON, and that value's `semantic_v1` hash), and renaming a label moves every hash it feeds. (This reverses ITL-945's rule 6, "a label never enters a hash computation".) |
| 5 | A hash stored as a value in its own column or field carries its label: `"<label>:<hex>"` as text, `b"<label>:" + digest` in a binary column. |
| 6 | A hash inside a name is the bare hex digest: path components, column names, the function `uri`, operator identity, source-node slot names, the run URI. The name's grammar fixes which algorithm produced the digest. A name that is later fed into a hash (the function `uri` in a pod's identity, system-tag column names in an entry-id table) is still a name: its digest moves whenever what it was computed from moves. |
| 7 | **Source ids.** Every source id is `<kind>_v<N>:<name>` (ITL-1425): the kind part names the kind and implementation version that read the data, and Orcapod always adds it. The name is the given `source_id`, used exactly as given (`csv_v1:units`), or a default: `<label>:<hex>` when built from a hash (`dict_v1:arrow_v1:<hex>`), the location when built from where the data lives (`csv_v1:<path>`), or the job path, node content hash and writer hash for a job-backed derived source (`derived_v1:<job path>:content_hash_v1:<hex>:node_hash_v1:<hex>`). A source id is split at its first `:`; the kind part never holds one. A value folded by an operation is `<operation label>:<hex>` (`batch_v1:<hex>`, `group_v1:<hex>`). A derived source over another source needs a `source_id` (ITL-1313). See "Default source ids and row identifiers". |
| 8 | **Record ids.** A record id is the row identifier itself, as text: `row_<n>` (the position) or the canonical JSON of the key columns (`{"unit":"u1","time":1700000000}`). A record id is an opaque identifier string for the record, never treated as a hash of anything, whatever it is derived from (a position, key text, a hash, a lineage fold); some record ids carry information that is easy to extract, which nothing relies on. It holds no source id; the source id is the other system tag. A folded record id is `<operation label>:<hex>`, like a folded source id; a `Constant`'s is derived from the labelled `arrow_v1` hash text of its values (ITL-2213). A source-info token is `<source id>::<record id>::<column>`. A record id holds key values, which may contain `::`; a source id and a column name never do (both are refused), so a token is split at its first and its last `::` only. |
| 9 | A random identifier (`uuid7`, `uuid4`: datagram and result ids, run ids) is not a hash and carries no label. |
| 10 | **Handler routes.** A value handler describes its value as tagged data (`Encoded`), hashed by `semantic_v1`: `bytes` / `bytearray` as `{"__type__": "bytes", "hex": ...}`, `uuid.UUID` as `{"__type__": "uuid", "hex": ...}`. It returns a labelled hash of its own only when the identity needs a dedicated algorithm: external content (`File`, `Directory`) or a library value's canonical form (`numpy.ndarray`, torch, pandas, Polars, `pa.Table`, a Polars expression). |
| 11 | **Column value handlers.** The type identifier's `value_hash` selects the algorithm. A handler for a labelled column declares `HASH_LABEL` and returns a `ContentHash` with that label. A UUID column declares `stored`, and a bare `uuid.UUID` keeps its tagged value hash. |
| 12 | A logical type declares its value hash label in the `value_hash` key of its extension metadata. A type hashed as stored declares `stored`. Native containers carry the innermost element's declaration through its embedded identifier. |
| 13 | Each label is defined in exactly one place, in code beside its algorithm. The type imports the label constant when writing its metadata. The data context file names the hasher class. |

**Grammar restrictions.** The encodings above decode in one way only because: the registry
refuses `;` in an extension name, so the identifier text `<extension name>;<hex of the
metadata>` splits at its one `;`; the extension metadata is written as hex, so nothing after
the `;` is a `:`; and a label contains no `:`, so `<label>:<digest>` splits at its first `:`.
The container cell keeps its element count prefix, so it is self-contained and does not
depend on the cell boundary. `tests/test_hashing/test_hash_grammar.py` fails if any of these
stops holding.

Hash labels:

| Label | Names | Defined in |
|---|---|---|
| `semantic_v1` | the structure hash: a Python structure expanded to tagged JSON, SHA-256 of its canonical text | `SEMANTIC_HASH_LABEL`, `hashing/semantic_hashing/semantic_hasher.py` |
| `arrow_v1` | the hash of an Arrow table Orcapod builds, under the float rule (`-0.0` as `0.0`, every NaN as one; §9) | `ARROW_HASH_LABEL`, `hashing/arrow_hashers.py` |
| `arrow_strict_v1` | the same Arrow table hash by bits, without the float rule, where a value's representation is an Arrow table: a pyarrow `Table` or `RecordBatch` given as a value (§9) | `ARROW_STRICT_HASH_LABEL`, `hashing/arrow_hashers.py` |
| `arrow_schema_v1` | the Arrow schema hash: every schema that enters an identity ("The Arrow schema hash", §8) | `ARROW_SCHEMA_HASH_LABEL`, `hashing/arrow_hashers.py` |
| `arrow_ordered_v1` | the Arrow table hash with column and struct-field order included, by bits (§9), fed into the pandas value hash | `ARROW_ORDERED_HASH_LABEL`, `hashing/arrow_hashers.py` |
| `directory_v1` | the directory hash: a SHA-256 Merkle tree over the entries, file leaves taken with their label | `DIRECTORY_HASH_LABEL`, `hashing/directory_hashers.py` |
| `ndarray_v1` | the array value hash (§8) | `NumpyArrayHandler.HASH_LABEL`, `hashing/semantic_hashing/builtin_handlers.py` |
| `pandas_dataframe_v1` | the `pandas.DataFrame` value hash (§10) | `PANDAS_DATAFRAME_HASH_LABEL`, `hashing/pandas_value_hash.py` |
| `pandas_series_v1` | the `pandas.Series` value hash (§10) | `PANDAS_SERIES_HASH_LABEL`, `hashing/pandas_value_hash.py` |
| `torch_tensor_v1` | the torch tensor value hash (§8): the element digest, then `requires_grad`, the lazy conjugate and negative bits, the strides and the class | `TORCH_TENSOR_HASH_LABEL`, `logical_types/torch_type.py` |
| `spiraldb_entry_v1` | the SpiralDB entry reference value hash: starfix's strict digest of the entry's content as spiral-sdk returns it (one value with its Arrow field and metadata, under a fixed column name); the reference's table, version, key, column and service are not part of it (ITL-1789) | `SPIRALDB_ENTRY_HASH_LABEL`, `logical_types/spiraldb_entry_type.py` |
| `polars_expr_v1` | the Polars expression hash (§1c) | `POLARS_EXPR_HASH_LABEL`, `hashing/semantic_hashing/polars_expr.py` |
| `polars_dataframe_v1` | the Polars DataFrame value hash (§1e) | `PolarsDataFrameHandler.HASH_LABEL`, `hashing/semantic_hashing/builtin_handlers.py` |
| `polars_series_v1` | the Polars Series value hash (§1e) | `PolarsSeriesHandler.HASH_LABEL`, `hashing/semantic_hashing/builtin_handlers.py` |
| `function_signature_v1` | the stored function signature hash: a function's declared interface ([Data function types](data-function-types.md)) | `FUNCTION_SIGNATURE_HASH_LABEL`, `core/data_function.py` |
| `function_content_v1` | the stored function content hash: its source text from the `def` line on ([Data function types](data-function-types.md)) | `FUNCTION_CONTENT_HASH_LABEL`, `core/data_function.py` |
| `pipeline_identity_v1` | a publication's job hash: SHA-256 of the canonical JSON list of every compiled node of the job, each the labelled text of its content (for a source node the bound source's content hash, or for a slot a loaded job could not rebuild the one its saved binding records, null for a slot that is not bound; for any other node null when a source node above it is null, else its content hash), pipeline hash and node hash, sorted; no label, description, author, database binding or run state enters (ITL-2168) | `PIPELINE_IDENTITY_HASH_LABEL`, `pipeline/repository.py` |
| `pipeline_document_v1` | a publication's document hash: SHA-256 of the canonical JSON of the saved job without `orcapod_version` (job and blueprint), without the run's `run_id`, `status`, `unbound_sources` and `expected_rows`, with the blueprint edges sorted; stored beside `job_hash` so that deciding whether to append a version reads metadata only (ITL-2168) | `PIPELINE_DOCUMENT_HASH_LABEL`, `pipeline/repository.py` |
| `batch_v1` | the folded source id and record id of `Batch` (site 6b) | `BATCH_FOLD_LABEL`, `core/operators/batch.py` |
| `group_v1` | the folded source id and record id of `GroupBy` (site 6b), and the merged source-info token of a data-tag group key | `GROUP_BY_FOLD_LABEL`, `core/operators/group_by.py` |
| `join_v1` | the merged source-info token of a key that is a data-tag on several inputs of a `Join` (site 6b) | `JOIN_FOLD_LABEL`, `core/operators/join.py` |
| `source_chain_v1` | SHA-256 of the canonical tuple `(entry, [upstream source chains])` | `SOURCE_CHAIN_HASH_LABEL`, `core/identity_chains.py` |
| `name_chain_v1` | SHA-256 of the canonical tuple `(entry, [upstream name chains])` | `NAME_CHAIN_HASH_LABEL`, `core/identity_chains.py` |
| `content_hash_v1` | SHA-256 of the canonical tuple `(pipeline_hash, source_chain)` for a stream, invocation or node, with both hashes labelled | `CONTENT_HASH_LABEL`, `core/identity_chains.py` |
| `node_hash_v1` | SHA-256 of the canonical tuple of the pipeline hash and name chain | `NODE_HASH_LABEL`, `core/identity_chains.py` |
| `sha256` | the file content hash: SHA-256 of the file's bytes | `SHA256_ALGORITHM`, `hashing/hash_utils.py` |

Where a hash appears, and in which form:

| Form | Where |
|---|---|
| Labelled value | `__input_data_hash`, `__output_data_hash`, `__node_content_hash`, `__pipeline_instance_id`, the pipeline table's record id (`__pipeline_record_id`), the side-effect log's key and its `entry_id` column, the operator cache's `__pipeline_entry_id`, the record id (`_record_hash`) of operator-node and cached-source tables, the `_content_hash` column, the hashes in a saved job file, `InvocationContext.invocation_hash` |
| Labelled, inside a hash input | a nested hash in a structure: `{"__type__": "hash", "label": "<label>", "digest": "<hex>"}`; a value-hashed cell in a table: `b"<extension name>;<hex of the extension metadata>::<label>:" + digest` (the logical type's whole identifier, which the hashed field also keeps as its extension name and metadata, so the type is part of the hash of a column with no value too); the input data hash in the entry-id preimage, the entry id in the instance-id preimage and the instance id in the record-id preimage (§3); the node content hash in the operator-node record hash; the sink hashes of the run snapshot (site 13); the ordered Arrow digest in a pandas value hash (§10); a file's hash in a directory entry |
| Bare digest in a name | the function `uri` (its second component), the path components `schema:<pipeline digest>`, `instance:<content digest>` and `node:<content digest>`, system-tag column names, the operator `uri`, the function `uri` at the start of a function output's source-info token, source-node slot names, the run URI (`<job>@<snapshot>`) |
| Labelled hash inside a source id | every default source id built from a hash: `<kind part>:<label>:<hex>` for an in-memory source (`arrow_table_v1:`, `dict_v1:`, `list_v1:`, `data_frame_v1:`, then the labelled table hash) and `<kind part>:<job path>:<label>:<hex>` for a `DerivedSource` over a job node given no `source_id`, in both forms (`node.stored_source()` and `node.stored_source(tags_as_data=...)`). The labelled part for both is built by `hash_source_name` in `core/sources/source_ids.py`; `<fold label>:<hex>` of a folded source id (`fold_system_tag_values`) |

A function node's table in v0.3, with the values it stores:

```python
from orcapod import PipelineJob, function_pod
from orcapod.databases import InMemoryArrowDatabase
from orcapod.sources import DictSource
from orcapod.types import ContentHash


@function_pod(output_keys="doubled")
def double(x: int) -> int:
    return 2 * x


rule_store = InMemoryArrowDatabase()
rule_job = PipelineJob(name="my_pipeline", database=rule_store)
with rule_job:
    numbers = DictSource(
        data=[{"k": "a", "x": 1}], tag_columns=["k"], tag_only_columns=True, source_id="numbers"
    )
    _ = double.pod(numbers, label="double")
rule_job.run()

# A hash kept as a value carries its label.
rule_node = rule_job.double
print(rule_node.pipeline_hash())
# semantic_v1:c5017a4872a8f16b99ae544571d5f0459d59cb001451bde11021825f4c2c020f

# A hash inside a name is the bare digest: the function uri and the table path.
print(double.pod.uri)
# ('double', 'ba1e0a0db33c4ca8ffd67ba2b02ce05a00f0fd5b9d16ab8153cc540fd67e55be', 'v0', 'python.function.v1')
pipeline_table = next(p for p in rule_store.list_sources() if "_result" not in p)
print("/".join(pipeline_table))
# my_pipeline/double/ba1e0a0db33c4ca8ffd67ba2b02ce05a00f0fd5b9d16ab8153cc540fd67e55be/v0/python.function.v1/schema:c5017a4872a8f16b99ae544571d5f0459d59cb001451bde11021825f4c2c020f/pdb_v3

# Stored columns hold labelled hashes; the system-tag column name holds a bare digest.
stored = rule_store.get_all_records(pipeline_table)
print(ContentHash.from_prefixed_digest(stored["__input_data_hash"][0].as_py()))
# arrow_v1:000002fcbe7eec1821a57679d34084a583d8282798563aa706ecb9c0c24382580de4df
print(ContentHash.from_prefixed_digest(stored["__node_content_hash"][0].as_py()))
# content_hash_v1:d688b2f1a0a210237819bf8acbbde5a7f784dff473250504bc7f2d3d1510b17a
print(ContentHash.from_prefixed_digest(stored["__node_hash"][0].as_py()) == rule_node.node_hash())
# True
print([name for name in stored.column_names if name.startswith("_tag_source_id")])
# ['_tag_source_id::a6cc3f4239c696722e50039db2c30e3fbd35b07dbfe9e07fe406ca71b5035af2']
```

The path is `<job>/<function name>/<output-schema digest>/v<major>/<wrapper kind>/schema:<pipeline digest>/<table layout>`.
The path holds bare digests, but those digests were computed from labelled nested hashes:
renaming a label moves every hash it feeds, and with it the paths and keys built from them.

---

### Default source ids and row identifiers

!!! warning "Provisional"
    The [`tags_as_data` argument](../concepts/sources.md#provisional-sources) may
    change or be removed in a later version.

A source id is the source's name (rule 7), and every source id is `<kind>_v<N>:<name>`
(developer, November 23, 2026, ITL-1425). The kind part, `<kind>_v<N>`, is the class's
`SOURCE_KIND` (also its config type key: one vocabulary) and its `SOURCE_VERSION`, the
version of the kind's implementation (1 for every kind today); Orcapod always adds it, so the
id names the implementation that read the data. A `source_id` the user gives is the name,
used exactly as given by every source. With none, a source builds a default name. The id is
built only by `core/sources/source_ids.build_source_id` and taken apart only by
`parse_source_id`, which splits at the first `:` (the kind part never holds one; a name may).
Every default name is built in `source_ids.py` too: `hash_source_name` for one built from a
hash, `location_source_name` for one built from where the data lives, and `derived_source_name`
for a job node's stored results. A name never contains
`::`, the separator of a source-info value, and never starts or ends with `:`: a location
that does has no default, and the source refuses it until a `source_id` is given; a given
name that does is refused too, and so is a column name that holds `::` (developer, November
15, 2026: "every source ought to have some default naming convention for the source id that
reflects the category, but we should make it totally overridable"; November 16, 2026,
ITL-1154). A given name that starts like an id of a registered kind (`delta_table_v1:units`)
is kept as the name, after the reader's kind part (`csv_v1:delta_table_v1:units`), and
issues `SourceNameWarning`. A kind's version moves when a row read before a change could
read differently after it; a new version is a new source id, so a new source.
The provisional `DerivedSource` is an exception. It retains `derived_v1` when its default
record IDs move from positional IDs to folded upstream lineage (ITL-1564).

A derived source stamps fresh provenance. Its default record id is the labelled
`derived_row_v1` fold of the upstream pairs. It sorts by record-id column name and feeds
the name, upstream source-id value and upstream record-id value of each pair to
`fold_system_tag_values`, which hashes the resulting JSON array. A tagged derived source
can take explicit record-id key columns. An explicit empty key tuple requests positional
IDs and adds a positional-policy marker to its content identity.

| Source | Kind part | Default source id |
|---|---|---|
| `ArrowTableSource` | `arrow_table_v1` | `arrow_table_v1:arrow_v1:<hex>` of the table |
| `DictSource` | `dict_v1` | `dict_v1:arrow_v1:<hex>` of the table |
| `ListSource` | `list_v1` | `list_v1:arrow_v1:<hex>` of the table |
| `DataFrameSource` | `data_frame_v1` | `data_frame_v1:arrow_v1:<hex>` of the table |
| `DerivedSource` (a node's records; `node.stored_source()`) | `derived_v1` | `derived_v1:<job path>:content_hash_v1:<hex>:node_hash_v1:<hex>` of the job name, the node's content hash and the writer hash its rows hold (ITL-2237) |
| `DerivedSource` with `tags_as_data` | `derived_v1` | same default as the plain form for a job node. For an origin source, `source_id` is required (ITL-1313) |
| `CSVSource` | `csv_v1` | `csv_v1:<file path as passed>` |
| `DeltaTableSource` | `delta_table_v1` | `delta_table_v1:<path or URI of the table folder as passed>` |
| `SQLiteTableSource` | `sqlite_table_v1` | `sqlite_table_v1:<db path as passed>:main.<table>` (SQLite names a table `<schema>.<table>`; the main database's schema is `main`) |
| `PostgreSQLTableSource` | `postgresql_table_v1` | `postgresql_table_v1:<host>:<port>/<database>.<schema>.<table>` (the server the connection reached, then the three-part name, from `current_database()` and `current_schema()`; see below) |
| `DBTableSource` (any other connector) | `db_table_v1` | none: `source_id` is required. The connector protocol exposes no database address, and the table name alone does not say which database the table is in (developer decision, November 16, 2026) |
| `SpiralDBTableSource` | `spiraldb_table_v1` | `spiraldb_table_v1:<project>.<dataset>.<table>@<table id>` (Spiral's own table identifier, then SpiralDB's table id; `SPIRALDB_SOURCE_ID_HAS_TABLE_ID`) |
| `PollingSource` | `polling_source_v1` | `polling_source_v1:semantic_v1:<hex>` of `impl.identity()` (never its `repr`). Provisional (ITL-1314): not frozen with data context v1, and no golden value pins it |
| `CachedSource` | none of its own | the wrapped source's id |
| `SourceProxy` (a saved source that cannot be rebuilt) | none of its own | the saved id, rebuilt from the saved kind, version and name |

A saved source config holds the name (`source_name`) and the version (`source_version`)
apart, the kind being `source_type`; the id is rebuilt from them, never parsed out of one
string. Loaded where the class declares another version, the source is rebuilt as the
installed version, with that version's id (`SourceVersionWarning`); the saved id is never
rewritten. A config saved before ITL-1425 (a `source_id`, no `source_name`) is refused. A
job's input slot uses its source's name. A job-backed derived source without a supplied
`source_id=` uses the origin node's label as the slot name. The name enters the slot
and downstream node hashes through the name chain. Pipeline hashes, content hashes,
and stored paths are independent of the slot name.
| folded source id of `Batch` / `GroupBy` (a system-tag value, not a source) | | `batch_v1:<hex>` / `group_v1:<hex>` |

An in-memory default hashes the table as given, rows in the order they came in: the user may
have put them in that order on purpose. `hash_in_key_order=True` (a keyword of
`ArrowTableSource`, `DictSource`, `DataFrameSource` and `ListSource`; developer, November
21, 2026, ITL-1272: "we actually should take it explicitly as a parameter rather than always
hashing the sorted version of the data") hashes it with the rows sorted by the key columns
instead (`arrow_utils.key_row_order`): pyarrow's `sort_indices` over the key columns in the
order `record_id_columns` gives them, each ascending, nulls last, the rows then taken with
`take`. The same rows in any order then give one default source id and one content hash. The
order of the key columns is part of the content hash in every case (the key columns enter the
root-source identity in key order); the default source id changes with it only when the two
orders sort the table differently (keys `a = [1, 2, 3]` and `b = [10, 20, 30]` sort the table
the same way in either order, so both orders give one default source id and two content
hashes). No tie-break is needed: the source refuses a
null and a repeated key before anything is hashed (`stream_builder.row_identifiers`), and
every key type (string, integer, boolean, timestamp, date) sorts, so the order is total. It
is the sort of the canonical row order of an identity table (below) restricted to the key
columns, which needs neither the other columns nor a row-hash tie-break, since every key type
is `canonically_sortable`. The argument requires key columns and a hash-derived source ID.
A given `source_id` supplies the name directly. The builder still validates the table at
construction. Reading the builder result's `table_hash` computes the full digest from
the inputs captured at construction.
The source presents its rows in the order given either way. A saved job keeps the resolved
`source_id`, never the argument.

A location default names the data where it lives, so two sources of one kind share it only
when they read the same data. The generic `DBTableSource` knows no database, so it has no
default and refuses to be built without a `source_id`. A location whose parts cannot be
told apart has no default (`joined_location`): a SQLite table name holding `:`, a PostgreSQL or
SpiralDB name holding `.`, a PostgreSQL name holding `/`, a SpiralDB address or table id
holding `@`, a PostgreSQL address holding `::` (a socket directory holding it or ending with
`:`; `::` separates the parts of a source-info token). Such a source needs a `source_id`.

A PostgreSQL default names the server the connection reached (developer, November 18, 2026,
ITL-1267), as libpq reports it, so one database, schema and table name on two servers gives
two ids. The host is the name or address as given, or the directory of a Unix-domain socket;
never the address a name resolved to. A `hostaddr` given alone is the host.
A host name is written in lower case (`DB.Example.ORG` and `db.example.org` are one id); an
IPv6 address in brackets and in its exploded form, which holds no `::`
(`[0000:0000:0000:0000:0000:0000:0000:0001]` for `::1`); an IPv4 address and a socket
directory as given (a Windows one with its drive, `C:/PgSockets`, keeps its case too). The port is always the number used: a DSN without one uses the port of
a service file, else `PGPORT`, else libpq's compiled default (normally `5432`), so a DSN that
gives the port the connection would use anyway and one without it give one id. Two spellings of one server are two
ids (`localhost` and `127.0.0.1`), as two spellings of one CSV path are. A DSN, a `PGHOST`
or `PGHOSTADDR` setting or a service file that names several servers (`host=a,b`) gives no
default: the server reached can change from one connection to the next. Neither do
parameters that give a host beside a different `hostaddr` (`host=db.example.org
hostaddr=192.0.2.1`; `host=127.0.0.1 hostaddr=127.0.0.1` keeps a default, as do two spellings of
one IP address, compared by value, an IPv6 zone included: `host=0:0:0:0:0:0:0:1 hostaddr=::1`), wherever each
comes from. libpq takes each parameter from the DSN, else a service file, else the
environment; psycopg (3.1.17 or later, the version `orcapod[postgresql]` requires for this)
resolves a single host name of the DSN or `PGHOST` itself, when neither
gives a `hostaddr`, and passes the address it reached as `hostaddr`, which overrides a service
file's. So a service file's `hostaddr` beside a host name of the DSN or `PGHOST` changes
nothing (the connection goes to the named host, and the default stays), while beside a
Unix-socket directory, which psycopg does not resolve, it is the address used and there is no
default; and a service file's host beside a `PGHOST` that psycopg resolved has no default
(libpq reports the service file's host, the connection went to the `PGHOST` address). libpq
sends the connection to the address, so
the host name does not name the server, and two such DSNs with one host and two addresses
would share an id. A name that DNS, a hosts file or a tunnel sends to another server is not
seen in the parameters: two servers reached under one name that way share a default id and
need a `source_id`. The same holds for a name that means this machine: a socket directory
(`/var/run/postgresql`), `localhost` or a loopback address (`127.0.0.1`, `::1`). Two
machines that each read their own server that way get one default id for one table name
(`postgresql_table_v1:/var/run/postgresql:5432/d.public.t` on both), so when their rows or
provenance are combined, give each source a distinct `source_id`. No user name, password or other connection parameter enters the id.

A row's record id is its row identifier (site 5), chosen by `record_id_columns` (a column name
or several, in key order; every source accepts it):

| Row identifier | When |
|---|---|
| `row_<n>` | the row's position: the default of in-memory, CSV and Delta sources, or `record_id_columns=()` |
| `{"<column>":<value>,...}` | key columns: those named, or by default the primary key of a database table (SQLite, PostgreSQL, another connector) and of a SpiralDB table. Canonical JSON in key order, no spaces; `17` and `"17"` differ |

A key value must be a string, an integer, a boolean, a timestamp (developer, November 16, 2026), written
as ISO-8601 text from its stored integer (a naive timestamp without an offset, a zoned one in
UTC with `Z`, the fraction digits fixed by the unit), or a date, `YYYY-MM-DD`. Any other type
(floats, bytes, times of day, UUIDs, containers, logical types) is refused when the source is
built, and so is a null key value and a key repeated in two rows. A database table without a
primary key is refused unless `record_id_columns` names a key or asks for the position
(`()`); a SpiralDB table refuses `()`; a `PollingSource` needs `record_id_columns`, since a
position names a row only within its batch (ITL-1158).

Name a source (`source_id`) and a key (`record_id_columns`) when its results must stay
reusable as its data changes: a default in-memory source id is the hash of the whole table (in
key order with `hash_in_key_order=True`), and a position moves when rows are inserted or
reordered.

## Structure, source and name chains

A stream, invocation or job node carries three chains. `pipeline_hash()` describes the
structure. Each node hashes its typed source or name entry with the list of upstream
values for that chain. A slot uses `("source", bound_source_identity)` and
`("slot", slot_name)` as its entries. An uncaptured root source uses its source name,
and a raw stream uses `("slot", None)`. An entry of `None` marks a step with no local
contribution. Display labels do not participate.

Ordered groups use argument order. Commutative groups use the pipeline hash's canonical
order, including when a group contains other groups. Each chain sorts its own values
within a structural tie. Repeated inputs contribute at every position, and a shared
upstream is hashed once per chain.

`node_hash()` combines the pipeline hash and the name chain. `content_hash()`
combines the pipeline hash and the source chain for streams, invocations and nodes.
The combined hash carries the label `content_hash_v1`. A root source's own
content hash remains its address. Reading the source chain or
the combined content hash raises `UnboundSourceError` while a contributing slot is
unbound. Orcapod uses the combined hash for stored node rows and bound graph keys.
Unbound graph declarations use their node hashes. Pipeline hashes and capture keys
include every commutative input occurrence (ITL-1590). Stored table paths use the
pipeline hash.
The saved job format does not carry input symmetry yet. A loaded built-in with one
input uses the saved pipeline hash and hashes that input's chains, even when
its operator implementation is unavailable. An unavailable operator with multiple
inputs needs its input symmetry and reports an undefined identity for either chain
or combined hash.
A live custom operator supplies its argument symmetry for content identity. Auxiliary
chain reads still refuse custom symmetry. A read-only node can use the pipeline and
content hashes recorded in its descriptor and run metadata.

A polling source, including one wrapped in a cache, can report its source chain,
name chain, and node hash before it knows its schema. The node hash combines a
pending polling-source structure term with the name chain without polling. Once a batch
supplies the schema, the node hash combines the pipeline hash with the same name
chain. Computing a downstream content hash requires the schema. Downstream identities that
need the pipeline hash report that it is undefined until the schema is known.
Polling source chain reads use the memoized legacy content hash when available,
including when only the wrapped polling source has memoized it.
If computing that hash would call the polling implementation, the identity read
raises an undefined-identity error. This includes `name_chain()` and
`node_hash()` on a `Join` over a cold polling stream, even with a declared
schema. The legacy symmetry check uses the inputs' content digests to form a
set. The step 1 accessors report an undefined identity when that check needs
the polling implementation.

A plain derived source, including one wrapped in a cache, reports an undefined source chain while
a contributing slot of its origin is unbound. Chain accessors report an undefined
identity when they would have to build a lazy upstream from rows or hash a raw
Arrow stream's rows. A raw Arrow stream can report its node hash from its schema
and anonymous name. Once the raw stream has memoized its legacy content hash,
the new chains can reuse that digest.

## Hash site inventory

Every place Orcapod produces a digest, and every place it reads one, with its class
(ITL-1154). The classes follow the one-line rule above:

| Class | Form |
|---|---|
| into a hash | carries its label |
| stored value | carries its label (`"<label>:<hex>"` text, `b"<label>:" + digest` binary) |
| in a name | bare hex; the name's grammar fixes the algorithm |
| id from a recipe | no label (`uuid7`, `uuid4`; a record id is an opaque row identifier, never treated as a hash, even where derived from one) |
| display only | logs, observers, hooks, error text, in-memory keys and ordering: never stored, never hashed |

**A new hash site is added here, with its class.** `tests/test_hashing/test_hash_site_inventory.py`
runs a trace (`tests/test_hashing/hash_site_trace.py`) that records every library call site
producing a digest (`ContentHash`, `hashlib`, `uuid5`, starfix) or reading one (`.digest`,
`to_hex`, `to_string`, `to_prefixed_digest`, `str()`, comparison, `hash()`), and fails when a
call site is missing from the "Call sites" column below. The same plugin runs over a whole
test session with `-p tests.test_hashing.hash_site_trace`.

### Producers

| Location | What is hashed | Algorithm / label | Used as | Call sites |
|---|---|---|---|---|
| structure hasher | a Python value as a tagged JSON tree | SHA-256 of canonical JSON, `semantic_v1` | `pipeline_hash()`, structure-based `content_hash()` for root sources and standalone pods, type and function hashes, and names built on schema hashes | `hashing/semantic_hashing/semantic_hasher.py:SemanticAwarePythonHasher._hash_to_content_hash` |
| three-chain hashes | a typed entry with its list of upstream chains, or the pipeline hash paired with one chain | SHA-256 of canonical JSON, labelled `source_chain_v1`, `name_chain_v1`, `content_hash_v1` or `node_hash_v1` | chain inputs and outputs of the chain and combined identity accessors | `core/identity_chains.py:_hash`, `core/identity_chains.py:_pool_group`, `core/identity_chains.py:IdentityChainsMixin._identity_hash`, `core/identity_chains.py:IdentityChainsMixin._identity_chain_hash`, `core/identity_chains.py:IdentityChainsMixin._compute_identity_chains`, `core/identity_chains.py:IdentityChainsMixin._compute_identity_chains.<locals>.hash_chain`, `core/identity_chains.py:IdentityChainsMixin._compute_identity_chains.<locals>.<genexpr>`, `core/identity_chains.py:IdentityChainsMixin.content_hash`, `core/identity_chains.py:IdentityChainsMixin.node_hash`, `core/sources/polling_source.py:PollingSource._identity_node_pipeline_hash` |
| Arrow hasher | a table after the semantic visitor | starfix, `arrow_v1` (a table Orcapod built: float rule on); `hash_table_strict`: `arrow_strict_v1` (a pyarrow table given as a value: every bit counts); `hash_table_ordered`: `arrow_ordered_v1` (a library value's digest: every bit counts); `hash_schema`: `arrow_schema_v1` | datagram hashes, raw-stream identity table inputs, entry ids, row keys, default source ids, table values, deferred builder digests; every schema in an identity | `hashing/arrow_hashers.py:StarfixArrowHasher.hash_table`, `hashing/arrow_hashers.py:StarfixArrowHasher.hash_table_strict`, `hashing/arrow_hashers.py:StarfixArrowHasher.hash_table_ordered`, `hashing/arrow_hashers.py:StarfixArrowHasher.hash_schema`, `hashing/arrow_hashers.py:StarfixArrowHasher._digest`, `hashing/arrow_hashers.py:StarfixArrowHasher._digest_processed_table`, `hashing/arrow_hashers.py:StarfixArrowHasher.validate_table_for_hashing.<locals>.hash_validated_table`, `hashing/starfix_digest.py:_digest_table`, `hashing/starfix_digest.py:digest_schema` |
| Named source validation | zero rows with the preprocessed table's schema | starfix table digest with Orcapod's float rule | construction-time check of types and metadata, with the digest discarded | `hashing/arrow_hashers.py:StarfixArrowHasher.validate_table_for_hashing`, `hashing/arrow_hashers.py:StarfixArrowHasher._digest_processed_table` |
| file hasher | a file's bytes | SHA-256 of the bytes, label `sha256`. Hashers, cache writes, and data context loading reject other algorithms. Direct cache lookups for other labels miss (ITL-1155). Custom file hasher results are verified against SHA-256 of the file bytes. | `File` value hash | `hashing/hash_utils.py:hash_file`, `hashing/semantic_hashing/builtin_handlers.py:FileHandler.handle`, `hashing/file_hashers.py:verified_file_hash`, `hashing/file_hashers.py:canonical_file_hash`, `hashing/file_hashers.py:_validated_file_digest`, `hashing/hash_cachers.py:InMemoryHashCacher.put`, `hashing/hash_cachers.py:SqliteHashCacher.get`, `hashing/hash_cachers.py:SqliteHashCacher.put`, `hashing/postgres_hash_cacher.py:PostgresHashCacher.get`, `hashing/postgres_hash_cacher.py:PostgresHashCacher.put` |
| directory hasher | a directory tree | Merkle tree of SHA-256 entries, `directory_v1`; file leaves taken with their label. The handler verifies custom directory hashes against the library Merkle procedure. | `Directory` value hash | `hashing/directory_hashers.py:BasicDirectoryHasher.hash_directory`, `hashing/directory_hashers.py:_hash_dir`, `hashing/semantic_hashing/builtin_handlers.py:DirectoryHandler.handle`, `hashing/directory_hashers.py:verified_directory_hash`, `hashing/directory_hashers.py:canonical_directory_hash` |
| array value hash | an array: element digest, then order, byte order, struct layout | SHA-256, `ndarray_v1` (the element digest is a step of the same algorithm) | `numpy.ndarray` value hash | `logical_types/numpy_type.py:array_value_digest`, `logical_types/array_format.py:array_digest_v1` |
| tensor value hash | element digest, flags, strides, class | SHA-256, `torch_tensor_v1` | `torch.Tensor` value hash | `logical_types/torch_type.py:tensor_digest` |
| SpiralDB entry content hash | one Arrow cell from spiral-sdk with its field type, nullability and metadata under the fixed name `entry`, with no original table schema metadata or locator fields | starfix strict digest, `spiraldb_entry_v1` | `SpiralDBEntry` value hash (into a hash: a cell token of an `orcapod.spiraldb.entry` column, a bare reference's hash); held for the batch being hashed and per process and sign-in in the entry cache (display only: an in-memory key) | `logical_types/spiraldb_entry_type.py:entry_content_hash`, `core/sources/spiraldb_entries.py:_fetch_group`, `core/sources/spiraldb_entries.py:cached_content_hash`, `hashing/semantic_hashing/builtin_handlers.py:SpiralDBEntryHandler.handle` |
| pandas value hash | descriptor, `\0`, `b"arrow_ordered_v1:" + D`; inferred struct fields in `object` columns are sorted by name at every depth before computing `D` | SHA-256, `pandas_dataframe_v1` / `pandas_series_v1` | pandas value hash | `hashing/pandas_value_hash.py:pandas_frame_content_hash`, `hashing/pandas_value_hash.py:pandas_series_content_hash`, `hashing/labelled_hash.py:labelled_content_hash`, `hashing/semantic_hashing/builtin_handlers.py:PandasDataFrameHandler.digest`, `hashing/semantic_hashing/builtin_handlers.py:PandasSeriesHandler.digest` |
| Polars value hash | descriptor, `\0`, starfix digest called directly (a step of this algorithm) | SHA-256, `polars_dataframe_v1` / `polars_series_v1` | Polars value hash | `logical_types/polars_type.py:_digest`, `logical_types/polars_type.py:_values_digest` |
| Polars expression hash | the expression's canonical tree | SHA-256 of canonical JSON, `polars_expr_v1` | `PolarsFilter` identity (an operator that is not recommended) | `hashing/semantic_hashing/polars_expr.py:polars_expr_content_hash` |
| value handlers with an ignore list | wrap the value digests above | the type's label | top level, nested, Arrow cell | `logical_types/ignore_list.py:IgnoreListHandler.handle`, `logical_types/ignore_list.py:IgnoreListHandler.hash_ignoring` |
| parse a stored hash | `"<label>:<hex>"` or `b"<label>:" + digest` | the stored label | saved jobs and pipelines, proxies, a node's saved run hash, a cached output hash | `types/__init__.py:ContentHash.from_string`, `types/__init__.py:ContentHash.from_prefixed_digest` |
| folds of `Batch` / `GroupBy` | the canonical JSON list of a group's member values, for each system tag | SHA-256 hex after the operation's label: `batch_v1` (`batch.py`), `group_v1` (`group_by.py`); one helper | folded source id and record id | `utils/arrow_utils.py:fold_system_tag_values` |
| fold of a derived row's lineage | the canonical JSON array of triples in record-id column-name order, flattened as record-id column name, source-id value, and record-id value | SHA-256 hex after the operation's label, `derived_row_v1` | derived source record id and the corresponding source-info tokens | `core/sources/derived_source.py:DerivedSource._derive_from`, `utils/arrow_utils.py:fold_system_tag_values` |
| `Constant` record id | the row's values as a one-row table: names, Arrow types and values (column order does not count) | starfix, `arrow_v1`, as labelled text (`to_string()`) | the record id of a `Constant`'s one row (an opaque row identifier derived from its values; the source's content hash carries the record-id policy marker `row_values`, ITL-2213) and the corresponding source-info tokens | `core/sources/stream_builder.py:value_row_identifiers` |
| run snapshot | sorted labelled sink hashes | SHA-256 hex, 16 digits | the run URI `<job>@<snapshot>` (a name) | `pipeline/job.py:PipelineJob._prepare_run`, `pipeline/job.py:PipelineJob._prepare_run.<locals>.<genexpr>` |
| saved-job publication | the sorted list of every compiled node of the job, each `[content, pipeline hash, node hash]` as labelled text: for a source node the bound source's content hash (a slot a loaded job could not rebuild: the content hash its saved binding records; a slot not bound, never or after unbinding: null), for any other node null when a source node above it is null and otherwise its content hash; every node enters so that a bound node upstream of an unbound one still contributes | SHA-256 of canonical JSON, `pipeline_identity_v1` | the publication's `job_hash`, what the publication computes; whether publishing appends a version compares this hash and the document hash, both stored | `pipeline/repository.py:_publication_hash`, `pipeline/repository.py:_source_content`, `pipeline/repository.py:_defined_node_hash` |
| saved-job publication document | the saved job without package versions and the run's `run_id`, `status`, `unbound_sources` and `expected_rows`, blueprint edges sorted; node labels and database bindings stay | SHA-256 of canonical JSON, `pipeline_document_v1` | the publication's stored `document_hash`, compared with `job_hash` to decide whether publishing appends a version | `pipeline/repository.py:_document_hash` |
| user-class identity | a class's identity record | SHA-256 hex prefix | extension name `name@<fingerprint>` (a name) | `logical_types/user_class_identity.py:identity_string` |
| database registry key | a database config, canonical JSON | SHA-256 hex, 8 digits | `db_<hex>` key in a saved job (a name) | `pipeline/serialization.py:DatabaseRegistry._make_key` |
| SpiralDB schema table digest | the scope and the rows of a dataset's schema table, canonical JSON with the stored schema bytes | SHA-256 hex | completion marker of the schema table (a checksum of stored rows) | `databases/spiraldb_keyed/schema_table.py:rows_digest` |
| SpiralDB source registry bootstrap digest | the fixed `orcapod sources` token | SHA-256 hex | stored value for the initial schema registry's plan digest, which also enters the registry checksum | `databases/spiraldb_keyed/connector.py:SpiralDBKeyedConnector._create_source_table` |
| SpiralDB client sign-in key | the sorted process environment | SHA-256 hex | in-memory client cache key, alongside the saved login file state | `databases/spiraldb_keyed/connector.py:_sign_in_key` |
| SpiralDB database manifest checksum | a writable SpiralDB database table's manifest payload (record path and Arrow schemas, canonical JSON); its format is provisional | SHA-256 hex | the manifest header's check of its chunks in the table's metadata (a checksum of a stored record) | `databases/spiral_database_codec.py:_checksum` |
| Connector store table name | the full store path, as a compact UTF-8 JSON array of path components | SHA-256 hex, `spiral_table_name_v1` (`SPIRAL_TABLE_NAME_LABEL`) | the bare hexadecimal suffix in a table name, with a length set by the backend | `databases/store_table_names.py:store_table_digest` |
| synthesized struct class name | the field signature | MD5 hex, 8 digits | a Python class name (a name) | (not reached by a traced test) `semantic_types/universal_converter.py` |
| random ids | nothing | `uuid4`, `uuid7` | run ids, datagram and record uuids, observer ids, correlation keys | (not hashes) |
| unused code | Arrow tables | SHA-256, SHA3, BLAKE2b | no caller; removal is ITL-1156 | (not reached) `hashing/arrow_utils.py`, `hashing/arrow_serialization.py` |

### Into a hash (carries its label)

| Location | Hash consumed | Into | Form | Call sites |
|---|---|---|---|---|
| nested hash in a structure | any nested hash: types, schemas, upstream streams, value hashes | the enclosing structure hash | `{"__type__": "hash", "label": ..., "digest": ...}` | `hashing/semantic_hashing/semantic_hasher.py:nested_hash` |
| schema identity | the `arrow_schema_v1` hashes of a source's or slot's Arrow tag and data schemas, or of a function's output Arrow schema | a source's content and pipeline identity, system-tag column names, the function `uri` | the `ContentHash` objects, nested | `utils/schema_utils.py:arrow_schema_identity`, `utils/schema_utils.py:compute_schema_hash`, `core/data_function.py:function_output_schema_hash` |
| union and generic alias arguments | argument type hashes, sorted by digest, then label (ordering only) | the type hash, via the nested form | as above | `hashing/semantic_hashing/builtin_handlers.py:_sorted_hashes`, `hashing/semantic_hashing/builtin_handlers.py:_sorted_hashes.<locals>.<lambda>` |
| logical type identifier | the type's extension name and metadata, including its declared `value_hash` | type, annotation, schema and table hashes | Arrow extension field metadata or `<extension name>;<metadata hex>` | `logical_types/identifier.py:LogicalTypeIdentifier.text`, `logical_types/canonical_form.py:storage_form_schema` |
| logical-type cell, scalar and container | a value-hashed cell's value hash | the Arrow table hash | `<identifier>::<label>:<digest>` with the label checked against the identifier; a container cell: count, then per element a marker, a u64 length and the element token | `hashing/visitors.py:SemanticHashingVisitor.visit_extension` |
| entry-id preimage | the input row's data hash | the entry id, and through it the instance id, the record id and the side-effect log key | `b"<label>:" + digest` | `core/row_ids.py:entry_id_preimage` |
| instance-id preimage | the row's entry id | the instance id | `b"<label>:" + digest` | `core/row_ids.py:instance_id_preimage` |
| record-id preimage | the recording node's content hash and node hash, the row's instance id | the pipeline record id | `b"<label>:" + digest` | `core/row_ids.py:record_id_preimage`, `core/row_ids.py:_record_id_preimage_before_node_hash` |
| `pdb_v2` record-id preimage | the recording node's content hash and the row's instance id | the `pdb_v2` record id the migration assistant checks a row against (ITL-2239) | `b"<label>:" + digest` | `core/row_ids.py:_record_id_preimage_before_node_hash`, `core/row_ids.py:record_id_before_node_hash` |
| operator-cache row | the node content hash (`content_hash_v1`) and writer hash (`node_hash_v1`) | `_record_hash` | `b"<label>:" + digest` | `core/nodes/operator_node.py:OperatorJobNode._store_output_stream`, `core/nodes/operator_node.py:operator_row_preimage`, `core/nodes/operator_node.py:operator_row_key` |
| raw-stream tie-break | the Arrow hash (`arrow_v1`) of each row of a tie group | the canonical row order of a raw stream's identity table (compared as bytes, then the table is hashed whole) | `b"<label>:" + digest` | `utils/arrow_utils.py:canonical_identity_row_order` |
| run snapshot | sink nodes' content hashes | the snapshot | `"<label>:<hex>"` | `pipeline/job.py:PipelineJob._prepare_run.<locals>.<genexpr>` |
| pandas value hash | the ordered Arrow digest | the pandas value hash | `b"arrow_ordered_v1:" + digest` | `hashing/pandas_value_hash.py:pandas_frame_content_hash`, `hashing/pandas_value_hash.py:pandas_series_content_hash` |
| directory entry | a file's hash | the directory hash | `b"<label>:" + digest` | `hashing/directory_hashers.py:_hash_dir` |
| ignore-list value handlers | the pandas digest the handler wraps under its own label | the handler's `ContentHash` | its own procedure's digest | `hashing/semantic_hashing/builtin_handlers.py:PandasDataFrameHandler.digest`, `hashing/semantic_hashing/builtin_handlers.py:PandasSeriesHandler.digest` |

### Stored values (labelled)

| Value | Call sites |
|---|---|
| `__input_data_hash`, `__output_data_hash` | `core/result_cache.py:ResultCache.store`, `core/result_cache.py:ResultCache.lookup`, `core/nodes/function_node.py:FunctionJobNode._add_pipeline_record`, `core/nodes/function_node.py:FunctionJobNode._prefetch_function_input` |
| `__node_content_hash` (`content_hash_v1` for bound function and operator nodes) | `core/nodes/function_node.py:FunctionJobNode._add_pipeline_record`, `core/nodes/function_node.py:FunctionJobNode._fetch_joined_records`, `core/nodes/function_node.py:FunctionJobNode._stored_record_count`, `core/nodes/operator_node.py:OperatorJobNode._store_output_stream`, `core/nodes/operator_node.py:OperatorJobNode._filter_by_content_hash`, `core/sources/discovery.py:_pipeline_records_by_node`, `pipeline/node_hash_migration.py:_select_rows` |
| `__node_hash` (`node_hash_v1` of the node that wrote a pipeline or operator-cache row; ITL-2237) | `core/nodes/function_node.py:FunctionJobNode._add_pipeline_record`, `core/nodes/function_node.py:FunctionJobNode._own_row_values`, `core/nodes/operator_node.py:OperatorJobNode._store_output_stream`, `core/nodes/operator_node.py:OperatorJobNode._filter_by_content_hash`, `core/sources/discovery.py:_pipeline_records_by_node`, `pipeline/stored_source.py:stored_node_config`, `pipeline/node_hash_migration.py:_Plan.node_hash_value`, `pipeline/node_hash_migration.py:_with_node_hash`, `pipeline/node_hash_migration.py:_note_migrated_beside`, `pipeline/node_hash_migration.py:_operator_keys` |
| `__pipeline_instance_id`, the pipeline record id | `core/nodes/function_node.py:FunctionJobNode.compute_instance_id`, `core/nodes/function_node.py:FunctionJobNode._add_pipeline_record`, `pipeline/node_hash_migration.py:_pipeline_keys`, `pipeline/node_hash_migration.py:_earlier_keys_of_current_rows`, `pipeline/node_hash_migration.py:_pipeline_record_ids` |
| `_record_hash` of operator-cache and cached-source tables; the operator cache's `__pipeline_entry_id` | `core/nodes/operator_node.py:OperatorJobNode._store_output_stream`, `core/sources/cached_source.py:CachedSource._live_records`, `pipeline/node_hash_migration.py:_operator_keys`, `pipeline/node_hash_migration.py:_operator_preimage`, `pipeline/node_hash_migration.py:_earlier_keys_of_current_rows`, `pipeline/node_hash_migration.py:_verify` |
| side-effect log key and `entry_id` | `side_effects.py:_execute_side_effect_row` |
| the `_content_hash` column | `core/streams/arrow_table_stream.py:ArrowTableStream._assemble_table.<locals>.hashes`, `core/function_pod.py:FunctionPodStream.as_table.<locals>.all_content_hashes`, `core/function_pod.py:FunctionPodStream._shape_head_table.<locals>.hashes`, `core/nodes/function_node.py:FunctionNodeBase.as_table.<locals>.all_content_hashes`, `core/nodes/function_node.py:FunctionNodeBase._head_of_pairs.<locals>.<lambda>`, `core/operators/static_output_pod.py:_fill_matching_head_hashes`, `side_effects.py:_table_of_rows`, `side_effects.py:_table_of_rows.<locals>.content_hashes` |
| `__pf_var_function_signature_hash`, `__pf_var_function_content_hash` | `core/data_function.py:function_signature_hash`, `core/data_function.py:function_content_hash`, `core/data_function.py:PythonDataFunction.__init__` |
| saved pipeline and job files | `pipeline/graph.py:Pipeline.save`, `pipeline/graph.py:Pipeline._saved_node_descriptors` (each node's labelled `pipeline_hash`), `pipeline/job.py:PipelineJob.save`, `pipeline/job.py:PipelineJob._run_record`, `pipeline/job.py:PipelineJob.as_pipeline`, `core/sources/base.py:RootSource._identity_config`, `core/nodes/function_node.py:FunctionJobNode._stored_run_content_hash`, `core/nodes/operator_node.py:OperatorJobNode._stored_run_content_hash` |
| pipeline repository `job_hash` and `document_hash` | `pipeline/repository.py:PipelineRepository.publish`, `pipeline/repository.py:PipelineRepository._write_publication`, `pipeline/repository.py:_committed` |
| cached file hashes (in-memory writes compare validated hashes, SQLite and PostgreSQL read and write `b"sha256:" + digest`) | `hashing/hash_cachers.py:InMemoryHashCacher.put`, `hashing/hash_cachers.py:SqliteHashCacher.get`, `hashing/hash_cachers.py:SqliteHashCacher.put`, `hashing/postgres_hash_cacher.py:PostgresHashCacher.get`, `hashing/postgres_hash_cacher.py:PostgresHashCacher.put`, `hashing/file_hashers.py:parse_stored_file_hash`, `hashing/file_hashers.py:serialize_storable_file_hash` |
| `InvocationContext.invocation_hash` (`<label>:<hex>::<label>:<hex>`; its redesign is a side-effect follow-up) | `invocation.py:_serialize_component` |

### In a name (bare hex)

| Name | Call sites |
|---|---|
| function `uri` (output-schema digest) | `core/data_function.py:function_output_schema_hash` |
| operator `uri` | `core/operators/static_output_pod.py:StaticOutputOperatorPod.uri` |
| `schema:` / `instance:` / `node:` path components | `core/nodes/function_node.py:FunctionNodeBase.node_identity_path`, `core/nodes/operator_node.py:OperatorNodeBase._identity_path_from_hashes`, `side_effects.py:SideEffectJobNode.attach_databases`, `core/sources/cached_source.py:CachedSource._unversioned_cache_path` |
| listed function pipeline table's `schema:` and `instance:` components | `core/sources/discovery.py:_pipeline_path`, `core/sources/discovery.py:_pipeline_records_by_node`, `core/sources/discovery.py:_entry` |
| `tag_copies_<hex>` path component for an explicit source cache (semantic hash of the sorted tag-copy pairs) | `core/sources/cached_source.py:CachedSource._cache_table_base_path` |
| implicit source-node slot names | `core/nodes/source_node.py:slot_name_for` |
| source system-tag column name (schema digest) | `utils/schema_utils.py:compute_schema_hash` |
| system-tag suffixes of `Join`, `MergeJoin`, `Batch`, `GroupBy`, `Explode` | `core/operators/join.py:Join._compute_system_tag_suffixes`, `core/operators/join.py:Join._predict_system_tag_schema`, `core/operators/join.py:Join.static_process`, `core/operators/merge_join.py:MergeJoin._system_tag_suffix`, `core/operators/batch.py:Batch.unary_output_schema`, `core/operators/batch.py:Batch.unary_static_process`, `core/operators/group_by.py:GroupBy.unary_output_schema`, `core/operators/group_by.py:GroupBy.unary_static_process`, `core/operators/explode.py:Explode._system_tag_suffix` |
| a saved hash shown as a digest | `core/nodes/function_node.py:_bare_digest` |
| source ids (labelled hash in a name, rule 7) | `core/sources/source_ids.py:hash_source_name`, `core/sources/source_ids.py:derived_source_name` |

A name can itself be fed into a hash (the function `uri` in a pod's identity, system-tag
column names in an entry-id table, a source id in a source's identity and record ids). It
stays a name: its grammar fixes the algorithm, and it moves whenever what it was computed
from moves.

### Row identifiers

A source's record-id system tag holds the row identifier (rule 8), built from row
positions or key values by `stream_builder.row_identifiers`. The pipeline table's record
id is a hash (site 8b).

### Display only

| Use | Call sites |
|---|---|
| observer events (`node_hash`) | `core/nodes/function_node.py:FunctionJobNode.execute`, `core/nodes/function_node.py:FunctionJobNode.async_execute`, `core/nodes/function_node.py:FunctionJobNode._execute_stored_results`, `core/nodes/function_node.py:FunctionJobNode._async_execute_stored_results`, `core/nodes/function_node.py:FunctionJobNode._async_execute_cache_only`, `core/nodes/operator_node.py:OperatorJobNode.execute`, `core/nodes/operator_node.py:OperatorJobNode.async_execute`, `core/nodes/operator_node.py:OperatorJobNode.async_execute_batches`, `core/nodes/source_node.py:SourceNodeBase.execute`, `core/nodes/source_node.py:SourceNodeBase.async_execute`, `core/nodes/source_node.py:SourceNodeBase.async_execute_batches` |
| lineage fold in an error naming two stored derived rows tied for latest | `core/sources/derived_source.py:DerivedSource._tie_error` |
| hooks (`pod_hash`) | `core/function_pod.py:_FunctionPodBase._build_post_run_payload` |
| the node hash in the node-hash migration report (ITL-2239) | `pipeline/node_hash_migration.py:_report_entry`, `pipeline/node_hash_migration.py:_plan_job` |
| in-memory graph keys and sort keys | `pipeline/base.py:AbstractPipelineBase._publish_compiled_nodes`, `pipeline/base.py:AbstractPipelineBase._suffixed_and_checked.<locals>.<lambda>`, `pipeline/base.py:AbstractPipelineBase._checked_invocation`, `pipeline/base.py:AbstractPipelineBase._input_graph_key`, `pipeline/base.py:AbstractPipelineBase.to_invocations`, `pipeline/base.py:AbstractPipelineBase.from_invocations`, `pipeline/job.py:PipelineJob.compile`, `pipeline/restrictions.py:sources_read` (the source identity a restriction is kept under, ITL-1218), `pipeline/graph_keys.py:compiled_graph_key`, `pipeline/graph_keys.py:defined_node_hash` and `pipeline/base.py:AbstractPipelineBase._describe_capture_leaf` (a compiled node's node hash, the key the compiled graph holds it under, ITL-1848) |
| in-memory capture keys (ITL-1590) | `pipeline/pod_invocation.py:PodInvocation.capture_keys` |
| in-memory source registration keys | `pipeline/source_consistency.py:require_consistent_sources` |
| in-memory source keys of a template import: matching an incoming slot to the job's sources and sharing one source object per identity (ITL-2074) | `pipeline/job.py:_TemplateSourceAssignment.from_slot`, `pipeline/job.py:PipelineJob._merge_template_graph` |
| in-memory key for an in-flight function result (ITL-1101) | `core/cached_function_pod.py:CachedFunctionPod._async_process_once` |
| in-memory lookup keys for a validated operator input or input pair (ITL-1358) | `core/operators/index.py:Index.validate_unary_input`, `core/operators/index.py:Index.async_execute`, `core/operators/pick.py:Pick.validate_unary_input`, `core/operators/pick.py:Pick.async_execute`, `core/operators/semijoin.py:SemiJoin.validate_binary_inputs`, `core/operators/semijoin.py:SemiJoin.async_execute` |
| in-memory topological sort of compiled and restored nodes, using the pipeline hash to order ready invocations | `pipeline/base.py:AbstractPipelineBase._ordered_node_map.<locals>.order_key` |
| canonical input order (sort by digest). Inputs with equal pipeline hashes (developer decision, November 16, 2026, ITL-1154: kept as it is): system-tag column names follow the stable pipeline-hash sort; each row's values are sorted by (source id, record id) by `sort_system_tag_values`, so the result does not depend on argument order; the operator's structural identity counts all input positions | `core/operators/join.py:Join.order_input_streams.<locals>.<lambda>` |
| canonical input order for source and name chains (pipeline inputs' canonical JSON, then each chain's labelled hash within a tie) | `core/identity_chains.py:_pool_group` |
| in-memory identity and repr | `core/base.py:ContentIdentifiableBase.__hash__`, `hashing/semantic_hashing/content_identifiable_mixin.py:ContentIdentifiableMixin.__hash__`, `hashing/semantic_hashing/content_identifiable_mixin.py:ContentIdentifiableMixin.__eq__`, `hashing/semantic_hashing/content_identifiable_mixin.py:ContentIdentifiableMixin.__repr__` |
| comparing a stored hash with the computed one; comparing two schema hashes (bind, a stored read, a polled batch); error text | `core/nodes/source_node.py:SourceNodeBase._arrow_type_issue`, `core/sources/derived_source.py:DerivedSource._require_origin_types`, `core/sources/polling_source.py:PollingSource._require_declared_types`, `core/nodes/operator_node.py:OperatorJobNode._read_run_records`, `core/sources/source_proxy.py:SourceProxy.bind`, `core/data_function_proxy.py:DataFunctionProxy.bind`, `pipeline/job.py:PipelineJob.bind`, `errors.py:EphemeralResultMissingError.__init__` |

---

## 7. Worked Example

The pipeline below exercises hash sites 1--14; it contains no aggregating operator, so site 6b
is not covered. `source_id` values are set explicitly so
every content hash is reproducible across runs. Run the script to regenerate the values
in this section:

```
uv run python scripts/hash_audit_example.py
```

### Example pipeline

```python
from orcapod.core.function_pod import function_pod
from orcapod.core.nodes.function_node import FunctionJobNode
from orcapod.core.operators.join import Join
from orcapod.core.sources.dict_source import DictSource
from orcapod.databases.in_memory_databases import InMemoryArrowDatabase
from orcapod.side_effects import SideEffectPod, InvocationContext

scores = DictSource(
    [{"student": "alice", "math": 90}, {"student": "bob", "math": 75}],
    tag_columns=["student"], tag_only_columns=True,
    source_id="scores_v1",
)
attendance = DictSource(
    [{"student": "alice", "days": 180}, {"student": "bob", "days": 160}],
    tag_columns=["student"], tag_only_columns=True,
    source_id="attendance_v1",
)

joined = Join()(scores, attendance)      # sites 3–6

@function_pod(output_keys="grade")
def grade(math: int, days: int) -> float:
    return math * 0.7 + days / 180.0 * 30.0

pod  = grade.pod
node = FunctionJobNode(pod, joined, pipeline_database=InMemoryArrowDatabase())

captured: list[InvocationContext] = []

def _log_fn(ctx: InvocationContext, **kwargs) -> None:
    captured.append(ctx)

side_pod = SideEffectPod(_log_fn, name="audit_logger", ctx_arg_name="ctx")
```

### Concrete hash values

#### §1 — Framework Object Identity

```python
for name, obj in (
    ("scores", scores),
    ("attendance", attendance),
    ("joined", joined),
    ("pod", pod),
    ("node", node),
):
    print(f"{name}.content_hash(): {obj.content_hash()}")
    print(f"{name}.pipeline_hash(): {obj.pipeline_hash()}")

# scores.content_hash(): semantic_v1:d01d850d9a633a442002b2daaebbac769017556f46c9e7e76f9887756934dc08
# scores.pipeline_hash(): semantic_v1:688307229b8767cfe17f3ff62c25989e5b46cda1880abda1f0b2472eb4e584c9
# attendance.content_hash(): semantic_v1:c8371b8f502cbe216edff849888afd45b5c2443e61d1e28fd1df4cb0c691b7ce
# attendance.pipeline_hash(): semantic_v1:062f29c1d89ef4b9f15accca3b34ef4e94b095e87622b533a701564dad44d0f6
# joined.content_hash(): content_hash_v1:afa34eaa506b72ce9b989c3a2fd81c861985f0fe706b3a531d922a79647a3e95
# joined.pipeline_hash(): semantic_v1:2dd307380419f27651b228a5fa265bbf460c1e23f697ccaef6cd1c43db0bea59
# pod.content_hash(): semantic_v1:21a97bd0500b2102b6ebe9053683a5e24b6f88968cdc4cb28f23c19a11d7e85a
# pod.pipeline_hash(): semantic_v1:21a97bd0500b2102b6ebe9053683a5e24b6f88968cdc4cb28f23c19a11d7e85a
# node.content_hash(): content_hash_v1:dbe31ec84089ba65bb87851182777a8aa270ceae904f92b0126877ca7839454b
# node.pipeline_hash(): semantic_v1:549c8952a63f106e3b1e2718ac26c6483a645c0727f51ea2715fdbcc6255b2d7
```

> `pod.content_hash() == pod.pipeline_hash()` because the standalone pod's two identity
> structures both resolve to the data function's URI. The bound node combines its pipeline
> hash with its source chain.
>
> `scores.pipeline_hash() ≠ attendance.pipeline_hash()` even though both sources have
> `tag_columns=["student"]` — their data schemas differ (`{math: int}` vs `{days: int}`).

#### §2 — Source Provenance & System Tags

| Site | Item | Value |
|------|------|-------|
| 3 | Schema hash (scores) | `688307229b8767cfe17f3ff62c25989e5b46cda1880abda1f0b2472eb4e584c9` |
| 4 | `scores.source_id` | `"dict_v1:scores_v1"` (the kind prefix and the explicit name) |
| 5 | `alice` `record_id` | `row_0` (its position: `scores` names no key columns) |
| 5 | `bob` `record_id` | `row_1` |

System tag column names on `scores` (sites 3 + 5):

```
_tag_source_id::688307229b8767cfe17f3ff62c25989e5b46cda1880abda1f0b2472eb4e584c9
_tag_record_id::688307229b8767cfe17f3ff62c25989e5b46cda1880abda1f0b2472eb4e584c9
```

Post-join system tag column names (site 6):

```
_tag_source_id::062f29c1d89ef4b9f15accca3b34ef4e94b095e87622b533a701564dad44d0f6::062f29c1d89ef4b9f15accca3b34ef4e94b095e87622b533a701564dad44d0f6:0
_tag_record_id::062f29c1d89ef4b9f15accca3b34ef4e94b095e87622b533a701564dad44d0f6::062f29c1d89ef4b9f15accca3b34ef4e94b095e87622b533a701564dad44d0f6:0
_tag_source_id::688307229b8767cfe17f3ff62c25989e5b46cda1880abda1f0b2472eb4e584c9::688307229b8767cfe17f3ff62c25989e5b46cda1880abda1f0b2472eb4e584c9:1
_tag_record_id::688307229b8767cfe17f3ff62c25989e5b46cda1880abda1f0b2472eb4e584c9::688307229b8767cfe17f3ff62c25989e5b46cda1880abda1f0b2472eb4e584c9:1
```

The suffix `::062f29c...:0` on `attendance` columns encodes the canonical join position
(`0`), and `::6883072...:1` on `scores` columns encodes position `1`. The pipeline hash
in each suffix is the stream's `pipeline_hash()` (sites 1b and 6).

#### §3 — Pipeline DB Entry Keys

| Site | Row | Value (hex) |
|------|-----|-------------|
| 7 | `alice` entry id | `6172726f775f76313a000002b2c4dab9ec35d8b2ca236985ab270eeea925894edb55ba37ce6a12321929667c` |
| 7 | `bob` entry id | `6172726f775f76313a0000029729ca8b7278a10b991bb9ca6d0cb5d0bf207da06fecc7130c3ae4d34a4d55ee` |
| 8 | `alice` instance id | `6172726f775f76313a000002c62e6f147b21488bbb708df133ff0258d6be8d534996f197bbaf6a34f14d1348` |
| 8 | `bob` instance id | `6172726f775f76313a000002141ef1d422719784e62afb22beb02c57587c75f6dcb05e9e7e4cd7aaacc8166b` |

A record id (site 8b) is not shown: it holds the result id. A result computed anew has a new
id (a UUID), so its record id is new; a warm repeat that reuses the stored result reuses its
id, and with it the record id.

> The hex prefix `6172726f775f7631` decodes to the ASCII string `arrow_v1` — the
> `method` portion of the `b"{method}:{digest}"` format described in §3.

#### §4 — Side-Effect Log Key & Invocation Hash

| Site | Row | Value |
|------|-----|-------|
| 10 | `alice` `invocation_hash` | `semantic_v1:096ec9e194b2879724a95496016caf59d7f07b8faf2b542f1549b3910145d205::arrow_v1:000002b2c4dab9ec35d8b2ca236985ab270eeea925894edb55ba37ce6a12321929667c` |
| 10 | `bob` `invocation_hash` | `semantic_v1:096ec9e194b2879724a95496016caf59d7f07b8faf2b542f1549b3910145d205::arrow_v1:0000029729ca8b7278a10b991bb9ca6d0cb5d0bf207da06fecc7130c3ae4d34a4d55ee` |

> Both rows share the same `semantic_v1:096ec9e1...` component — this is the
> `SideEffectPodStream.pipeline_hash()`, which depends only on the pod and its upstream
> topology, not on row content. The `arrow_v1:...` component is the row's entry id
> (site 7), which differs per row.

#### §5 — Data Function URI Hash

| Site | Item | Value |
|------|------|-------|
| 11 | `data_function.uri` | `('grade', 'f935107356f3d83024f0cd7aa336a9ab0d1ce39d9f427f0d8c9880f50bc57003', 'v0', 'python.function.v1')` |
| 11 | `output_schema_hash` (uri[1]) | `f935107356f3d83024f0cd7aa336a9ab0d1ce39d9f427f0d8c9880f50bc57003` (bare digest: it is part of a name) |

#### §6 — Pipeline Run Identity

| Site | Item | Value |
|------|------|-------|
| 12 | `run_id` | *(non-deterministic — changes each run)* |
| 13 | `snapshot_hash` | `d295425492d5ff37` |
| 14 | `datagram_uuid` | *(time-ordered UUID v7 — changes each run)* |

> `snapshot_hash = "d295425492d5ff37"` is deterministic: the pipeline has one leaf node whose
> `content_hash().to_string()` is
> `"content_hash_v1:926dc37cd13e4397a487da2bc940f8d88a9fe2c03ee88b090e13380074cce766"`.
> `hashlib.sha256(leaf_hash.encode()).hexdigest()[:16]` = `"d295425492d5ff37"`. The hash
> enters with its label.

---

## 1. Framework Object Identity

The default structure hasher produces `semantic_v1` for `pipeline_hash()` and for
identities that hash their own structures, such as a root source or a standalone pod.
For streams, recorded invocations and bound nodes, `content_hash()` hashes the canonical
pair `(pipeline_hash, source_chain)` with both input labels and returns `content_hash_v1`.
The chain algorithm uses the same canonical JSON encoding and SHA-256 under its own
labels. See [Structure, source and name chains](#structure-source-and-name-chains).

### Algorithm — `SemanticAwarePythonHasher`

1. Select the input structure for the hash being computed.
2. Recursively expand the structure: `ContentIdentifiable` objects are replaced by their hash via a **resolver callback** (see below); containers (list, dict, tuple, set) are serialised to nested JSON. A nested hash (of a type, a schema, a pod, a stream, a value with its own hasher) enters as `{"__type__": "hash", "label": "<label>", "digest": "<hex digest>"}`: with its label (see [The hash label rule](#the-hash-label-rule)).
3. JSON-serialise the expanded structure and compute `hashlib.sha256(json_bytes).digest()` → `ContentHash`.

How containers expand (canonical JSON: sorted object keys, no whitespace, UTF-8):

| Container | Expanded form | What counts |
|---|---|---|
| `list` | JSON array | order |
| `tuple` | `{"__type__": "tuple", "items": [...]}` | order |
| `set` | `{"__type__": "set", "items": [...]}`, items sorted by their canonical JSON text | membership only; never iteration order or `PYTHONHASHSEED` (ITL-942: before v0.3, items were sorted by `str()`, so `{1, "1"}` hashed differently per process) |
| `frozenset` | `{"__type__": "frozenset", "items": [...]}`, items sorted as for `set` | membership, and that it is a `frozenset`: a frozenset and a set of the same items differ (ITL-1154) |
| `SymmetricGroup` | the historical `frozenset` encoding with all members sorted and repeats preserved | every commutative argument occurrence (ITL-1590) |
| `dict` with only `str` keys, none of them `"__type__"` | JSON object | keys and values, not insertion order |
| any other `dict` | `{"__type__": "dict", "items": [[key, value], ...]}`, pairs sorted by canonical JSON | key types: `{1: "x"}` and `{"1": "x"}` differ (ITL-942: before v0.3, keys went through `str()` and could collapse) |
| namedtuple | `{"__type__": "namedtuple", "name": ..., "fields": [[name, value], ...]}` | class name, field names and values, in declared order (ITL-942: before v0.3 fields were sorted by name, so `Point(x=1, y=2)` and a `Point` declared `(y, x)` holding `y=2, x=1` shared a hash) |
| a type handler's `Encoded(tag, fields)` | `{"__type__": tag, **fields}` | the handler's tag and fields |

**Only the hasher writes `"__type__"`.** A JSON object with a `"__type__"` key comes either
from the hasher's own encodings (tags `tuple`, `set`, `frozenset`, `dict`, `namedtuple`,
`hash`) or from a type handler that returned an `Encoded` value (`generic_alias`, `union`,
`bytes`, `uuid`). A mapping that has a
`"__type__"` key is hashed in the pair-list form, so a user value such as
`{"__type__": "tuple", "items": [1, 2]}` never shares the hash of `(1, 2)` (ITL-942). For
authors of a `PythonTypeHandlerProtocol`: return
`orcapod.hashing.semantic_hashing.Encoded(tag, fields)` to produce a tagged object; a plain
dict with a `"__type__"` key is hashed as an ordinary mapping. `Encoded` rejects the hasher's
own tags and a `"__type__"` field, and is trusted only as a handler's return value: an
`Encoded` inside a user value has no handler and is refused by the strict hasher.

**Resolver pattern:** The resolver callback is threaded through the entire recursive hash computation to ensure one consistent context per call:

- **`content_resolver`** (used by structure-based `content_hash()`): routes every `ContentIdentifiable` leaf through `leaf.content_hash(hasher)`.
- **`pipeline_resolver`** (used by `pipeline_hash()`): routes `PipelineElementProtocol` objects through `leaf.pipeline_hash(hasher)`; routes all other `ContentIdentifiable` objects (e.g. raw data values) through `leaf.content_hash(hasher)`.

Structure-based results are cached by `hasher_id`. Chain-based results are cached
against their inputs and invalidated when a contributing binding changes.

---

### 1a. `content_hash()` — data-inclusive identity

The table shows what each class returns from `identity_structure()`. Root sources,
datagrams and standalone pods use this structure for their own content hashes. For
streams, invocations and nodes, the public content hash uses the pipeline hash and
source chain. Some structures below also contribute to the inputs of those chains.

| Class | `identity_structure()` return value | Notes |
|-------|--------------------------------------|-------|
| `Datagram` | `OrcapodTable(self._ensure_data_table())` — the raw Arrow table, marked as one Orcapod built | Dispatched to `OrcapodTableHandler` → `StarfixArrowHasher.hash_table` (the float rule, §9) |
| `Tag` | User tag columns only (raw Arrow table) | System tag columns (`_tag::*`) excluded — they are provenance metadata, not tag content |
| `Data` | Data columns only (raw Arrow table) | Source info columns (`_source_*`) excluded — they are provenance metadata, not data content |
| `EmptyData` | Raises `EmptyDataAccessError` | `content_hash()` is overridden to return a stored `cached_content_hash` directly |
| `DataFunctionBase` | `self.uri` — `(canonical_function_name, output_schema_hash, major_version, data_function_type_id)` | `output_schema_hash` is site 11; see §5 |
| `FunctionPod` | `self.data_function` when no context argument is configured, otherwise `(self.data_function, self._ctx_arg_name)` | Both identities include the name of the parameter that receives the invocation context when configured |
| `FallThroughPod` (`pod(stream)` over data-tags) | `(plain_pod, ("fall_through_tags", sorted names))` | The data-tags that fall through are a set: sorted by name, so the order of the input's tag columns never moves the pod's hashes or its node's table paths (ITL-1246). The pod's config and a saved job's `fall_through_tags` list them sorted too |
| `ArrowTableStream` | `(producer, argument_symmetry(upstreams))` | With no producer (a raw stream): `(class_name, identity table in canonical row order, sorted tag columns)`, plus `("data_tags", sorted names)` when present. Its structure digest supplies its source-chain entry |
| `RootSource` (`ArrowTableSource`, `ListSource` and every other root source without its own rule) | `(source_id, (hash_schema(tag), hash_schema(data)), record ID key tuple)`, the Arrow schemas of its rows (ITL-640) | `source_id` is `<kind>_v<N>:<name>`, the name being the explicit user-supplied value; when not provided it defaults to `<kind part>:<algorithm label>:<hex>` of the Arrow hash of the raw table (site 4). The class name is not part of it (ITL-1425): the kind part names the kind and implementation version, and the kind enters a datum's identity there only. `PollingSource` is `(source_id, impl.identity(), sorted tag columns, record ID key tuple)` (provisional, ITL-1316). The record ID key tuple lists the columns used to identify rows, in key order (`record_id_columns`, or a database or SpiralDB table's primary key), `()` for the position: two sources that differ only in how they name their rows are two sources (developer decision, November 16, 2026, ITL-1154). Data-inclusive base case of the Merkle chain. A `ListSource` has no rule of its own (developer, November 21, 2026, ITL-1272): its elements and tags enter its identity only through its default source id and its Arrow schema (their types), and with a given `source_id` it is an address like every other source (other elements of the same types leave its content hash unchanged); it used to hold its elements and a hash of its tag function (and took `tag_function_hash_mode`), and with a given `source_id` its content hash did not depend on that id at all. A review of every built-in source's identity is ITL-1311 |
| `DerivedSource` over stored job records | `(source_id, Arrow schema identity, (), ("record_id_policy", "lineage_fold"))` | The root source recipe with an empty key tuple, plus the record-id policy of its folded record ids. The default source id holds the job path and origin node hash (ITL-1564) |
| `DerivedSource` with `tags_as_data` | `(source_id, Arrow schema identity, key_columns, ("tags_as_data", sorted items))`, then the record-id policy: `("record_id_policy", "lineage_fold")` appended for the default lineage fold (`record_id_columns` omitted) and `("record_id_policy", "position")` for explicit `record_id_columns=()`; nothing for key columns, which the key tuple already holds. So a cache kept under the content hash (a `CachedSource`'s automatic path) never holds rows of another policy (ITL-1564). A `source_id` is required when the origin is another source (ITL-1313), and the full id is `derived_v1:<name>` | The rule of every root source plus the mapping, which enters the `content_hash` directly (two mappings can give one schema and one `source_id`); with a given `source_id`, the origin enters only through the output schema |
| `PollingSource` | `(source_id, impl.identity(), sorted tag_columns, record ID key tuple)` | The source id (`polling_source_v1:<name>`) first, as for every root source (ITL-1425), so a given `source_id` tells two polling sources apart; then the implementer's identity; the tag columns in name order, so their declared order changes nothing; the record ID key tuple (required for a polling source) as for every root source. Provisional (`PROVISIONAL_SOURCES`, ITL-1314): this identity may change in a later release (ITL-1316) |
| `SpiralDBTableSource` | `(source_id, Arrow schema identity, record ID key tuple)`, the rule of every root source (no class name, ITL-1425), then the sorted `tags_as_data` items when given | A restriction (`where`, `limit`, `asof`) chooses rows of the same table and adds nothing |
| `CachedSource` | the wrapped source's identity | |
| Operators (unary) | `(operator_class_name, upstream_stream)` | Stream reference resolved via `content_resolver` |
| Operators (binary/N-ary) | `(operator_class_name, argument_symmetry(streams))` | `SymmetricGroup` for commutative (Join, Rejoin; ITL-1854: the one declaration every identity reads, so a subclass that declares a `tuple` is ordered); `tuple` for ordered (SemiJoin, MergeJoin: ITL-1281) |
| `SelectTagColumns`, `SelectDataColumns`, `DropTagColumns`, `DropDataColumns`, `SelectColumns`, `DropColumns` | `(operator_class_name, sorted unique column names as a list, strict)` | The operators act on a set of names: a list, a tuple, a set, a single string, a repeated or a reordered name list give one hash (ITL-942) |
| `MapTags`, `MapData`, `MapColumns` | `(operator_class_name, name_map, drop_unmapped, strict)` | An operator's identity is its full configuration, `strict` included, as for the column selection operators (ITL-1160) |
| `AddTags` | `(operator_class_name, ((name, value), ...) in name order)` | The new tags are a set: the order they are given in never enters the identity, and the tags are placed in name order (ITL-1269) |

**The identity of a raw stream (ITL-1227).** An `ArrowTableStream` built over a table, with
no producer, is its identity table, its tag columns and its data-tags, and none of them
enters in an order the input chose (developer, November 18, 2026: "nothing should depend on
tag order"; November 19, 2026: "take the data, order it as we had agreed and then hash the
entirety of the arrow table"):

- The identity table holds every column group but the derived `_content_hash` column: user
  tags, system tags, data, source info, `_context_key` and meta (`__`) columns.
- Its rows are put in the canonical row order of an identity table (below), and the table
  is hashed whole, once, by the Arrow table handler (`hash_table`, `arrow_v1`, which ignores
  column order) and nested as a labelled hash. That one hash covers the schema (names, types,
  nullability at every level, logical type identifiers), so a stream with no rows still
  commits to its columns. A row that occurs twice counts twice.
- The tag columns and the data-tags are sets of names: sorted tuples.

The digest of this structure supplies the raw stream's source-chain entry. Its public
`content_hash()` combines that chain with the pipeline hash from its schema. Reordering
rows or columns keeps the content hash. Changing, dropping or duplicating a row, or adding
a column, changes the table digest. Operator results and node outputs get their source
chains from their upstreams. Until ITL-1227 the rows were sorted by
the tags in tag order and the system tags in column order: a stream with nothing to sort by
could not be hashed, and rows tied on every tag, or with a list tag, hashed in their given
order.

**The canonical row order of an identity table** (`arrow_utils.canonical_identity_row_order`;
developer, November 19, 2026, "option 2"). It is a specification that a native
implementation must reproduce bit for bit (the developer's parity requirement):

1. **Sort keys.** The user tag columns in name order, then every other column of the table in
   name order (names compared as Python strings), each taking part only when its type is on
   this closed list, decided from the type and never by trying a sort
   (`arrow_utils.canonically_sortable`): every signed and unsigned integer width; `float32`
   and `float64`; `bool`; `string`, `large_string`, `binary`, `large_binary` and
   `fixed_size_binary`; `date32` and `date64`; `time32` and `time64`; `timestamp` of any
   unit and zone; `duration`; `decimal128`; the `null` type. Nothing else is a sort key:
   no extension type (every logical type, library values included), no `float16`,
   `decimal256`, list, fixed-size list, struct, map, union or view type, even where pyarrow
   can sort it. With no sort key, every row is in one tie group (step 3).
2. **The comparison** (pyarrow's `sort_indices`, ascending, `null_placement="at_end"`, one
   key after another): integers by value; floats `-inf < ... < -0.0 = 0.0 < ... < +inf < NaN`,
   every NaN equal to every NaN; `false < true`; strings and binaries by their bytes (UTF-8
   for strings: code point order, no locale), a shorter prefix first; dates, times,
   timestamps and durations by their stored integer (a timestamp's zone belongs to the column
   and is not compared); `decimal128` by value; the `null` type, all equal. A null sorts after
   every value of its column. `tests/test_utils/test_canonical_identity_row_order.py` fails
   if pyarrow ever disagrees with this comparison for a type on the list.
3. **Ties.** Rows equal in every sort key under that comparison form a tie group, ordered by
   their own row hash: the Arrow hasher's `hash_table` of the one-row table with every
   column, compared as the bytes of its prefixed digest (`b"arrow_v1:" + digest`). It is
   computed for the rows of tie groups only, so a table whose sort keys tell every row apart
   costs one sort. Rows with equal digests are equal rows, so their order cannot change the
   table. A library value is therefore never ordered by its stored bytes: its column is no
   sort key, and its row hash holds its value hash.

The float rule of ITL-1179 (§9: `-0.0` hashes as `0.0` and every NaN as the ordinary NaN)
applies to this table and to its row hashes, which are `hash_table` digests. Rows that differ
only in such bits tie in step 2 and get equal row hashes in step 3, so their order is
arbitrary; that is harmless because the final table hash ignores the same bits.

**Inputs of a commutative operator are unordered (ITL-942, ITL-1590).** A pipeline hash
covers the structure of the pipeline, not only its schemas: a commutative operator's identity
holds its inputs (`Join`'s) in a canonical order by pipeline hash, so changing the order of the
arguments never changes the hash. Every occurrence counts: an input given twice contributes
twice, so adding another occurrence of the same source changes the pipeline hash and the
capture key (see "Structure, source and name chains" above). Whether an operator accepts a repeated input
when it runs is a separate rule and does not enter its identity.

**Inputs with equal pipeline hashes tie, and argument order never breaks the tie** (developer
decision, November 16, 2026, ITL-1154). The system-tag column names follow the stable
pipeline-hash sort, and each row's system-tag values at the tied positions are sorted by
(source id, record id) (`arrow_utils.sort_system_tag_values`), so `Join()(a, b)` and
`Join()(b, a)` over two sources of one schema give the same rows, the same column names
and the same hashes.

**`MergeJoin` is ordered** (developer decision, November 19, 2026, ITL-1281). Its identity
holds its inputs as a tuple, in argument order. So `MergeJoin()(a, b)` and `MergeJoin()(b, a)`
have different content hashes whenever `a` and `b` are different sources. Their pipeline
hashes differ only when the inputs' pipeline hashes differ: two inputs of one schema have
one pipeline hash, so the ordered pair is the same either way (as for `SemiJoin`). Apart
from the identity, each input's system-tag columns end in its argument index (`:0` for the
first, `:1` for the second), nothing is sorted, and every merged list holds the first
argument's value first.

**Known exclusions from `identity_structure()`:**

| Class | Excluded | Reason |
|-------|----------|--------|
| `Tag` | System tag columns (`_tag::*`) | Provenance metadata, not content |
| `Data` | Source info columns (`_source_*`) | Provenance metadata, not content |
| `EmptyData` | All data | No payload; `content_hash()` overridden to return stored hash |

---

### 1b. `pipeline_hash()` — schema and topology only

The pipeline hash uses the same `SemanticAwarePythonHasher` with the **`pipeline_resolver`**. The key difference is what each class returns from `pipeline_identity_structure()`.

| Class | `pipeline_identity_structure()` return value | Notes |
|-------|----------------------------------------------|-------|
| `RootSource` | `(hash_schema(tag), hash_schema(data))` of its Arrow schemas | Base case — schemas only, no data content; the types of its rows, from its typed zero-row table (ITL-640) |
| `DerivedSource` | `(hash_schema(tag), hash_schema(data))` | Acts as a new root in the pipeline Merkle chain; the Arrow types are its origin's (its typed zero-row table), so they do not change when rows are stored |
| `SourceNode`, `SourceJobNode` | `(hash_schema(tag), hash_schema(data))` of the slot's Arrow schemas | A slot made from a stream holds that stream's Arrow types; a slot declared with Python types holds the converter's (one Arrow type per Python type) |
| `DataFunctionBase` | `self.uri` (same as `identity_structure()`) | Function identity is already schema-only |
| `FunctionPod` | `self.data_function` when no context argument is configured, otherwise `(self.data_function, self._ctx_arg_name)` | A context-taking pod has its own pipeline hash. Changing the configured context parameter name changes that hash even when the data function URI is the same |
| `FallThroughPod` | `(plain_pod, ("fall_through_tags", sorted names))` | As its content identity: the data-tags are a set of names (ITL-1246) |
| `ArrowTableStream` | `(producer, argument_symmetry(upstreams pipeline hashes))` | `pipeline_resolver` routes upstreams through `pipeline_hash()`. Falls back to the Arrow schema identity of the table it holds when producer is absent or not a `PipelineElementProtocol`. |
| Operators | `(operator_class_name, argument_symmetry(upstream pipeline hashes))` | Same structure as content identity but using pipeline hashes of upstreams |
| `SideEffectPodStream` | `(pod, argument_symmetry(upstreams))` | Same as `identity_structure()` |

A context-taking `FunctionPod` receives a system-injected `InvocationContext` and adds the
`"side_effect_function"` prefix to its pod URI. The pipeline hash also distinguishes it
from a plain pod with the same underlying data function URI. The difference propagates
downstream to the `schema:<P>` component of stored paths and to system-tag column names
that incorporate the affected pipeline hashes.

---

### 1c. Polars expression predicates

**Not recommended.** `PolarsFilter` can change the values it passes through and warns every
time one is built; use `Filter` (see [PolarsFilter](../concepts/operators.md#polarsfilter)).
This section describes its identity only.

**Provisional.** `PolarsFilter` (not recommended, above) is a provisional operator (ITL-1266): its identity, and the
`polars_expr_v1` hashes that only it feeds, are not frozen with data context v1. Their golden
values are in the provisional golden files ([Golden Hashes](golden-hashes.md#provisional-files)).

The identity of the operator (not recommended, above),
`PolarsFilter.identity_structure()`, is `("PolarsFilter", predicates, constraints)`, with
`predicates` always a tuple. Keyword constraints hash as plain values. A `pl.Expr` predicate
hashes through `PolarsExprHandler` to the leaf `polars_expr_v1:<hex>`.

Polars' own serialization of an expression (`Expr.meta.serialize`) changed layout between
1.20, 1.30 and 1.36 and is documented as unstable across versions, and `str(expr)` is lossy
(`pl.lit(0.1, dtype=pl.Float32)` and `pl.lit(0.1, dtype=pl.Float64)` print alike), so neither
is hashed. Orcapod parses the JSON serialization with a strict parser into a tree in its own
grammar and hashes that:

```text
ContentHash("polars_expr_v1", sha256(canonical JSON of the tree))
canonical JSON = keys sorted, separators (",", ":"), UTF-8

node    := {"col": <name>} | {"lit": <literal>}
         | {"binary": [<op>, <node>, <node>]}
         | {"fn": [<fname>, <options>, [<node>, ...]]}
         | {"cast": [<dtype>, "strict" | "non_strict", <node>]}
op      := eq ne eq_missing ne_missing lt le gt ge and or xor add sub mul truediv
           floordiv mod
fname   := not is_null is_not_null is_nan is_not_nan negate all_horizontal
           any_horizontal str.starts_with str.ends_with     (options {})
         | is_in {"nulls_equal": bool} | is_between {"closed": both|left|right|none}
         | str.contains {"literal": bool, "strict": bool}
literal := {"dyn_int": "<decimal>"} | {"dyn_float": "<float.hex()>"}
         | {"null": null} | {"boolean": bool} | {"string": str}
         | {"int8" ... "uint64": "<decimal>"} | {"float32" | "float64": "<float.hex()>"}
         | {"decimal": ["<unscaled>", precision, scale]} | {"binary": "<hex>"}
         | {"date": days} | {"time": ns}
         | {"datetime": [value, unit, time zone or null]} | {"duration": [value, unit]}
         | {"list": [<dtype>, [<value or null>, ...]]}   (no lists of decimals or bytes)
dtype   := the dtype names of the Polars value descriptor ("int64", "string",
           {"datetime": [unit, tz]}, {"list": <dtype>}, ...)
```

The module docstring of `orcapod.hashing.semantic_hashing.polars_expr` is the full
definition. Consequences:

* `pl.col("x") > 0`, `pl.col("x").gt(0)`, `pl.col("x") > pl.lit(0)` and `0 < pl.col("x")`
  hash equal. `> 0` (a Python int, typed by Polars against the column), `> 0.0` and
  `> pl.lit(0, dtype=pl.Int8)` hash differently. The expression is hashed as written:
  `a & b` and `b & a` differ, and so does the order of the predicates of one filter.
* Unsupported expressions raise `ValueError` naming the expression: Python functions
  (`map_elements`, `map_batches`, whose serialized form differs between processes),
  selectors over several columns (`pl.col("x", "y")`, `pl.all()`, regex columns,
  `pl.exclude`, `cs.*`, dtype columns), aggregations and windows, `alias`,
  `when/then/otherwise`, NaN and infinite literals (the JSON form cannot tell them apart),
  `pl.Series` literals, and any node or layout the parser does not know. A Polars release
  that changes its serialization therefore fails loudly rather than moving a hash; the parser
  is then taught the new layout and maps it onto the same tree.
* Supporting a new construct adds to the grammar without changing any existing hash. Only a
  change to the encoding of a supported construct needs a new label (`polars_expr_v2`).

The canonical trees of a corpus of expressions are pinned in
`tests/test_hashing/test_polars_expr_hashing.py`, and their hashes in the provisional golden
files ([Golden Hashes](golden-hashes.md#provisional-files)).

### 1d. Function values and parameter defaults

A function used as a value (inside an identity structure, or passed to
`semantic_hasher.hash_object`) is hashed from one structured description of its signature:

```text
{"module": <module>, "name": <name>,
 "parameters": [{"name": ..., "kind": ..., "annotation": ..., "default": ...}, ...],
 "returns": <return annotation>}
```

| Member of a parameter entry | Value | Absent when |
|---|---|---|
| `name` | the parameter name | never |
| `kind` | `POSITIONAL_ONLY`, `POSITIONAL_OR_KEYWORD`, `VAR_POSITIONAL`, `KEYWORD_ONLY` or `VAR_KEYWORD` | never |
| `annotation` | the canonical text of the annotation (union members sorted, logical types by their identifier) | the parameter has no annotation |
| `default` | the semantic hasher's hash of the default value, as a nested hash | the parameter has no default |

Parameters are listed in declared order. The function body is not part of this hash.

**A default value is hashed like every other hashed value** (ITL-953): by the semantic
hasher, never by its `repr()`. Equal defaults give equal hashes in every process and under
every `PYTHONHASHSEED`; a default of `None` differs from having no default; and because a
default enters as a nested hash, no literal default can spell out another default's entry.
Before v0.3 the default entered as `repr(value)`, so a `frozenset` default hashed differently
per process and an `object()` default embedded a memory address. Before v0.3 the parameter
kind was also not hashed: `f(a, *, b)`, `f(a, /, b)` and `f(a, b)` shared a hash.

**A default the hasher cannot hash is an error.** There is no fallback to `repr()` or to the
type name, either of which would let two different defaults share a hash. Hashing the
function raises `TypeError` naming the parameter and the function. Since a data function
computes its signature hash when it is built, **a function pod whose function has such a
default fails at construction** (`@function_pod`, `FunctionPod.from_fn`,
`PythonDataFunction`).

| Default value | Hashed as |
|---|---|
| `None`, `bool`, `int`, `float`, `str` | the JSON primitive (a subclass such as an `IntEnum` member or `numpy.float64` hashes as the number it is) |
| `list`, `tuple`, `set`, `frozenset`, `dict`, namedtuple | the container forms of [the algorithm above](#algorithm-semanticawarepythonhasher) |
| `bytes`, `uuid.UUID`, a function, a type, `numpy.ndarray`, `pandas` objects, `File`, `Directory`, any object with `identity_structure()` | its registered handler |
| a plain `enum.Enum` member, a dataclass or pydantic instance, `pathlib.Path`, `datetime`, `date`, `Decimal`, `complex`, a numpy scalar other than `numpy.float64`, any other object | **not hashable: `TypeError`** |

Remedies: use a default the hasher can hash (for example a `str` or `None`, building the
object inside the function); remove the default and supply the value as an input column;
or register a `PythonTypeHandlerProtocol` for the type in the data context's handler
registry. Raising is the v0.3 behaviour (developer decision, November 11, 2026); hashing a
pod parameter's default as the column value it would be, which would cover `Path`,
`datetime`, `date` and numpy scalars, is the follow-up ITL-971.

**Where the hash is used.** As the hash of a function that appears as a value. The
`function_signature_hash` stored with every result row is another hash
(`function_signature_v1`, ITL-1256): the function's declared interface, each input with its
effective type and default by name and the outputs in declared order, without the function's
name, module or parameter kinds (see [Data function types](data-function-types.md)). Its
defaults are hashed the same way, so a default the hasher cannot hash fails a pod at
construction. A function pod's identity uses neither: the pod's `uri`, its `pipeline_hash()`, its
`content_hash()` and its table paths depend on the function's name, version and output
schema (see [Data Function URI Hash](#5-data-function-uri-hash)), so changing a default
moves no path.

### 1e. Polars DataFrame and Series values

This hash is provisional in v0.3 (see [section 8](#8-array-value-hash)).

A `polars.DataFrame` or `polars.Series` is a value-hashed logical type
(`PolarsDataFrameHandler`, `PolarsSeriesHandler`; the algorithm is defined in
`orcapod.logical_types.polars_type`). Inside a table its cell token is, like every
value-hashed type's (see [the hash label rule](#the-hash-label-rule)),
`b"orcapod.polars.dataframe;<hex of the extension metadata>::polars_dataframe_v1:" + digest`:
the logical type's identifier, then the hash with its label. The extension metadata is
`{"ignore":[],"value_hash":"polars_dataframe_v1","version":1}` for a frame.
A Series declares `polars_series_v1`. The ignore list is empty by default.

Storage and hashing are separate. The value is stored with Polars' own `write_ipc`; the
stored bytes are never hashed (they depend on the Polars version that wrote them). The hash
is computed from the value's content:

```text
sha256(descriptor + b"\x00" + starfix.ArrowDigester.hash_table(
    values, ordered_columns=True, ordered_struct_fields=True))
```

under the label `polars_dataframe_v1` for a frame and `polars_series_v1` for a Series (a
Series is hashed as its one-column frame, with its own descriptor).

`values` is the frame exported to Arrow with `compat_level=oldest`, with top-level `Null` columns left
out, `Array` cast to `large_list`, nested `Null` cast to an all-null `bool` and dictionaries
decoded, for hashing only. starfix runs in its ordered mode, so column order and struct field
order at every depth are part of the digest, and it tells a null struct from a struct whose
fields are all null. The descriptor carries what the Arrow values cannot (Enum categories, a
`Categorical`'s `Categories`, `Array` size, `Null` columns, the row count, a Series' name),
and states names, order and dtypes again in Orcapod's own terms. `descriptor` is canonical JSON (keys
sorted, compact separators, UTF-8) in a grammar Orcapod owns, never Polars' `repr`:

```text
frame:  {"kind": "orcapod.polars.dataframe", "height": <rows>,
         "columns": [[<name>, <dtype>], ...]}        in column order
series: {"kind": "orcapod.polars.series", "name": <name>, "height": <rows>,
         "dtype": <dtype>}

<dtype> := "int8" | "int16" | "int32" | "int64" | "uint8" | "uint16" | "uint32" | "uint64"
         | "float16" | "float32" | "float64" | "boolean" | "string" | "binary"
         | "date" | "time" | "null"
         | {"categorical": [<name>, <namespace>, <physical>]}   its Categories
         | {"enum": [<category>, ...]}               every declared category, in order
         | {"decimal": [<precision>, <scale>]}
         | {"datetime": [<unit>, <time zone or null>]}
         | {"duration": <unit>}
         | {"list": <dtype>}
         | {"array": [<dtype>, <size>]}              a multi-dimensional array nests
         | {"struct": [[<field>, <dtype>], ...]}     in field order
```

The rule: everything a pod can observe through the public Polars API as the frame's logical
content is identity. So two frames hash equal exactly when they have the same row count, the
same column names in the same order, the same dtype for each column (struct fields and their
order at every depth, Enum categories and their order, a `Categorical`'s `Categories` name,
namespace and physical width, Decimal precision and scale, Datetime unit and time zone,
Duration unit and Array shape included) and the same values (a null struct differs from a
struct whose fields are all null; a null differs from NaN, and `0.0` from `-0.0`). A pod that
returns `df.columns[0]` therefore never receives another frame's cached result. An Enum's full enumeration of choices is part of its dtype: all its declared categories in
declared order, including categories no row holds, so `Enum(["a", "b"])`, `Enum(["b", "a"])`
and `Enum(["a", "b", "z"])` hash differently over the same values.

Physical properties are not identity: chunking (`n_chunks()`) and rechunking, slice offsets,
the bytes under null slots, sortedness flags (`Series.flags`, which storage does not keep: a
frame read back has them cleared), physical `Categorical` codes (`to_physical()`) and the
contents of the process-wide category registry, which depend on what the process saw before,
the Arrow layout Polars exports (string views, large or small offsets) and memory size.
Supporting a new dtype adds to the grammar without changing any existing hash; only a change
that would give an existing value a different digest needs new labels (`polars_dataframe_v2`,
`polars_series_v2`). A dtype outside the grammar raises `ValueError` naming the column.

One kind of value cannot be hashed: starfix addresses a column or struct field by the path of
its names joined with `/`, so a value in which two names form the same path (a column `"a/b"`
beside a struct column `a` with a field `b`, or the same between a struct's fields) raises
`ValueError` naming the path. A name containing `/` is fine as long as no other name forms
the same path. The Arrow table hash (§9) has the same limit.

The hash is strict by default. An ignore list, part of the logical type's identifier, can
leave out `column_order` and `struct_field_order` for a frame, and `series_name` and
`struct_field_order` for a Series. A data context declares its list once, under `hash_ignore`
in `contexts/logical_types.json` (`"orcapod.polars.dataframe": []` by default); two lists are
two logical types, so their columns never share a hash, and a stored column whose list
differs from the data context's is refused on read. Ignoring column order lists the
descriptor's columns sorted by name and runs starfix with `ordered_columns=False`; ignoring
struct field order does the same for every struct's fields with
`ordered_struct_fields=False`; ignoring a Series' name writes `""` for `"name"` in the
descriptor and hashes its values as a column named `""`.

A `pandas.DataFrame` is hashed differently: with the `pandas_dataframe_v1` hash (§10), which
counts column order. A Polars frame and the equal pandas frame never share a hash.

---

### 1e. `dict` and `set` values: canonical order

A `dict` and a `set` have no order, so equal values must hash equally whatever order they
were built in. Arrow stores both as lists: `dict[K, V]` as `large_list<struct<key, value>>`
and a `set[T]` of a primitive as the native set container `set[<element Arrow type>]` over
`large_list<T>` (ITL-611; see [Logical Type Identifiers](../concepts/logical-type-identifiers.md)).
Orcapod puts them in canonical order at the point
where a Python value becomes Arrow, so the stored list, and therefore the row hash, does not
depend on insertion order (dicts) or on `PYTHONHASHSEED` (sets of `str` or `bytes`).

```python
from orcapod.sources import DictSource


def dict_row_hash(value):
    source = DictSource(
        data=[{"k": "r", "m": value}],
        tag_columns=["k"], tag_only_columns=True,
        data_schema={"k": str, "m": dict[str, int]},
    )
    _, data = next(iter(source.iter_data()))
    return data.content_hash()


print(dict_row_hash({"a": 1, "b": 2}) == dict_row_hash({"b": 2, "a": 1}))
# True
```

**Where the order is applied.** In the type converter (`get_python_to_arrow_converter`),
which every Python-to-Arrow path uses: sources built from Python values, datagrams, function
pod outputs (sync and async), and dicts nested in lists, dicts or dataclass and pydantic
fields. A datagram built from Python values also holds its dict values (including dicts
inside lists, dicts and `Optional`) as key-ordered copies, including values set later with
`update` or `with_columns`, so a newly computed pod output and the same output read back
from the cache iterate in the same order (decided November 12, 2026). The caller's dict
is never modified; dicts inside dataclass or pydantic objects
keep their own order in memory. Their stored dict values and hashes are canonical, but
a fresh user-class instance can iterate a nested dict in insertion order while a read-back
instance iterates it in key order. An order-sensitive pod can therefore observe different
orders for equal hashed inputs; reconstructing user-class instances is outside this fix.

**The order** is defined on the converted (storage) key or element, in
`semantic_types/canonical_order.py`:

| Key or element type | Order |
|---|---|
| `None` (for `K \| None`) | first |
| `bool` | `False` before `True` |
| `int`, `float`, `Decimal` | numeric |
| `str` | Unicode code point, never locale |
| `bytes` | unsigned bytewise |
| `date`, `datetime`, `time`, `timedelta` | natural order; datetimes by instant (they are timezone aware after conversion) |

A NaN key or element (a Python `float`, a NumPy floating scalar or a `Decimal`) has no order
and raises `CanonicalOrderError` (a `ValueError`) naming the column, as do keys or elements
that cannot be compared and two keys or elements that convert to the same stored value
(decided November 12, 2026). A
dict or set whose nested unordered containers are all already in this order is stored
byte-for-byte as before this rule existed,
so its hash did not change.

**Signed zero.** In a table Orcapod builds, `-0.0` hashes as `0.0` wherever it appears: in
a plain `float` column and as a dict key or set element alike, as Python compares them
equal (`{0.0: 1} == {-0.0: 1}`) and Polars matches them (the float rule, §9). Orcapod does
not rewrite `-0.0` to `0.0`: the stored value keeps its sign, and pod code can still tell
the two apart (`math.copysign`, `repr`, division). So a row that differs from a stored one
only in the sign of a zero (or the bits of a NaN) has the same input hash and reuses the
stored result: a function whose result depends on the sign of zero must not rely on
memoization to tell them apart. Within one dict or set the two compare equal, so they
cannot both be present.

**Arrow tables are hashed exactly as stored.** `StarfixArrowHasher` never sorts list
contents. A `list<struct<key, value>>` column that arrives already in Arrow form (an
`ArrowTableSource`, a Delta table, rows read back from a database) is read by Python as a
`dict`, but at the Arrow level it is an ordered list and its stored order is part of its
hash. A `list[T]` value is never sorted: its order is part of its identity. (Tables written
by `0.2.0`, which stored dicts in insertion order, are not read by v0.3 at all.)

**Two orderings, two layers.** This section is about the order a dict or set is *stored* in,
which is also the order it is read back in. The semantic hasher (section 1a) separately
orders the *hash input* it builds for a Python `dict` or `set` object, by each item's
canonical JSON text (ITL-942); that order is never stored and never seen. The two rules are
different on purpose (JSON text puts `10` before `2`; storage order is numeric) and neither
is defined in terms of the other: changing the hasher's order would move semantic hashes
of affected inputs, and changing storage order would move row hashes and what a pod reads back.
`set[T]` of a logical type (`set[Path]`, `set[UUID]`) is ordered by `ListLogicalType`, not
by this rule.

Orcapod 0.4.0 refuses to convert Python `set[T]` values to native set storage when `T` is a
user class stored as a struct. Use `list[T]` and choose the element order before handing
the list to Orcapod. ITL-1691 tracks canonical storage ordering for those sets.

**The set's identity is part of the row hash** (ITL-611). A set of a primitive is stored
under its native container type, and the Arrow hasher hashes an extension column's
identifier (extension name and metadata) with its stored values. So `{1, 2, 3}` as
`set[int]` and `[1, 2, 3]` as `list[int]` are two different rows, although both store the
list `[1, 2, 3]`. The elements of a set of a primitive are hashed as stored, never replaced
by their value hashes: only a container whose innermost element is a logical type is (a
`set[bytes]` hashes like its stored `large_list<large_binary>` plus the identifier, although
the semantic hasher has a handler for `bytes`). Before ITL-611 a set of a primitive was a
plain `large_list` and hashed exactly like the list row; such rows were written only by
development builds of v0.3.

---

## 2. Source Provenance & System Tags

When a source is built by `SourceStreamBuilder`, four hash-related operations happen in
sequence before the stream is returned:

1. **Site 3 — Schema hash:** computed from the Arrow tag and data schemas of the table; embedded in system tag column names.
2. **Site 4 — Default `source_id`:** `<kind part>:<algorithm label>:<hex>` of the raw table hash (its rows in key order with `hash_in_key_order=True`, ITL-1272) if no explicit `source_id` is given, for an in-memory source (`arrow_table_v1`, `dict_v1`, `list_v1`, `data_frame_v1`); a file or database source's default names its location instead (`csv_v1:<path>`, `delta_table_v1:<path>`, and so on; see "Default source ids and row identifiers").
3. **Site 5 — Per-row `record_id`:** the row identifier (`row_<n>` or the key's canonical JSON), stored per row as text.
4. Two system tag columns, `_tag_source_id::{schema_hash}` and `_tag_record_id::{schema_hash}`, are appended to every row.

`tag_only_columns` (the tags kept plain; `True` for all of them) enters these sites only
through the schema: a data-tag is also a data column, so it is in the data schema and
the schema hash, while the default `source_id` (the table hash of an in-memory source, or the
location of a file or database source) and the record ids are those of the same source with
every tag plain. Every golden fixture that builds a source with tag
columns passes `tag_only_columns=True`, so the golden values of data context `v1` pin plain
tags, unchanged now that tags are data-tags by default.

At Join time (site 6), all existing system tag columns are **renamed** by appending a
topology suffix, encoding the full join lineage into each column name.

---

### Site 3 — Schema hash

| Field | Value |
|---|---|
| **Inputs** | the Arrow tag schema and data schema (a data-tag in both) of the source's table, or of a slot |
| **Algorithm** | `SemanticAwarePythonHasher.hash_object((hash_schema(tag), hash_schema(data))).to_hex()` (`schema_utils.compute_schema_hash`) |
| **Output format** | Full hex digest (`str`) |
| **Uniqueness guarantee** | Unique per Arrow schema pair; two sources whose Arrow schemas are equal (as "The Arrow schema hash" compares them) produce identically-named system tag columns, and two that differ in any Arrow type (`int32` and `int64`) do not |
| **Known exclusions** | No data content; no source identity; purely structural |

---

### Site 4 — Default `source_id`

| Field | Value |
|---|---|
| **Inputs** | Full raw Arrow table (all columns, before any system tag injection), its rows in the order given, or sorted by the key columns in key order with `hash_in_key_order=True` (`arrow_utils.key_row_order`, ITL-1272) |
| **Algorithm** | `build_source_id(<kind>, <version>, hash_source_name(StarfixArrowHasher.hash_table(table)))`, at full length — the table hash is starfix hash format 2: the 3-byte format number `00 00 02` followed by a SHA-256 digest (`starfix` 0.6.0 or newer, with the float rule, §9) |
| **Output format** | `str`: `<kind>_v<N>:<algorithm label>:<hex>`, for example `dict_v1:arrow_v1:000002fe…`. The kind is the class's config type key (`SOURCE_KIND`: `arrow_table`, `dict`, `list`, `data_frame`) and `N` its `SOURCE_VERSION`; the label is the one the hash carries. The hex is the full digest. The parts hold no `:`, so the id never contains the `::` that separates the parts of a source-info value |
| **Uniqueness guarantee** | Unique per kind, implementation version and raw table content; changes if any cell value changes or the rows are reordered, except with `hash_in_key_order=True`, where a reorder changes nothing and a change of the key columns' order changes the id only when it sorts the table differently (it always changes the content hash, which holds the key columns in key order) |
| **Known exclusions** | Applies when a source needs a hash-derived ID. A supplied name or location-based default takes the construction validation path. |

Construction validation checks the Arrow types and metadata with a zero-row probe and
checks non-nullable fields against the arrays' validity. Types that pass through Python
conversion still run that conversion. Logical columns that hash individual values still
run their value handlers so conversion and handler errors surface at construction. A table
whose hash would fetch entry references keeps its existing path and skips table-hash
validation. Such a table requires a name.

Custom Arrow hashers must implement `validate_table_for_hashing(table)` with the same
input acceptance rules as `hash_table(table)` and return a callable that computes the
same digest over the inputs captured at validation. The validation step reads `File`
and `Directory` content and preserves the resulting value hashes for the later digest.
A `StarfixArrowHasher` subclass that changes the inputs or digest of `hash_table` must
keep its validation method consistent with those changes.

---

### Site 5 — Per-row `record_id` (system tag value)

| Field | Value |
|---|---|
| **Inputs** | The row's position, or the values of the key columns (`record_id_columns`, or a database table's primary key) |
| **Algorithm** | `row_<n>`, or the canonical JSON object of the key columns in key order with no spaces |
| **Output format** | `str`, stored in a `large_string` Arrow column; the column keeps that type through tags, operators and stored tables. An opaque identifier, never treated as a hash (a `Constant`'s is derived from a hash text); it holds no source id |
| **Uniqueness guarantee** | Unique within the source: a key repeated in two rows, and a null key value, are refused when the source is built |
| **Known exclusions** | A positional identifier changes when rows are inserted before the row or reordered; a key-based one follows the row |

A `Constant` (provisional, ITL-2213) names its one row by its values instead:
`stream_builder.value_row_identifiers` derives it from the labelled `arrow_v1` hash text of
the row as a one-row table (`arrow_v1:<hex>`); it is still an opaque identifier, and the source's content hash carries the record-id
policy marker `("record_id_policy", "row_values")`.

Only `stream_builder` builds these row identifiers. `key_row_identifier` defines the
canonical key text row by row. `row_identifiers` writes the same text for whole columns, and
a property test in CI checks that the two agree byte for byte over generated keys. Never
format a record id by hand.

The record id names the row, and the source-info token names the row and its column. A key
value may contain `::`, so the record id may too; a source id and a column name cannot, so the
token is split at its first `::` and its last `::` only, never at every `::`.

Source-info fields (`_source_*`) are always nullable at the top level, including
in a stream with no rows. List item fields follow the token type's own rules.
A bare builder stream hashes the flags as part of its full Arrow table. A
function node's row identity already uses nullable token fields.

```python
subjects = DictSource(
    data=[{"subject": "s1", "age": 3, "weight": 20.5}],
    tag_columns=["subject"],
    source_id="subjects",
    record_id_columns="subject",
)
first_row = subjects.as_table(
    columns={"system_tags": True, "source": True}
).to_pylist()[0]
print(
    next(
        value for name, value in first_row.items() if name.startswith("_tag_record_id")
    )
)
# {"subject":"s1"}
print(first_row["_source_age"])
# dict_v1:subjects::{"subject":"s1"}::age
```

---

### Site 6 — Join system tag suffix

| Field | Value |
|---|---|
| **Inputs** | `stream.pipeline_hash()` of each canonically-ordered input stream + its 0-based canonical position index `idx` |
| **Algorithm** | Streams are first sorted by `stream.pipeline_hash().to_hex()` for determinism. For each input at canonical position `idx`, every existing system tag column name has `{BLOCK_SEPARATOR}{stream.pipeline_hash().to_hex()}:{idx}` appended via `arrow_utils.append_to_system_tags()`. |
| **Output format** | Column name suffix; no separate value is stored |
| **Uniqueness guarantee** | Each post-join system tag column name uniquely identifies `(original schema, input topology, canonical join position)`; no collision even when joining streams with identical schemas |
| **Known exclusions** | `SemiJoin` passes system tags through unchanged. Aggregating operators (`Batch`, `GroupBy`) use the fold described in site 6b instead. |

Every input keeps its own system tag columns, so the count reflects the join depth: a stream
split into two branches that are joined again carries each of its system tag columns twice,
and `k` such stages stacked carry each one `2 ** k` times (ITL-1114). The table of no rows that
`head()` and the notebook preview of a stream that has not run are built from carries the system
tag columns too, so those calls are as wide as the joins make them (ITL-1132).

For inputs with the same pipeline hash, Join orders each row's complete provenance bundles.
All source and record IDs of one input travel together, including IDs from earlier joins
and folds. It orders provenance paths by name and compares the source ID before the record
ID at each path. A standalone raw stream has an empty provenance bundle, which comes first.
Tables, row channels, and record batches keep the same field declarations. A field is
nullable if any corresponding field that can move into it is nullable.

---

### Site 6b — Aggregating operator system tag fold

| Field | Value |
|---|---|
| **Inputs** | The ordered list of a group's member values for one system tag column, and the operation's label |
| **Algorithm** | `arrow_utils.fold_system_tag_values(values, label=...)`, one helper for both system tags: SHA-256 of the canonical JSON array of the members in order (`json.dumps([None if v is None else str(v) for v in values], separators=(",", ":"), ensure_ascii=False)`, UTF-8), as 64 hex characters after the operation's label: `batch_v1:<hex>` for `Batch` (`BATCH_FOLD_LABEL`, in `batch.py`), `group_v1:<hex>` for `GroupBy` (`GROUP_BY_FOLD_LABEL`, in `group_by.py`). The label names the operation; each operation's procedure may change on its own (ITL-1154). The array marks where each member ends, so `["ab", "c"]` and `["a", "bc"]` fold differently, and a `None` member (`null`) differs from `""` (ITL-942). The folded column name then gains `{BLOCK_SEPARATOR}{stream.pipeline_hash().to_hex()}` via `arrow_utils.append_to_system_tags()`. |
| **Output format** | `"<fold label>:<64 hex>"` `str` for the source id and the record id alike: **scalar**, matching the input column's type |
| **Uniqueness guarantee** | Deterministic per ordered member set, and stable across processes (both primitives are SHA-based). `Batch` and `GroupBy` both order their members deterministically before folding, so an unchanged member set always folds to the same digest |
| **Known exclusions** | Member order is significant; a permuted member set folds differently. This is why `GroupBy` sorts members by their non-key tag values with `record_id` as a tiebreaker rather than relying on upstream emission order |

> **Merged source-info tokens (data-tags, ITL-1017).** A value merged from several
> equal elements has one source-info token, folded by the same helper under the merging
> operation's label: `group_v1:<hex>` for the key of a `GroupBy`, over the members' tokens
> in member order (the procedure `group_v1` names for its system tags), and
> `join_v1:<hex>` for a key that is a data-tag on several inputs of a `Join`, over the members'
> tokens sorted (a missing token last), because a join meets its inputs in an order that
> is not canonical. The token holds no `::`, so it never reads as a row's token. An
> operator node's source chain follows its inputs. Its record hash includes the
> source-info columns (ITL-1019) and takes a merged token like any other token. A raw
> stream also includes source info in its identity table.

> **Why fold rather than list-wrap.** A many-to-one operator turns user tag and data columns
> into `list[T]`, but system tag columns must stay scalar: `entry_id_preimage`
> (`core/row_ids.py`) hashes those columns directly to derive a row's entry id.
> Folding rather than dropping them preserves the Merkle link, so an upstream recompute that
> yields identical data still invalidates downstream records. Because the digest becomes a
> cache key, the fold must never use `hash()` or a set-based construction — a per-process value
> would look correct in a single-process test and miss the cache on every new driver run.

> **Key insight for entry ids:** Because the entry id's preimage (§3) is built from
> `tag.as_table(columns={"system_tags": True})`, it captures the full set of
> chained system tag column names. After a two-way join, the preimage contains four system
> tag columns — two per input — each with the join topology embedded in its name. The entry
> ID therefore implicitly commits to the complete join provenance graph without any
> join-awareness in the entry ID computation itself.

---

## 3. Pipeline DB Entry Keys

A row that passes through a node has three ids, each computed from the one before
(developer, November 25, 2026; ITL-1466, ITL-1471). All three are defined in one module,
`core/row_ids.py`, each beside its preimage; no other place builds one. Each is the hash of a
one-row Arrow table made by `StarfixArrowHasher` (`arrow_v1`), and each nested id enters the
next preimage with its label (`to_prefixed_digest()`).

| Id | Hash of | Used by | Stored |
|---|---|---|---|
| **entry id** | the row's user tags, its system tags and its labelled input data hash | side-effect pods: hit or miss; functions that take the invocation context: `invocation_hash` | the side-effect log (its row key and its `entry_id` column); the operator cache's `__pipeline_entry_id` column |
| **instance id** | the entry id and the source-info tokens of the row's data, in name order | a function node's lookup: is this instance stored? | the pipeline table's plain column `__pipeline_instance_id` |
| **record id** | the recording node's `content_hash_v1` hash (`__node_content_hash`), its writer hash (`__node_hash`: `node_hash_v1`), the instance id and the result id (`__data_id`) | names a pipeline table row | the pipeline table's key and its column `__pipeline_record_id` |

An entry is what arrived: tags and data. An instance is an entry arriving with one provenance:
when an upstream result is computed again, the same values arrive with new tokens, and that
is a new instance of the same entry. A record is one stored row: the node that recorded it, an
instance and the result it points at.

- A function node looks a row up by its **instance id**. A new instance of a known entry
  writes a new row; its result normally comes from the result store, which is keyed by the
  input data hash, so nothing is computed.
- A write skips only a row the same node already stored under that **record id**. The same
  instance recorded again by that node with the same result is one row and keeps its first
  `__recorded_at`; another node that shares the table has another record id for the same instance
  and result because the record id covers both the node's content hash and its writer hash,
  so it keeps its own row. A recompute (the
  stored result is gone) has a new result id, so it is a new row; among the rows of one
  instance, the one recorded last is the current one. If records have the same
  recording time, a record with an available result wins over one whose ephemeral
  result is gone. Among equally timed records whose results are all available
  or all gone, the greater result UUID wins. There is no recomputation index.
  "Recorded last" is read from `__recorded_at`, the recording process's UTC clock at the
  write: a clock set back between two writes of one instance leaves the earlier record
  current until a later write.
- A side-effect pod checks for completion by **entry id**, so a row that arrives again with
  new tokens is already recorded. A function pod that takes the invocation context uses its
  **input data hash** for result reuse and the entry id for the context's `invocation_hash`.

The column names inside a preimage are part of its recipe: `__input_data_hash` enters the entry
id, `__pipeline_entry_id` the instance id, `__pipeline_instance_id` and `__data_id` the record
id.

Because `tag.as_table(columns={"system_tags": True})` includes all chained system tag
columns (see §2, site 6), the entry id implicitly captures the full join provenance of
the row.

---

### Site 7 — Entry id (`row_ids.entry_id`)

```
preimage = tag.as_table(columns={"system_tags": True})
         .append_column(INPUT_DATA_HASH_COL,
                        pa.array([input_data.content_hash().to_prefixed_digest()],
                                 type=pa.large_binary()))
```

| Field | Value |
|---|---|
| **Inputs** | The user tag columns and all system tag columns from `tag.as_table(columns={"system_tags": True})` (including join-chained columns) + `INPUT_DATA_HASH_COL` (`input_data.content_hash().to_prefixed_digest()` as `pa.large_binary()`: the digest with its label) |
| **Algorithm** | `StarfixArrowHasher.hash_table(preimage)` — single-row Arrow table hash |
| **Output format** | `ContentHash`; `bytes` in `b"{method}:{digest}"` format where stored |
| **Uniqueness guarantee** | Unique per `(tag lineage, input_data content)` |
| **Known exclusions** | `NODE_CONTENT_HASH_COL` excluded: the table path does not determine it (with the default pipeline-hash scope one table holds the rows of several nodes), so a pipeline row stores it in `__node_content_hash` and the record id, the table's key, covers it (Site 8b); the entry id and the instance id are a function of the row alone. `__node_hash` (the node hash of the node that wrote the row, ITL-2237) enters the record id, as the content hash does, and no other id: two jobs that bind the same sources under other slot names have one content hash and two node hashes. The source-info tokens are excluded by design: they are provenance, and enter the instance id. |

---

### Site 8 — Instance id (`row_ids.instance_id`)

| Field | Value |
|---|---|
| **Inputs** | `__pipeline_entry_id` (the entry id's labelled digest, `pa.large_binary()`), then the `_input_source_*` columns of the input data in name order (`row_ids.input_source_info_table`, built from `data.source_info_table()`): one per data column, a data column with no token having a null token, each with the type the pipeline determines for it (below, "The type of a source-info token column"), a null token being a `large_string` null. A row built from values and the same row read from a table give the same columns when the values' own types are the table's (always for string and null tokens; a list token built by hand that shows fewer list levels than the table declares, such as `[[]]` in a three-level column, is typed from its value and gives another id). So the id is a function of the row alone, never of the order sessions ran in. The pipeline row stores this same table (`FunctionJobNode._add_pipeline_record`), so a stored row gives its instance id again from its own columns |
| **Algorithm** | `StarfixArrowHasher.hash_table(preimage)` |
| **Output format** | `ContentHash`; stored in `__pipeline_instance_id` as `b"{method}:{digest}"` |
| **Uniqueness guarantee** | Unique per `(entry, source-info tokens)`; the in-memory cache key and the lookup column of the pipeline table |
| **Known exclusions** | The result id: every result recorded for one instance has this id. |

#### The type of a source-info token column

The Arrow type of every source-info token column is determined by the pipeline, like every
other column type. It is never taken from values (developer, November 27, 2026, ITL-1491).

A source builds `large_string` tokens. Each operator determines the token column types of
its output from the types of its inputs, as it determines every other column type: they are
the types of its result over its inputs' zero-row tables, and they are defined where the
operator builds its output (a list of tokens is typed like a list of data values, by
`arrow_utils.aggregated_list_type`). The operators differ, so there is no rule per family
of operators: one keeps a column's token type, another puts the tokens of the rows it
gathers into a list, another takes one element of a token list (one list layer less), and
another makes one new string token from several. At a function pod, a column the function
returns has a `large_string` token that points to the function, and a data-tag that falls
through keeps its token with its type unchanged.

A row read from a stream carries its typed token columns, and every route keeps them: the
table built from rows at the edge between two nodes (sync), the rows sent on as they are
(async), the whole-table form of a node's output, record batches, a function pod's stream
outside a job, and every change of a row that keeps a token (a selection, a drop, a rename,
added columns). `schema(columns={"source": True})` reports the Python type of that Arrow
type. So a function node reads the same token types from its input on the sync and on the
async path, and a row has one instance id whichever path recorded it first.

A token is typed from its value only where it is first created and no Arrow type exists: a
row built by hand from Python values (`Data(..., source_info=...)`, or `with_source_info`
given a Python value for a column the row holds no Arrow token column for), and the string
tokens Orcapod itself creates (a source's, a function output's, `Pick`'s, a placeholder's),
which are `large_string`.

A row read from an Arrow table holds its token columns' types. `with_source_info` writes a
Python replacement under the held type and preserves the list item's name, nullability and
metadata. It refuses a string for a list, a list for a string, a wrong depth, a null item
where the item field is required, and `None` for a list type at any depth. `with_source_info(x=None)`
under a held string type writes a `large_string` null in both
`as_table(columns={"source": True})` and `source_info_table()`. The `Data` constructor
also checks non-`None` replacements against the held type. With
`Data(table, source_info={"x": None})`, the constructor keeps the token the table already
holds for `x`.

#### The shape of a source-info token column

A token column's type is some list layers on top of `large_string`. Those layers must match
exactly the outer list layers of its data column's type (developer, November 27, 2026,
ITL-1491):

| Token column | Data column | |
|---|---|---|
| `large_string` | any type | valid: a plain string token has no layer |
| `large_list<large_string>` | `large_list<int64>` | valid |
| `large_list<large_string>` | `large_list<large_list<int64>>` | valid: the data may be deeper than its token |
| `large_list<large_list<large_string>>` | `large_list<large_list<int64>>` | valid |
| `fixed_size_list<large_string>[2]` | `fixed_size_list<int64>[2]` | valid: same kind, same size |
| `large_list<large_string>` | the logical list type of a list of `Path` | valid: a logical list is one large-list layer per list level |
| `large_list<large_string>` | `int64` | refused: the token has a layer its data lacks |
| `large_list<large_string>` | `fixed_size_list<int64>[2]` | refused: the kinds differ (and the reverse) |
| `fixed_size_list<large_string>[2]` | `fixed_size_list<int64>[3]` | refused: the sizes differ |
| `large_list<large_list<large_string>>` | `large_list<int64>` | refused: two layers over one |
| a struct, a map | any type | refused: only lists are layers today |
| `large_list<int64>`, `int64`, `large_binary` | any type | refused: under its layers a token is a string |

- Both types are compared in their large variants, so a plain `list` counts as a large list.
- A token's list is never null at any level: a null is allowed only at the innermost level,
  where the element is a string. So `[null, ["a"]]` under a two-level token type is refused,
  and the error says at which list level the null list is (level 0 is the token itself).
  A null string inside a list is valid at any depth: a `Batch` over three
  rows of which one has no recorded provenance gives `["a::row_0::x", null, "a::row_2::x"]`.
  A plain string token may be null.
- A layer's item field (its name, nullability and metadata) is not compared between a token
  and its data.
- The rule is checked where a stream is built from a table (so for every source, every
  operator result and every table built from rows), from the columns' types and the
  validity of every list level of a list-typed token column (the null count of each
  level's arrays): no value is read. A table with no rows is never refused for a null. A stream that breaks it is refused with
  `InputValidationError` naming the token column, the data column and both types
  (`schema_utils.token_layers_fit` is the rule). The error lists the violating columns
  in name order.
- No source, operator or function builds such a stream: the lists `Batch`, `GroupBy` and
  `MergeJoin` build are parallel by origin row, data and tokens alike. Only a table built by
  hand can break the rule.

`Index`, `Join`, `MergeJoin` and the record-batch join kernels need the inner lists of a
token. They keep a guard for a null one, which no stream can hold: it can only reach them
in rows built by hand and sent over a bare row channel, or in hand-built record batches,
and it raises `InputValidationError` naming the column.

What the check does not cover:

- The rows of a node an async run holds instead of running. The rule is checked where a
  stream is built; the sync orchestrator builds a held node's rows into a stream where a
  successor reads them, and the async orchestrator hands them on without building one. So
  a held row built by hand with an invalid token shape is refused on the sync route and
  accepted on the async route. Rows a run holds come from a stream that was checked when
  it was built, so this concerns hand-built rows only. Making the two routes agree is
  ITL-1534.
- A record batch sent into a record-batch channel. The channels are not wired into nodes
  yet; the stream built from a channel's batches is checked. Checking a batch where it is sent is ITL-1526.
- A `Data` row built by hand outside a stream.

Where a null token is stored or hashed (the inputs of site 8, above) it is a `large_string`
null; by the rule a stream's rows have a null token only in a `large_string` column. A
pipeline table that already holds a token column with another type refuses the row, naming
the column and both types.

#### Two declarations of one token column

Two inputs that declare one token column with two types are refused, on the sync and on the
async path, with the error that names the column and both types: a column that collides
under `MergeJoin`, and the token column of a data-tag that both inputs of a `Join` or a
`MergeJoin` hold, which the operator merges into one token of that declared type. With
streams that satisfy the shape rule this is a list of tokens in one input against a plain
string token in the other, or list items that differ in nullability.

Ordinary sources can reach this refusal. `Batch(1)` over a source of single values gives
lists with a list of tokens (one token per member). A source that already holds such lists
has one plain token per value. The two have the same data type and two token types, so a
`Join` on that data-tag, or a `MergeJoin` on that column, refuses them. Bring both inputs
to one form before the join: batch both, or neither. Whether the two forms should join is ITL-1522.

The decision comes from the declared types, not from which rows match. The sync path reads
its inputs' tables. The async `Join` takes each input's first row as its declaration and
compares it with every other input's as it arrives. An input that sends no row over a bare
row channel (`Join().async_execute(...)` called directly, outside a job) declares nothing
there; in a job the node knows its inputs' types, and both orchestrators refuse. Carrying the declared types over row channels is ITL-1527.

When calling an operator with raw row channels, pass one `stream.pipeline_hash()`
per input occurrence in `input_pipeline_hashes`. A Join with two or more operands
appends `::<pipeline_hash>:<canonical_position>` to each operand's system-tag
column names. Recorded jobs feed each declared operand in both orchestrators.
For example, a recorded `Join(a, a)` yields the same system-tag columns as
`Join(a, b)` when `a` and `b` have the same pipeline hash.
For a self-join written before both positions were retained, load-only replay
skips affected rows, a normal run recomputes them, and the saved node's
`stored_source()` can still read the original rows.

Item fields that differ only in name or metadata between two inputs' declarations are not
refused: both paths give the first input's type (in the join's canonical input order).

The async `Join` folds only the tokens of the columns it merged. A column's own token is
the user's, whatever it looks like.

Record batches of one stream declare one token type, compared strictly (list kind, depth,
and each item field's name, nullability and metadata), so the order of the batches never
decides a type. The token type the stream of an output channel declares binds every batch
sent into it, the first batch and an empty batch included: a batch that declares another
type for that column (other item metadata is enough) is refused, never taken as the
stream's new type. The first batch settles a token column's type only where the stream
declares none for it.

The placeholder of an ephemeral result that is gone (`EmptyData`) carries tokens too: for each
output of the function, a real output's token with the sentinel `EPHEMERAL_RESULT_GONE`
(one constant, `row_ids.EPHEMERAL_RESULT_GONE`) where the result id would stand,
`<function uri>::EPHEMERAL_RESULT_GONE::<column>`, built by the function that builds a real
output's tokens (`data_function.output_source_info`). A result id is 32 hexadecimal characters,
so the sentinel names no row of a result table. A node given a placeholder computes its instance
id from those tokens; a placeholder that carries no token gives the hash of the entry id alone.
That instance id is not the one stored when the real result flowed, so the lookup by instance id
misses, and the node asks the result store by the input data hash, which the placeholder keeps;
the function is not called and no pipeline row is written for a placeholder input (developer,
November 26, 2026; to be reconsidered in ITL-1475).

---

### Site 8b — Record id (`row_ids.record_id`)

| Field | Value |
|---|---|
| **Inputs** | `__node_content_hash` (the recording node's `content_hash_v1` digest with its label, `pa.large_binary()`), `__node_hash` (the recording node's `node_hash_v1` digest with its label, `pa.large_binary()`; ITL-2237), `__pipeline_instance_id` (the instance id's labelled digest, `pa.large_binary()`) and `__data_id` (the bytes of the result id, `pa.large_binary()`). A pipeline row stores the four columns, so it gives its record id again from its own columns |
| **Algorithm** | `StarfixArrowHasher.hash_table(preimage)` |
| **Output format** | `bytes` in `b"{method}:{digest}"` format, stored in `__pipeline_record_id`, and the table's key. One table holds the rows of every node with one pipeline hash. The content hash and writer hash let nodes that record the same instance and result keep their own rows, including jobs that bind the same sources under different slot names. |
| **Uniqueness guarantee** | Unique per `(node, instance, result)` |
| **Known exclusions** | The result id is a random id (a UUIDv7), not a hash: it carries no label, and a record id cannot be pinned as a golden value. The golden cases pin a pipeline table's instance ids instead. |

---

## 4. Side-Effect Log Key & Invocation Hash

!!! warning "Provisional"
    In 0.4.0, `SideEffectPod` and its decorators are provisional: the pod's identity,
    when it delivers, and the layout of its delivery log may change in a later version.
    Stored tables at the pod and downstream may move, and a delivery may be repeated once
    after an upgrade.

!!! warning "Provisional"
    In 0.4.0, function pods that take the invocation context (`ctx_arg`) are provisional.
    Their identity, when they are called, and where their results are stored may change
    in a later version. Stored tables at the pod and downstream may move, and a side
    effect may be repeated once after an upgrade.

Side-effect pods check delivery by the entry id of §3 (site 7). A function pod configured
with `ctx_arg` uses that same entry id for its invocation hash and its input data hash
for result reuse. The side-effect pod scopes its delivery log by `pipeline_hash()` and
`uri` in the table path, as a function job node scopes its pipeline table in §3.

The `invocation_hash` string is composed from two `ContentHash` components and exposed to
the pod function as an idempotency key via `InvocationContext.invocation_hash`.

---

### Site 9 — Side-effect log key

| Field | Value |
|---|---|
| **Inputs** | The delivered row's tag and data |
| **Algorithm** | `row_ids.entry_id` (site 7) |
| **Output format** | `ContentHash`; `.to_prefixed_digest()` → `bytes`, the row key of the delivery log and the value of its `entry_id` column |
| **Uniqueness guarantee** | Unique per `(tag lineage, input_data content)`. Pod-version scoping is provided by the delivery log's table path (derived from `pipeline_hash()` and `uri`), not by the preimage. |
| **Known exclusions** | `NODE_CONTENT_HASH_COL` is not included — pod-version identity is captured at the table-path level. The row's source-info tokens are not included: a row whose upstream result was computed again is the same entry, and is not delivered again. |

---

### Site 10 — `invocation_hash`

| Field | Value |
|---|---|
| **Inputs** | `pipeline_hash_ch` — the pod's own `pipeline_hash()` as `ContentHash` + `entry_id_hash_ch` — the `ContentHash` from site 9 |
| **Algorithm** | `f"{serialize(pipeline_hash_ch)}::{serialize(entry_id_hash_ch)}"` where each component is serialised as `f"{method}:{hex_or_base64_digest}"` via `InvocationHashConfig` (default: hex, full digest) |
| **Output format** | `str` of the form `"{method}:{digest}::{method}:{digest}"`. This string keeps its labels in v0.3; the library feeds it into no hash computation |
| **Uniqueness guarantee** | Unique per `(pod topology, tag lineage, input_data content)`; exposed to pod functions as an idempotency key. Pod-version scoping is provided by the `pipeline_hash()`-derived table path, not by the preimage. |
| **Known exclusions** | When `track_completion=True` (default): `run_id` is **excluded** — hash is run-independent for idempotency. When `track_completion=False` **and** `pipeline_run_id` is set: `run_id` is appended as a third `::` component so that each run produces a distinct hash. |

---

## 5. Data Function URI Hash

`DataFunctionBase.uri` is a tuple used as the canonical identity of a data function:

```
uri = (canonical_function_name, output_schema_hash, major_version, data_function_type_id)
```

The `output_schema_hash` component (site 11) is the only hash in the URI; the other
components are plain strings. `major_version` comes from the `version` argument, which
defaults to `"v0.0"` (major `v0`) for every entry point: `@function_pod`,
`FunctionPod.from_fn`, `side_effect_function_pod` and `PythonDataFunction` (ITL-942: before
v0.3, `from_fn` and `side_effect_function_pod` defaulted to `"v1.0"`).

---

### Site 11 — Output schema hash

| Field | Value |
|---|---|
| **Inputs** | the Arrow schema the data context's type converter gives `output_data_schema` (the types the results are stored with; `T \| None` is a nullable field) |
| **Algorithm** | `SemanticAwarePythonHasher.hash_object((hash_schema(arrow_schema),)).to_hex()`: the labelled schema hash fed into the structure hasher, as for site 3 |
| **Output format** | `str`: the bare hex digest, 64 characters, no label (the hash is part of a name: the function `uri`, table paths and source-info tokens) |
| **Uniqueness guarantee** | Unique per Arrow schema of the declared outputs; changing any output column name or type (as the converter writes it: `list[int]` and `list[int \| None]` are one Arrow type today, ITL-1136) changes this hash and therefore the function's entire URI, `content_hash`, and `pipeline_hash` |
| **Known exclusions** | Input schema not included (changing input schema alone does not change the URI); function code not included (tracked separately via `major_version`); `data_function_type_id` not included (plain string component) |

---

## 6. Pipeline Run Identity

`PipelineJob.run()` generates three identifiers at execution time. None of these are used
in any data-level preimage; they serve logging, observability, and result inspection.

---

### Site 12 — `run_id`

| Field | Value |
|---|---|
| **Inputs** | None (random) |
| **Algorithm** | `uuid.uuid4().hex[:16]` |
| **Output format** | 16-char hex `str` |
| **Uniqueness guarantee** | Non-deterministic; unique per execution with overwhelming probability |
| **Known exclusions** | Does not reflect pipeline structure, data content, or any input. Two runs with identical pipelines and data produce different `run_id` values. |

---

### Site 13 — `snapshot_hash`

| Field | Value |
|---|---|
| **Inputs** | Sorted `content_hash().to_string()` labelled hashes of all DAG **leaf** nodes (nodes with no downstream successors in the execution DAG) |
| **Algorithm** | `hashlib.sha256("\n".join(sorted_leaf_hashes).encode()).hexdigest()[:16]` |
| **Output format** | 16-char hex `str`; embedded in `pipeline_uri` as `{pipeline_name}@{snapshot_hash}` |
| **Uniqueness guarantee** | Unique per `(leaf node topology + data state)` at run time; changes if any leaf node's schema, function code, or source data changes |
| **Known exclusions** | Covers only leaf (sink) nodes — intermediate nodes not included. Truncated to 16 chars (collision-resistant in practice but not cryptographically guaranteed at this length). |

---

### Site 14 — `datagram_uuid`

| Field | Value |
|---|---|
| **Inputs** | Current wall-clock time (monotonic within a process) |
| **Algorithm** | `uuid_utils.uuid7()` normalised to `stdlib uuid.UUID` via `uuid.UUID(bytes=uuid7().bytes)` |
| **Output format** | `uuid.UUID` |
| **Uniqueness guarantee** | Unique per datagram instance; time-ordered (monotonically increasing within a process) |
| **Known exclusions** | **Not a content hash.** Two datagrams with identical content have different UUIDs. Not used in any hash preimage. Serves as an object identity token, not a content fingerprint. |

---

## 8. Array Value Hash

**Provisional.** The value hashes of the library value types, `numpy.ndarray` (this section),
`torch.Tensor` ([below](#torch-tensor-value-hash)), polars `DataFrame` and `Series`
([1e](#1e-polars-dataframe-and-series-values)) and pandas `DataFrame` and `Series`, and their
logical type identifiers, are provisional until the library value type audit (after
0.4.0rc1) and may change then. Using one issues
`ProvisionalHashWarning` once per type per process (see
[Provisional value hashes](../concepts/arrays.md#provisional-value-hashes)). The types are
declared in the `provisional` list of `orcapod/contexts/logical_types.json`, by extension name;
that list enters no hash, identifier or stored path.

**Value hash labels.** A type whose values are hashed by a dedicated handler labels its hash
`<type>_v<N>`, for example `ndarray_v1` or `torch_tensor_v1`. The label is the `ContentHash.method`; the type's
implementer chooses it. The bytes produced under an existing label never change. A new
definition gets a new label, so a hash always says which definition produced it. The label
is not part of any hash input (see [The hash label rule](#the-hash-label-rule)).

A `numpy.ndarray` is stored as a `.npy` file and hashed by value (ITL-981). The hash is
defined on the array, never on the stored bytes. The semantic hasher's `NumpyArrayHandler`
returns `ContentHash(method="ndarray_v1", digest=D)`. What is stored and what reads back is
described in [NumPy Arrays](../concepts/arrays.md).

`D` is computed in two steps. Notation: `u8` is one byte, `u64le` and `i64le` are 8-byte
little-endian unsigned and signed integers, and `lp(x) = u64le(len(utf8(x))) || utf8(x)`.

**Step 1, the element digest `E`.** Take the array in canonical form: C order,
little-endian, structured fields packed in declared order. With dtype tag `T` (below), shape
`(d0, ..., dn-1)` and the canonical element bytes `B`:

```
E = SHA-256( lp(T) || u64le(n) || i64le(d0) || ... || i64le(dn-1) || u64le(len(B)) || B )
```

`E` covers the dtype, the shape and every element bit, and nothing else. It is shared with
other array types: a `torch.Tensor` computes the same `E`, see
[Torch tensor value hash](#torch-tensor-value-hash) below.

**Step 2, the value hash `D`.**

```
D = SHA-256( lp("orcapod.numpy.ndarray") || E || u8(memory_order)
             || lp(byte_order) || lp(struct_layout) )
```

| Field | Value | Canonical value (written when the property is ignored) |
|---|---|---|
| leading text | the type's extension name, `orcapod.numpy.ndarray` | |
| `memory_order` | `1` when the array is Fortran-contiguous and not C-contiguous, else `0` | `0` |
| `byte_order` | one character per scalar field of the dtype, depth first in declared field order, a subarray field counting once: `<` little-endian, `>` big-endian, `\|` for a type without byte order (`bool`, 8-bit integers, `S`, `V`). NumPy's native marker `=` is resolved to the machine's order. `float32` gives `<` | the same text with every `>` replaced by `<` |
| `struct_layout` | JSON without whitespace of `L(dtype)`: `null` for an unstructured dtype, otherwise the list `[itemsize, [offset_1, L(field_1)], [offset_2, L(field_2)], ...]` in declared field order; a subarray field uses its base dtype. `float32` gives `null` | `L` of the packed dtype |

Every field is always present and length-prefixed or of fixed width, so two different
inputs never share a preimage.

**The ignore list.** The three properties `memory_order`, `byte_order` and `struct_layout`
count by default. A data context can list any of them as ignored for the type. An ignored
property's field is still written, with its canonical value, so arrays that differ only in
ignored properties have equal `D`, and with all three ignored `D` equals the default `D` of
the canonical array. The list itself is not in the preimage. It is in the type's extension
metadata, `{"ignore":[...],"value_hash":"ndarray_v1","version":1}` (names sorted, keys sorted, no whitespace), and so
in the logical type identifier: two lists are two logical types. A bare array is hashed with
the data context's list; a cell is hashed with the list of its own column.

**Cells.** Inside a table hash, an array cell becomes the token
`b"orcapod.numpy.ndarray;7b2269676e6f7265223a5b5d2c2276616c75655f68617368223a226e6461727261795f7631222c2276657273696f6e223a317d::ndarray_v1:" + D`: the
logical type's identifier (the extension name, `;`, the extension metadata
`{"ignore":[],"value_hash":"ndarray_v1","version":1}` in hex), followed by the labelled digest. The cell is decoded
to an array first; the stored `.npy` bytes are never hashed.

| Variation | Same `D` by default? |
|---|---|
| Dtype (including width, units, string width), shape, any element bit, structured field names or field order | no |
| C against Fortran memory order | no (`memory_order`) |
| Little- against big-endian byte order | no (`byte_order`) |
| Structured field offsets or item size (aligned against packed) | no (`struct_layout`) |
| Step slices, reversed or broadcast views against their C-contiguous copy | yes |
| `np.matrix`, `np.recarray`, `np.memmap` against the plain array | yes |
| The `writeable` flag, dtype `metadata`, the `align` flag, padding bytes | yes |

The last three rows are what the `.npy` storage does not keep: a value read back from a
store must hash like the value that was written.

### Dtype tags

The tag names the element type without a byte order. For a structured dtype, the tag is a
JSON list with one `[name, tag]` entry per field, or `[name, tag, [dims]]` for a subarray
field, in declared field order. It is written with no whitespace and with non-ASCII
characters escaped (`json.dumps(..., separators=(",", ":"), ensure_ascii=True)`).

| NumPy | Tag | Canonical element bytes |
|---|---|---|
| `bool` | `bool` | one byte, 0 or 1 |
| `int8` ... `int64`, `uint8` ... `uint64` | `int8` ... `uint64` | two's complement or unsigned, little-endian |
| `float16`, `float32`, `float64` | same names | IEEE 754, little-endian |
| `complex64`, `complex128` | same names | real part, then imaginary part |
| `datetime64[ns]`, `datetime64[10ms]`, ... | `datetime64[ns]`, `datetime64[10ms]`, ... | `int64`, little-endian (NaT is the minimum) |
| `timedelta64[s]`, ... | `timedelta64[s]`, ... | `int64`, little-endian |
| `U5` | `ucs4[5]` | five UCS-4 code units, each `uint32` little-endian, NUL-padded |
| `S3` | `bytes[3]` | three raw bytes, NUL-padded |
| `V4` | `void[4]` | four raw bytes |
| `[("b", "f8"), ("a", "i4", (2,))]` | `[["b","float64"],["a","int32",[2]]]` | fields packed in tag order |

### Reference implementation

The implementation below uses only the standard library, and the vectors are pinned:

```python
import hashlib
import struct

def lp(text: str) -> bytes:
    data = text.encode("utf-8")
    return struct.pack("<Q", len(data)) + data

def element_digest(tag: str, shape: tuple[int, ...], data: bytes) -> bytes:
    p = lp(tag) + struct.pack("<Q", len(shape))
    p += b"".join(struct.pack("<q", d) for d in shape)
    p += struct.pack("<Q", len(data)) + data
    return hashlib.sha256(p).digest()

def ndarray_hash(
    tag: str,
    shape: tuple[int, ...],
    data: bytes,
    memory_order: int = 0,
    byte_order: str = "<",
    struct_layout: str = "null",
) -> str:
    p = lp("orcapod.numpy.ndarray") + element_digest(tag, shape, data)
    p += bytes([memory_order]) + lp(byte_order) + lp(struct_layout)
    return hashlib.sha256(p).hexdigest()

six = struct.pack("<6f", 0, 1, 2, 3, 4, 5)
print(element_digest("float32", (2, 3), six).hex())
# 318f6e503e8064e89ce6039453fce709f8e01f60c501af2b63bbbe9cf8fbf90e
print(ndarray_hash("float32", (2, 3), six))
# bef92ae814ed78857164d1aea02e5590ff1ab7f00179f4c75d17aec7cae27317
print(ndarray_hash("float32", (2, 3), six, memory_order=1))
# bb8d317f7bd44a4832eeb7468867b2137621fb539b084de988426dd5928af130
print(ndarray_hash("float32", (2, 3), six, byte_order=">"))
# 1d5b6c2eb0ceaafd3758356256d651c5edf9ca0efa4deecf12c76c4e15bdb637
print(ndarray_hash("float64", (), struct.pack("<d", 2.5)))
# 642ad052de6aa53ffd059e5cd9a2eeeb5519caa3d3eb12efcf9e0c3fdbeab17b
print(
    ndarray_hash(
        '[["a","int8"],["b","float64"]]',
        (1,),
        struct.pack("<bd", 1, 0.5),
        byte_order="|<",
        struct_layout="[16,[0,null],[8,null]]",
    )
)
# a47c34b71f1d8c812f52d3a3b78ef6dbafb3b9adb320123b885cbacf72fa50b8
```

The same values through Orcapod:

```python
import numpy as np

from orcapod.contexts import get_default_context

hasher = get_default_context().semantic_hasher
a = np.arange(6, dtype=np.float32).reshape(2, 3)
print(hasher.hash_object(a).to_string())
# ndarray_v1:bef92ae814ed78857164d1aea02e5590ff1ab7f00179f4c75d17aec7cae27317
print(hasher.hash_object(np.asfortranarray(a)).to_string())
# ndarray_v1:bb8d317f7bd44a4832eeb7468867b2137621fb539b084de988426dd5928af130
print(hasher.hash_object(a.astype(">f4")).to_string())
# ndarray_v1:1d5b6c2eb0ceaafd3758356256d651c5edf9ca0efa4deecf12c76c4e15bdb637
print(hasher.hash_object(np.array(2.5)).to_string())
# ndarray_v1:642ad052de6aa53ffd059e5cd9a2eeeb5519caa3d3eb12efcf9e0c3fdbeab17b
aligned = np.dtype([("a", "i1"), ("b", "<f8")], align=True)
print(hasher.hash_object(np.array([(1, 0.5)], dtype=aligned)).to_string())
# ndarray_v1:a47c34b71f1d8c812f52d3a3b78ef6dbafb3b9adb320123b885cbacf72fa50b8
```

### Torch tensor value hash

A `torch.Tensor` value (since v0.3, ITL-871) is hashed by `TorchTensorHandler`, which returns
`ContentHash(method="torch_tensor_v1", digest=D)`. The hash is defined on the tensor, never on
its stored bytes (a cell is a `torch.save` archive, whose bytes PyTorch does not promise to
keep across versions). It has two steps.

Step 1 is the element digest `E` of the array value hash above, over `(T, shape, B)`,
where `T` is the PyTorch dtype name (`float32`, `bfloat16`), and `B` holds the logical
elements (lazy conjugate and negative bits applied) in C order, little-endian. The dtypes
NumPy does not have give their raw bits: `bfloat16` the 16-bit patterns, `complex32` the real
then the imaginary `float16` of each element, and the `float8` tags (`float8_e4m3fn`,
`float8_e5m2`, `float8_e4m3fnuz`, `float8_e5m2fnuz`, `float8_e8m0fnu`) one byte per element.

Step 2, the value hash:

```
lp(x) = u64le(len(utf8(x))) || utf8(x)
P = lp("orcapod.torch.tensor")
 || E                                  (32 bytes)
 || u8(requires_grad) || u8(conj_bit) || u8(neg_bit)
 || u64le(n) || i64le(s0) || ... || i64le(sn-1)
 || lp(class name)
D = SHA-256(P)
```

`s0 ... sn-1` are the strides, in elements, and the class name is `torch.Tensor` or
`torch.nn.parameter.Parameter`. The leading text is the type's extension name; it keeps a
tensor apart from every other array type, so a tensor and an ndarray with equal elements
never share a hash, also inside an untyped Python structure.

The five properties of step 2 are read from the tensor **as it is stored**
([Arrays and Tensors](../concepts/arrays.md#how-a-tensor-is-stored)): a tensor that does not
cover its buffer is stored as `clone(memory_format=torch.preserve_format)`, so its strides are
those of the clone and its lazy bits are 0. This is what makes
`hash(read(write(v))) == hash(v)`.

Each of the five properties has an option name: `requires_grad`, `memory_layout`, `conj_bit`,
`neg_bit`, `subclass`. A name in the type's ignore list (the `ignore` array of the extension
metadata, `{"ignore":[...],"value_hash":"torch_tensor_v1","version":1}`) writes that property's slot with its canonical
value instead of the real one: `0`, the strides of a C-contiguous tensor of that shape (the
last is 1, each earlier one is the next stride times the next dimension's size, a size of 0
counting as 1), `0`, `0`, `torch.Tensor`. The slot is always present and the list itself is
not in `P`. So values that differ only in ignored properties hash the same, and with all five
ignored `D` equals the strict `D` of the plain contiguous tensor. A bare value is hashed with
the list of the data context; a stored cell with the list of its own column. The cell token is
`<identifier text> || "::" || label || ":" || D`, where the identifier text (the extension
name, `;`, the metadata in hex) holds the list: for the default,
`b"orcapod.torch.tensor;7b2269676e6f7265223a5b5d2c2276616c75655f68617368223a22746f7263685f74656e736f725f7631222c2276657273696f6e223a317d::torch_tensor_v1:" + D`.

| Variation | Same `D` by default? |
|---|---|
| Dtype, shape, any element bit | no |
| `requires_grad` | no |
| Strides of a tensor that covers its buffer (transposed, `channels_last`) | no |
| Lazy conjugate or negative bit of a tensor that covers its buffer | no |
| `torch.Tensor` against `torch.nn.Parameter` | no |
| Device (CPU, CUDA, MPS) | yes |
| Autograd history (`grad_fn`, `.grad`) | yes |
| A view of a larger buffer against its `clone(memory_format=torch.preserve_format)` | yes |

A reference implementation with the standard library only, with `lp` and `element_digest`
from the array reference above:

```python
def torch_tensor_hash(
    element: bytes,
    requires_grad: bool,
    conj_bit: bool,
    neg_bit: bool,
    strides: tuple[int, ...],
    class_name: str,
) -> str:
    p = lp("orcapod.torch.tensor") + element
    p += bytes([requires_grad, conj_bit, neg_bit]) + struct.pack("<Q", len(strides))
    p += b"".join(struct.pack("<q", s) for s in strides) + lp(class_name)
    return hashlib.sha256(p).hexdigest()

# torch.arange(6, dtype=torch.float32).reshape(2, 3)
elements = element_digest("float32", (2, 3), struct.pack("<6f", 0, 1, 2, 3, 4, 5))
print(torch_tensor_hash(elements, False, False, False, (3, 1), "torch.Tensor"))
# 118005088af13c5566b5bc6e798fd5906520e34da424811f6ba128ea2fbd8fcb
```

The same value through Orcapod (PyTorch is optional, so this sample needs it installed):

```python
import torch

print(hasher.hash_object(torch.arange(6, dtype=torch.float32).reshape(2, 3)).to_string())
# torch_tensor_v1:118005088af13c5566b5bc6e798fd5906520e34da424811f6ba128ea2fbd8fcb
```

### The Arrow schema hash

Every schema that enters an identity is hashed as its Arrow schema, by one function,
`StarfixArrowHasher.hash_schema`, labelled `arrow_schema_v1` (developer decision, November
18, 2026, ITL-640). The places are: a source's pipeline identity (the base of every pipeline
hash and stored path) and content identity, an input slot's identity, the system-tag column
names (site 3) and the output schema in a function's `uri` (site 11). The tag and the data
schema are hashed apart, so a data-tag (a column in both) is not a plain tag. Which Arrow
schema: a source's or node's rows' types, from its typed zero-row table, never computed from
rows (a `DerivedSource` takes its origin's, a `CachedSource` its source's); a slot made from
a stream, that stream's; a slot or a `PollingSource` declared with Python types, the type
converter's schema of them, one Arrow type per Python type; a declaration given as a
`pa.Schema`, exactly that. `output_schema()` still reports Python types.

| Not part of the schema hash | Part of it |
|---|---|
| column order and struct field order | the column names and struct field names |
| large and non-large variants of strings, binaries and lists | integer and float width and signedness (`int32` against `int64`, `int8` against `uint8`) |
| the name of a list's item field (`item`, `element`) | nullability at every depth: a column, a list item, a struct field |
| dictionary encoding (a dictionary column is its value type; no stream holds one since ITL-1264, so it never reaches a source's schema hash) | timestamp unit and zone; date32 against date64; decimal precision and scale |
| field metadata and schema metadata, except a logical type's `ARROW:extension:*` keys | `fixed_size_list` against `list`; the fields of a struct |
| | a logical type's whole identifier: extension name and metadata (including the `value_hash` declaration, the built-in layout version, a library type's ignore list, a user class's identity record, or a native container's embedded element identifier), and a logical type against its storage type |

The schema hash is the hash of the declared schema (developer decision, November 21, 2026,
ITL-640, option (a)). Every logical type, in whatever form it arrives, is first brought to
one form, its **storage form**: its storage type with its identifier as the
`ARROW:extension:name` and `ARROW:extension:metadata` field metadata, at any depth (list,
large list and fixed-size list items, struct children, map keys and items;
`logical_types.canonical_form.storage_form_schema`). So one logical type has one schema
hash whether it is a live `pa.ExtensionType`, in the metadata form of a table read back from
a store or passed through `normalize_extension_columns`, or in a process where pyarrow has
not registered it. The schema hash uses the storage type and identifier directly, so it
includes the declared hash procedure for handled and stored types alike. It needs no
registry lookup or value-handler rewrite.

The table hash (§9) is a separate procedure: there a value-hashed type's cells become their
value hashes in a `large_binary` column that keeps the identifier. So
`hash_schema(table.schema)` is not the schema inside `hash_table(table)` (it was, under the
rule before option (a), ITL-981), and nothing may rely on it.

The same walker gives the form of every other place a schema is compared or saved:

- the comparisons of a bind, a polled batch and a stored read (below) compare `hash_schema`
  of one field each, so they see the storage form;
- the saved-schema writer (`pipeline.serialization.arrow_type_texts`) writes the storage
  form, a logical type as `extension<name;hex-metadata>` at any depth;
- a schema declared in Arrow (a slot's `pa.Schema`, a `PollingSource` implementation's
  `impl.schema()`) and a saved schema read back (`arrow_schema_from_texts`) take the
  **declaration form** (`declaration_form_schema`): the storage form, except that a logical
  type at the top of a column becomes the live type, which is what a source holds and what
  gives the column its Python type. Arrow cannot build an empty table with an extension type
  inside a list, struct or map, so an identifier nested in a plain container is never made
  live. Blueprint slots, saved schemas and raw Arrow streams can still carry the stored
  identifier. Sources, including a polling implementation's Arrow declaration, require
  incoming logical fields to be live extension types.

Python declarations produce implicitly nullable nested fields in data context v1.
For example, `list[int]` and `list[int | None]` convert to the same Arrow type
and yield the same Arrow schema hash for that column. An explicit Arrow field
flag is preserved and hashed at every depth, including in a list item or struct
child. A column's top-level nullable flag also enters the hash. Function output
validation uses each declared output type independently of these storage flags.
The type comes from the explicit `output_schema` for that output, or from the
return annotation when the schema supplies no type for it.

What a schema must therefore agree on to be one identity:

- **A bind** accepts a source whose Arrow types equal the slot's, as this hash compares them,
  with one difference allowed: a non-null top-level column where the slot's column is
  nullable (`T` into `T | None`); nullability below the top level must match. A slot
  declared `int` means `int64`, `datetime` means `timestamp[us, tz=UTC]`: a source of another
  width, unit or zone is refused, and the message says to declare the slot from the source
  or with an Arrow schema (`SourceNode(name, tag_schema=pa.schema(...), data_schema=...)`).
- **A polled batch** of a `PollingSource` whose declared schema fixed its identity must have
  the declared Arrow types (`impl.schema()` may return a `pa.Schema`); another is refused
  before it is committed.
- **A stored read** of a `DerivedSource` (`node.stored_source()`) must have its origin's Arrow
  types; a store that gives a column back as another type (Delta reads a `fixed_size_list`
  back as `large_list`, ITL-1275) is refused, naming the column and both types. A column's
  top-level nullability is the stored rows' own.
- **A saved job** writes each slot's Arrow types, nested nullability, units and logical type
  identifiers included, and a load rebuilds them.

## 9. Arrow Table Hash (`arrow_v1`)

`StarfixArrowHasher.hash_table` hashes datagram payloads, tables for default in-memory
source ids, entry, instance and pipeline record preimages, and operator and cached-source
records. It also hashes the identity table that contributes to a raw stream's source
chain. It returns `ContentHash(method="arrow_v1", digest=D)`. A pyarrow table given as a
value uses `hash_table_strict` (below). `D` is 35 bytes: the starfix hash format number
`00 00 02` followed by a SHA-256 digest (hash format 2), computed by `starfix` 0.6.0 or
newer, the Rust implementation. With the float options off it is byte-identical to the
pure-Python starfix-python 0.5.0 that Orcapod used before (ITL-1179), except for two
dictionary inputs starfix-python 0.5.0 got wrong, which starfix 0.6.0 documents: a
dictionary over a sliced nested fixed-size list (0.5.0 hashed values corrupted by
pyarrow's `take`, ITL-1223) and a dictionary whose empty dictionary has no offsets buffer
(0.5.0 raised `TypeError`). So what changed with the move is exactly:

- the hash of a table Orcapod builds that holds `-0.0` or a NaN other than the ordinary
  one (the float rule, below), and every hash built on it;
- the hash of a pyarrow `Table` or `RecordBatch` given as a value, and of every structure
  that contains one: it carries the label `arrow_strict_v1` instead of `arrow_v1` (the same
  digest bytes; the enclosing structure hash embeds the label);
- the two dictionary inputs above.

Every other hash is unchanged.
The byte layout is specified in starfix's `docs/byte-layout-spec.md`. Every starfix call
goes through one module, `hashing/starfix_digest.py`, which states which use gets which
float options.

**The float rule.** Orcapod hashes with starfix 0.6.0 or newer, with
`normalize_negative_zero` and `normalize_nan` explicitly on for the Arrow tables Orcapod
builds (streams, rows, tag and data datagrams, record-id and entry-id preimages, operator and
cached-source record hashes, the tables behind default source ids); starfix's own default
for both is off. So, in `float16`, `float32` and `float64` leaves at every depth (lists,
fixed-size lists, structs, dictionaries, extension storage), `-0.0` hashes as `0.0` and
every NaN (any sign or payload, quiet or signalling) as the ordinary NaN: `0x7e00`,
`0x7fc00000`, `0x7ff8000000000000`. This matches how Orcapod matches float keys (Polars:
`0.0` equals `-0.0`, NaN equals NaN), so two rows that match as keys have equal key hashes.
Stored values are never rewritten: only the hash input is normalized. A hash with the
options on equals the hash with them off of the same table with those values normalized.
The options are not recorded in the digest, so they are part of the `arrow_v1` procedure,
not a setting. Out of scope, strict as before (every bit counts): every library value
hash (numpy and torch arrays, their own canonical bytes; pandas values, through
`arrow_ordered_v1`; Polars values, their own starfix digest with the options off; a
pyarrow `Table` or `RecordBatch` given as a value, `arrow_strict_v1`) and the semantic
hasher's Python floats (function defaults, operator arguments, fields of user classes).
A library value inside a cell is replaced by its strict value digest before the row is
hashed, so a row normalizes only its plain float columns.

**The strict table hash (`arrow_strict_v1`).** `StarfixArrowHasher.hash_table_strict` is
the procedure of `hash_table` with both float options explicitly off: the same Arrow table
hash by bits. It is used where a value's representation is an Arrow table: a pyarrow
`Table` or `RecordBatch` given as a value (`ArrowTableHandler`). No logical type defines its
value hash as an unordered Arrow table hash today; pandas uses the ordered hash and Polars
its own digest, both strict. A table Orcapod builds enters an identity structure wrapped in
`OrcapodTable`, which the semantic hasher sends to `hash_table`, so the two never mix.

**Label.** `arrow_v1` names this procedure: the replacement of extension-typed cells by
their value digests, then the starfix digest. It moves to `arrow_v2` only when an existing
table would get a different digest. Its number is not kept equal to the starfix format number.

| Label | starfix | Format prefix | Orcapod |
|---|---|---|---|
| `arrow_v0.1` | 0.4 | `00 00 01` | up to v0.2 |
| `arrow_v1` | 0.5 (pure Python); 0.6.0 or newer (Rust), float options on, from v0.4 | `00 00 02` | v0.3 and later |
| `arrow_strict_v1` | 0.6.0 or newer, float options off | `00 00 02` | v0.4 and later |

**What is part of the hash.** Column names, Arrow types (with large and non-large layouts of
strings, binaries and lists hashing alike), nullability at every depth (top-level columns,
struct fields and list items, whether or not the column holds data), every value, row order, list element
order, list lengths at every depth, null structs (distinct from structs whose fields are all
null) and the row count. Column order and struct field order are not part of the hash:
this is the hash of Orcapod's own tables (streams, datagrams, rows), which ignore order on
purpose. A value whose own equality depends on order is hashed with
`StarfixArrowHasher.hash_table_ordered` instead, which is the same procedure with starfix's
`ordered_columns` and `ordered_struct_fields` options on, so that column order and struct
field order at every depth are part of the digest. It is a procedure of its own, labelled
`arrow_ordered_v1`; pandas values take it with that label (§10). How a
table is split into chunks or slices is not part of it either. A `fixed_size_list<T>[n]`
column hashes differently from a `large_list<T>` column with the same values. Extension
columns are hashed as their storage type plus their extension name and metadata, including
pyarrow's canonical extension types (`arrow.uuid`, `arrow.fixed_shape_tensor`); only
`ARROW:extension:*` metadata is hashed, all other metadata is ignored. List item names
(`item`, `element`) are not part of the hash.

**The hashed type is the declared type.** Before starfix sees a table, Orcapod replaces the
values of logical types whose columns are hashed through a value handler (`File`,
`Directory`, `numpy.ndarray`, ...) by their cell tokens, `<identifier>::<label>:<digest>`,
typed `large_binary`. A UUID or `Path` column is hashed as stored. Both routes keep the
identifier on the hashed field, so its `value_hash` declaration enters the table hash
even on an empty or all-null column. The identifier selects the algorithm and the visitor
checks that the context can supply it. A native container follows its innermost element.
The type each column is hashed under is
derived from its declared type alone (`SemanticHashingVisitor.hashed_type`): every struct and
list field keeps its name, nullability and metadata. A column therefore hashes under one type
whether it has data, only nulls or no rows (ITL-942: before v0.3 the type was rebuilt from the
first non-null value, which dropped nested nullability for a column with data).

**Hash declaration errors.** A missing or mismatched column handler, a handler returning
a hash with a different label than the type declares, a column handler for a type declaring
`stored`, or a labelled column supplied in Arrow storage form raises
`ValueHashMismatchError`. The error names the column identifier, the failing element's
path and identifier, the declaration and what the context found. A path such as
`samples[*][*]` identifies the elements of a nested native container. Configured handlers
are validated at context construction or when a
deferred logical type first loads. Runtime registrations are checked when a column is
hashed. Bare value hashing also checks the returned label. An Arrow storage-form field
declaring `stored` has the same hash as the live type.
A missing optional package raises `MissingOptionalDependencyError`.

**What cannot be hashed.** starfix raises `ValueError`, naming the column path and type, for:
data of `null`, `map`, interval, `string_view` and `binary_view` columns (whatever the row
count; their schemas hash); union and run-end-encoded types; two schema nodes sharing a path
(duplicate column names, or a name containing `/` that aliases a struct child, such as a
column `"a/b"` next to a struct column `a` with a child `b`); and a non-nullable field holding
a null. A source whose table has such a column fails when it is constructed.

#### The data context of a stored row

A label names the algorithm that produced one hash. It does not say which generation of
Orcapod's hashing a stored row belongs to. That is the **data context**: one key that changes
whenever any existing hash value can change (the hashers, the identity definitions, the
record-id recipes, the libraries behind them). Provisional features and their downstream
hashes can change in a later release under the same key
([Provisional files](golden-hashes.md#provisional-files)). Orcapod v0.3
writes `std:v1:default`; everything stored before v0.3 is the earlier generation,
`std:v0.1:default`. The manifest of
the current data context is `orcapod/contexts/data/v1.json`. It is frozen at the release of
the library version that contains it and never edited afterwards, except in its `golden`
section: the history gains revisions as golden values are added and released, and the
digests of the provisional files, which no release freezes, follow those files
([Golden Hashes](golden-hashes.md)). It names the hashers, the
definitions that live in code, the libraries the hashes depend on and what changed from the
previous data context. Logical types are not part of it: they are registered in
`orcapod/contexts/logical_types.json` and versioned by their own identifier.

Every row Orcapod stores names its data context in the column `__data_context`:

| Table | Layout (last path component) |
|---|---|
| Function-node pipeline table | `pdb_v3` |
| Function result table | `rdb_v1`, after the revision of the data function type's record (`.../python.function.v1/rev1/rdb_v1`; see [Data function types](data-function-types.md)) |
| Operator-node cache table | `odb_v4` |
| Cached-source table | `sdb_v2` |
| Side-effect invocation log | `tdb_v2` (provisional in 0.4.0) |

The layout component is always the last component of a table's path, also when a
`CachedSource` is given an explicit `cache_path`. The `sdb_v2` layout stores
nullable token fields and hashes records with those flags. An `sdb_v1`
table is reported as an older layout and left untouched. A bound source can
populate a new `sdb_v2` table from its live data. Each row of an `sdb_v2` table also
stores `__recorded_at` (`timestamp[us, tz=UTC]`, never null): when the cache wrote the
row. It is appended after the row's `_record_hash` is computed, so it is in no hash, and
no read of the cache presents it.

Operator caches use the output stream's declared Arrow fields for records and their
hashes. Every row of an `odb_v4` operator cache and of a `pdb_v3` pipeline table also
stores `__node_hash`, the labelled node hash of the node that wrote it (ITL-2237): one
table holds the rows of every node with one pipeline hash, also of jobs that bind the
same sources under other slot names (one content hash, two node hashes), and a stored
view keeps the rows that hold both its content hash and its node hash in both table
scopes. A run writes under the hash of its current wiring. A loaded node reads an
earlier saved run by the hash saved with it.
A saved job records each function and operator node's node hash
(`run.node_hashes`), and a loaded node reads by it. `odb_v3` and
`pdb_v2` tables (and older) are reported as an older layout and left untouched. LOG
computes fresh records for the new layout; an ordinary function node rebuilds its
pipeline rows from the result tables (`rdb_v1`, unchanged) without calling the function.
A function pod that takes the invocation context (`ctx_arg`) is the exception: it finds
the `pdb_v2` table under its name and raises `SideEffectLogDataContextError` before it
delivers anything (below, "Tables of another layout"), so its old `pdb_v2` tables must be
handled first (moved out of the store, accepting that their inputs are delivered again).

To carry stored rows forward from saved jobs without running them, use
[`orcapod migrate-node-hash`](../troubleshooting.md#after-an-upgrade-a-jobs-stored-rows-are-not-found-pdb_v2-odb_v3).

**Rows of the current data context are the current entries.** Key lookups match rows of the
current data context only, and every read of a whole table (a node's `as_table()`,
`iter_data()`, `get_all_records()`, `stored_source()`, a cached function's
`get_all_cached_outputs()`, a stored operator node, a `CachedSource`) leaves rows of another
data context out. Those rows are never changed or deleted, and a read that leaves rows out
logs one warning per table with their number (logger `orcapod.contexts.stored`).

**Tables of another layout.** A table whose last path component is not one of the current
layouts above was written by another build of Orcapod. Orcapod does not read it as results
and never modifies it. The path of a table holds hashes (of the function's output schema, of
the pipeline), and another build can compute other hashes, so such a table is not looked for
at a computed path. The beginning of a path holds no hash: the job, then the name of the
function (`<job>/<function>/...` and `<job>/_result/<function>/...`, or `<function>/...` in
a separate result database;
`side_effect_function/<function>` for a function pod that takes the invocation context;
`side_effects/<pod>` for a side-effect pod; the explicit `cache_path` or `<prefix>/source`
for a cached source). A node lists the tables stored under that beginning
(`list_table_paths` of the database) and reports, once, those whose last component is not a
current layout. They are not read, so they are reported without a number of rows:

```text
Found 2 tables written by an earlier version of Orcapod under 'my_job/double' (older table
layout, data context std:v0.1:default): 'my_job/double/.../pdb_v1', ... They are not used
and are left unchanged; they can be migrated later. Tables of another function or node with
the same name are included.
```

A table of another function or pod with the same name in the same job, and a table of
another node of the same function, count as well. A store that cannot list its tables
(`TableListingNotSupportedError`) is not searched. Stores of the versions before 0.4 are not
looked for otherwise: nobody has one, and their layouts had the names the first release uses
again (ITL-1259).

Nodes that perform side effects are the exception. A completion is looked up by its key, so
completions stored under another data context would not be found and every side effect would
be performed again. There are two kinds: a side-effect pod (`@side_effect_pod`, `@sink_pod`,
`@tap_pod`), whose completions are in its invocation log, and a function pod that takes the
invocation context (`@function_pod(ctx_arg=...)`), whose completions are in its pipeline and
result tables. Either raises `SideEffectLogDataContextError`, naming the tables, before
doing anything when it finds a table of another layout anywhere under its name, or
completions of another data context in its current tables. Because every such table under
the name counts, an unrelated pod of the same name in the same job raises the error too;
the error names every table so that you can tell. When the database cannot list its tables,
the node logs one warning saying that it could not look for older completions, and
proceeds.

A node stores rows for inputs of its own data context only: an input of another data context
raises `InputValidationError` naming both keys before anything is written. This holds for
nodes, caches and cached sources used directly; inside a `PipelineJob` every input is wrapped
in a source node of the default data context, so the refusal is not reached there. (What
should eventually happen instead is tracked in ITL-951.) `std:v0.1:default` itself is not shipped
with v0.3 and does not resolve. A pipeline or job file loads only at the current file format
(`0.4.0`); a file saved by an earlier release is refused, and saved schema text always holds
the full logical type identifier. See [Saving and loading a job](../concepts/function-pods.md#saving-and-loading-a-job).

`stored_data_contexts(database, record_path)` reads a stored table and counts its rows by
data context. A table without the column reports all its rows under `std:v0.1:default`.

```python
from orcapod import PipelineJob, function_pod
from orcapod.contexts import stored_data_contexts
from orcapod.databases import InMemoryArrowDatabase
from orcapod.sources import DictSource


@function_pod(output_keys="doubled")
def double_for_contexts(x: int) -> int:
    return 2 * x


context_store = InMemoryArrowDatabase()
context_job = PipelineJob(name="contexts_demo", database=context_store)
with context_job:
    rows = DictSource(data=[{"k": "a", "x": 1}, {"k": "b", "x": 2}], tag_columns=["k"], tag_only_columns=True)
    _ = double_for_contexts.pod(rows, label="dbl")
context_job.run()

for path in sorted(context_store.list_sources()):
    print(path[-1], stored_data_contexts(context_store, path))
# rdb_v1 {'std:v1:default': 2}
# pdb_v3 {'std:v1:default': 2}
```

```python
import pyarrow as pa
from orcapod.contexts import get_default_context

hasher = get_default_context().arrow_hasher
digest = hasher.hash_table(pa.table({"x": pa.array([1, 2, 3], pa.int64())}))
print(digest.method, digest.digest[:3].hex())
# arrow_v1 000002
```

## 10. pandas Value Hash (`pandas_dataframe_v1`, `pandas_series_v1`)

This hash is provisional in v0.3 (see [section 8](#8-array-value-hash)).

A `pandas.DataFrame` or `pandas.Series` value (a pod input or output, a value in a source
column, or any object given to the semantic hasher) is hashed by
`pandas_frame_content_hash` / `pandas_series_content_hash` in
`orcapod/hashing/pandas_value_hash.py`.

The pandas dependency is capped below 3 (`pandas>=2.2.3,<3`) for v0.3.0: the hash and its
round trip are verified on pandas 2 only. ITL-1054 lifts the cap.

Storage and hashing are separate (developer, November 12, 2026). Storage is the library's
own serialization: the Arrow IPC stream of `pa.Table.from_pandas(value,
preserve_index=True)`, read back with `to_pandas()`. The hash is defined by Orcapod and is
about the content of the value; it is never a hash of the stored bytes.

```text
ContentHash("pandas_dataframe_v1" | "pandas_series_v1",
            sha256(canonical_json(descriptor) + b"\x00" + b"arrow_ordered_v1:" + D))
```

- `D` is the 35-byte digest of `StarfixArrowHasher.hash_table_ordered` (§9) over the
  **values table**: `pa.Table.from_pandas(value, preserve_index=True)` with its fields
  renamed by position, `c0 .. cN-1` for the columns in frame order, then `i0 .. iM-1` for
  the index levels in order. A Series is digested as its one-column frame. `D` covers the
  values, the Arrow types, row order, the row count, **column order, index level order and
  struct field order** in the prepared table. Struct fields inferred from an `object`
  column are sorted by name at every depth.
- `descriptor` is canonical JSON (sorted keys, `,` and `:` separators, UTF-8) in a grammar
  Orcapod owns, built from the pandas objects themselves. It carries what the Arrow values
  do not show: `attrs`, typed labels, `columns.names`, the dtype of the column axis, index
  level names and the pandas dtypes.
- `D` enters with its label, `arrow_ordered_v1:`: it is computed by the data context's Arrow
  hasher, and a hash fed into another hash carries its label (ITL-1154).

```text
frame:  {"kind": "orcapod.pandas.dataframe", "height": <rows>, "attrs": <attrs>,
         "columns": [[<label>, <dtype>], ...],      in column order
         "columns_names": [<label>, ...],           columns.names, one per column level
         "columns_dtypes": [<dtype>, ...],          column axis, one per column level; a
                                                    pd.ArrowDtype level is
                                                    {"arrow": <Arrow type text>}
         "index": [[<name>, <dtype>], ...]}         index levels in order: name, dtype
series: {"kind": "orcapod.pandas.series", "height": <rows>, "attrs": <attrs>,
         "name": <label>, "dtype": <dtype>,
         "index": [[<name>, <dtype>], ...]}

<attrs> := attrs as the JSON object storage keeps ({1: "x"} is {"1": "x"}; a tuple is a
           list); attrs with an entry JSON cannot write are refused
<name>  := <str> | null                             an index level name as storage restores
                                                    it: its text
<label> := <str> | null | {"bool": b} | {"int": n} | {"float": <float.hex()>}
         | {"tuple": [<label>, ...]}
         | {"timestamp": [<count since the epoch, in unit>, <unit>, <tz or null>]}
         | {"date": <iso date>}
         | {"timedelta": [<count, in unit>, <unit>]}
         | {"period": [<ordinal>, <period alias>]}
         | {"nat": "datetime" | "timedelta"}
<dtype> := {"numpy": <numpy dtype name>}
         | {"masked": "Int8" | ... | "UInt64" | "Float32" | "Float64" | "boolean"}
         | "string"                                 pd.StringDtype, any storage
         | {"datetimetz": [<unit>, <tz>]}            <tz>: the text storage writes:
                                                    "UTC", "Europe/Berlin", "+01:00"
         | {"categorical": {"categories": [<dtype>, [<label>, ...]], "ordered": <bool>}}
         | {"period": <period alias>} | {"interval": [<subtype dtype>, <closed>]}
         | {"arrow": <Arrow type text>}             pd.ArrowDtype of a non-nested Arrow type:
                                                    str(type), "large_binary", "null",
                                                    "timestamp[ns, tz=UTC]"
```

A nested, dictionary or run-end `pd.ArrowDtype` has no term: storage cannot read such a
column back, so the value is refused (see "What is refused" below).

`kind` is the name of the value's logical type (its Arrow extension name).

**The hash is strict.** Everything about a value that can be changed is part of its
identity (developer, November 11 and 12, 2026), with one exception: **a property storage
does not restore never counts**, so that a value read back from a database hashes exactly like
the value that was written. `PANDAS_IDENTITY_PROPERTIES` in
`orcapod/hashing/pandas_value_hash.py` is the one list in code of every property below.

| Property | Part of the hash | Carried by |
|---|---|---|
| Column order | yes | `D` (ordered) |
| MultiIndex level order (frame and Series) | yes | `D` (ordered) |
| Values, row order, row count, Arrow type (int width, datetime unit and timezone) | yes | `D` |
| Index values, index level names (as the text storage writes), index dtype (as storage restores it) | yes | `D`, descriptor |
| `columns.name` / `columns.names` | yes | descriptor |
| Dtype of the column axis, per level (an `int64` versus an `object` Index of the same labels) | yes | descriptor |
| Column label type where the labels have one type (`0` versus `"0"`), MultiIndex columns versus flat labels | yes | descriptor |
| Series name, typed (`0` versus `"0"`); a frame versus its one-column Series | yes | descriptor |
| pandas dtype where the Arrow values coincide: `Int64` versus `int64`, `boolean` versus `bool`, `string` versus `object` | yes | descriptor |
| Categorical versus string; the category list, including unused categories; category order; `ordered` | yes | descriptor |
| `attrs` (as the JSON object storage keeps: `{1: "x"}` is `{"1": "x"}`) | yes, although pandas' equality ignores it | descriptor |
| `-0.0` versus `0.0` | yes, although pandas calls them equal: the values are hashed as bytes | `D` |
| `flags` | never: storage does not restore it | |
| Type of an index level name (`1` versus `"1"`) | never: storage writes the name as text | |
| Types of column labels of mixed type (`0` beside `"b"` versus `"0"` beside `"b"`) | never: storage writes such labels as text | |
| A masked, string or Arrow dtype of an index level (`Int64` versus `int64`) | never: storage restores an index level as NumPy | |
| `RangeIndex` versus an `int64` index with the same values | never: storage restores an `Index` | |
| `freq` of a `DatetimeIndex` or `TimedeltaIndex` | never: storage does not restore it | |
| Unused levels of a MultiIndex | never: storage does not restore them | |
| Storage of a string dtype (`string[python]` versus `string[pyarrow]`) | never: storage restores `string[python]` | |
| `object` dtype of a column that reads back as another dtype | never: see below | |
| Key order of dicts in an `object` column | never: a `dict` is unordered | |

**`object` columns are hashed in the form storage restores.** An `object` column or index
level whose values are not strings does not read back as `object`: `[1, 2]` reads back
`int64`, `[1, None]` reads back `float64`, `datetime` objects read back `datetime64[us]`.
Such a column is described and digested in the form it reads back in, so it hashes like the
typed column it becomes. An `object` column of lists or dicts stays `object`, but its
elements can change (a list `[1, None]` reads back `[1.0, nan]`), so the Arrow form of what
is read back is digested. The hash sorts inferred struct fields by name at every depth,
including inside lists, so dictionary insertion order gives the same hash across PyArrow
versions. Any other `object` column that reads back as `object` (strings, bytes, decimals,
dates) is hashed as it is.

**The axes are described as storage restores them.** Storage writes the name of an index
level as text. The index names `1` and `"1"` are therefore one name once read back, and
**they hash equal**: a hash that told them apart would change when the value is read from a
store. `columns.names` and a Series' name are restored with their types, so they stay typed
(`0` versus `"0"` differ). The dtype of each level of the column axis is restored, so it is
part of the hash. A timestamp or duration label is the integer count in its own unit, with
the unit.

More consequences of the same rule:

- **Column labels of mixed type hash as their text.** Storage restores labels of one type
  with that type (`0, 1` stay integers), but writes labels of mixed type as text: the
  columns `0, "b"` read back `"0", "b"`. So a frame with the columns `0, "b"` and one with
  `"0", "b"` hash equal.
- **An index level hashes as the NumPy level it reads back as.** Storage restores a column
  with its masked, string or Arrow dtype, but an index level as NumPy: an `Int64` index
  reads back `int64` (`float64` when it holds a missing value), a `string` index reads
  back `object`. So an `Int64` index and the `int64` index with the same values hash
  equal. Categorical, timezone-aware, period and interval index levels are restored and
  keep their dtype.
- **The categories of a categorical are described with the dtype storage restores.** The
  categories are read back from the Arrow dictionary: `object` categories `[1, 2]` read
  back `int64`, and `string` categories read back `object`. So a categorical with `object`
  categories `[1, 2]` and one with `int64` categories `[1, 2]` hash equal. The category
  list, its order, unused categories and `ordered` are restored and count.
- **A column is described with the dtype its Arrow schema restores.** A
  `pd.ArrowDtype(pa.string())` column reads back as `string`, so the two hash equal. An
  Arrow decimal column reads back as `object` holding `Decimal` values and is hashed in
  that form. Other `pd.ArrowDtype` columns are restored as they are, with their exact Arrow type.
- **A column that reads back as Arrow `null` is digested as an all-null `large_string`
  column.** Starfix refuses a `null` column, and storage cannot restore the type of a column
  with no value: an all-null or empty `pd.ArrowDtype` decimal column reads back as `object`
  holding `None`, exactly like a plain `object` column of `None`. Every column whose
  restored Arrow type is `null` is therefore digested as an all-null `large_string` column
  of the same length (a cast of a null array holds no value, so nothing is inferred), for a
  value and for its read-back alike. The dtype descriptor of both the all-null or empty
  decimal column and the all-null or empty `object` column is `{"numpy": "object"}`, so they
  **hash equal**; the height still counts, and a `string`-dtype column of `None` (descriptor
  `"string"`) stays different. Other all-null or empty columns (Arrow string, timestamp,
  integer, `Int64`, `string`, categorical) keep their own types and are
  unchanged.
  A `pd.ArrowDtype` of a non-nested Arrow type is described by its Arrow type text, so
  `pd.ArrowDtype(pa.null())` (`{"arrow": "null"}`) never hashes like a
  `pd.ArrowDtype(pa.large_string())` column of `None`, and `binary` and `large_binary`
  columns (which storage restores as themselves, although D unifies large and non-large
  variants) hash differently. A decimal column is the exception that shows the rule: storage
  restores it as `object` (each value comes back exactly, digits and scale included; the
  dtype and its declared precision do not), so two precisions hash equal. A nested
  `pd.ArrowDtype` (list, struct, map, union), a dictionary or a run-end type is refused:
  storage cannot read it back (ITL-1054).
- **A timezone is the text storage writes for it** (`"UTC"`, `"Europe/Berlin"`,
  `"+01:00"`), whatever class holds it: `datetime.timezone(timedelta(hours=1))` is read
  back as another class of the same offset, and both hash equal.

The descriptor holds the column labels, `columns.names`, a Series' name and the index names
as read from the frame storage builds for the value's Arrow schema. The value's own labels
and names must still be in the grammar: a label of another type raises `ValueError`.

**`attrs` must be JSON.** Storage writes `attrs` as JSON. A key that is not text is written
as text (`{1: "x"}` reads back `{"1": "x"}`, and hashes like it), and a tuple reads back as
a list. `attrs` with an entry JSON cannot write (a `set`, an arbitrary object, a tuple as a
key) are refused: the hash and `python_to_storage` raise `ValueError` naming the key, on
every supported pyarrow version (pyarrow itself would drop the whole `attrs` with a
warning, or raise `TypeError`, depending on its version). With `attrs` in the ignore list
the hash does not read them (it never copies them either, so `attrs` that cannot be copied
do not matter then).

A label or dtype outside the grammar raises `ValueError` naming it (a dtype error names its
column).

**What is refused.** Storage refuses, when the value is written, a value it would not
restore, and the hash refuses the same values with the same `ValueError` (one check,
`require_restorable` in `orcapod/hashing/pandas_value_hash.py`; ITL-1054). The message names
the column, index level or column-axis level and the reason. Refused, on every supported
pyarrow version:

- **MultiIndex levels that would be written in another order.** pyarrow fetches index level
  `i` with `index.get_level_values(i)`, which pandas resolves as a level *name* first. So
  level names that are also level positions (`names=[1, 0]`; `1.0` and `True` count as `1`)
  would be written, and read back, with the levels swapped, and nothing would raise.
- **Values storage cannot read back.** A `pd.ArrowDtype` column (or Series) of a list,
  large list, fixed-size list, list view, struct, map, dictionary, run-end or union type,
  of fixed-size binary, or of an Arrow extension type (`uuid`, `json`, `bool8`, a fixed-shape
  tensor); an index level of a `pd.ArrowDtype` list, large list, fixed-size list, struct,
  map, dictionary, fixed-size binary or `float16` type; a column axis (any level of it) that
  is categorical, period, timedelta, interval, `datetime.date` objects, or a `pd.ArrowDtype`
  timestamp, duration, time, bool, date, decimal or unsigned integer, which includes a
  Series named with a `pd.Timedelta`, `pd.Period` or `datetime.date`; a categorical column,
  Series or index whose categories are tuples (they read back as arrays, which cannot be
  categories; ITL-1115) or intervals.
- **Index levels whose values cannot be read back.** A `pd.ArrowDtype` `time64[ns]` index
  level holding a value that is not a whole number of microseconds (ITL-1118), and a
  MultiIndex level holding tuples or lists, which read back as arrays that cannot be the
  values of a MultiIndex level (ITL-1120). These failures depend on the values, so each
  index level is converted once, in full, and a MultiIndex is assembled once, when a value is
  written or hashed; columns are checked without converting any row.
- **Index level names that would read back as another name.** pyarrow drops a name of the
  form `__index_level_<n>__` (its own name for an unnamed level), so such a level reads back
  unnamed (ITL-1119). Names are compared as the text storage writes for them.
- **Column labels that would read back as another label.** pyarrow restores a bool label
  from its text, so the label `False` (a one-column bool axis, a Series named `False`, a
  `False` in a level of a MultiIndex column axis) reads back `True` (ITL-1116). Labels are
  compared as text, so mixed-type labels, which storage writes as text, are not a change.
- **Labels and names that collide once written as text** (the index name `1` with a column
  `"1"`; integer names of MultiIndex levels): two fields of one name, and the value read
  back would have lost its index. Distinct labels that read back equal (the labels `True`
  and `False` both read back `True`) would come back as duplicates.
- **Values Arrow cannot convert** (mixed or non-Arrow values, `complex128`, sparse columns,
  a categorical of periods, a `float16` column axis, an index of a type Arrow does not
  support).

Before v0.3 such values were written: a value of the first kind reads back changed, and one
of the second kind cannot be read at all.

```python
import pandas as pd
from orcapod.contexts import get_default_context
from orcapod.logical_types.pandas_type import LogicalPandasDataFrame

semantic_hasher = get_default_context().semantic_hasher
swapped = pd.DataFrame(
    {"a": [10, 20]},
    index=pd.MultiIndex.from_tuples([("p", 7), ("q", 8)], names=[1, 0]),
)
try:
    LogicalPandasDataFrame().python_to_storage(swapped)
except ValueError as error:
    print(str(error).split(":")[0])
# index level 0 (name 1)
try:
    semantic_hasher.hash_object(swapped)
except ValueError as error:
    print(str(error).split(":")[0])
# index level 0 (name 1)
```

**What a data context can make the hash ignore.** Nothing is ignored by default. The
registration file (`orcapod/contexts/logical_types.json`, `hash_ignore`) can name, per type,
properties the hash ignores. The list is saved in the logical type's extension metadata, so
two lists are two logical types, and a column stored under another list is refused on read.
The preimage keeps its shape: an ignored property is hashed with a fixed value.

| Option | Type | When ignored |
|---|---|---|
| `column_order` | DataFrame | the columns are hashed sorted by the canonical JSON of their typed labels |
| `series_name` | Series | `name` is hashed as `null` |
| `attrs` | both | `attrs` is hashed as `{}` |

Every other property always counts, and the properties storage does not restore never do;
neither kind is an option.

**Names.** The logical types are `orcapod.pandas.dataframe` and `orcapod.pandas.series`
with metadata `{"ignore":[],"value_hash":"pandas_dataframe_v1","version":1}` for a frame.
A Series declares `pandas_series_v1`. Before v0.3 they were stored as `pandas.dataframe` /
`pandas.series`; those names are not registered any more, and a column stored under them is
refused on read. Before v0.3 a pandas value was also hashed as an Arrow table (§9, order
ignored), so a frame and the same frame with its columns reordered shared a hash, and a
cached pod could be served the result computed for the other one (ITL-897, ITL-887).

```python
import pandas as pd
from orcapod.contexts import get_default_context

semantic_hasher = get_default_context().semantic_hasher
frame = pd.DataFrame({"a": [1, 2], "b": ["x", "y"]})
print(semantic_hasher.hash_object(frame).method)
# pandas_dataframe_v1
print(semantic_hasher.hash_object(frame) == semantic_hasher.hash_object(frame.copy()))
# True
print(semantic_hasher.hash_object(frame) == semantic_hasher.hash_object(frame[["b", "a"]]))
# False
print(semantic_hasher.hash_object(frame["a"]).method)
# pandas_series_v1
```
