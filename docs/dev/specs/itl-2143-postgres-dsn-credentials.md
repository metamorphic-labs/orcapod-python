# ITL-2143: a saved PostgreSQL connection string never chooses the reader's credential

## Problem

A saved job keeps the connection string (`dsn`) of every PostgreSQL table source and
PostgreSQL connector. On save, `_dsn_for_save` omits three parameters that hold a secret
(`password`, `sslpassword`, `oauth_client_secret`). On load, `refuse_saved_credentials`
refuses a connection string that holds one of them, but only in a read-only view and in a
repository load (`reader_credentials_only`); a full file load uses the saved string as it is.

Parameters that do not hold a secret but choose where the credential comes from are saved
and used: `passfile`, `service`, `sslcert`, `sslkey`, and others below. A saved
`passfile=<path>` or `service=<name>` makes the reader's process authenticate with a
password file or service entry that the reader did not choose, and could pick another of
the reader's own credentials (another service entry, another client certificate). The
connection string should say where to connect. It should never say who the reader is or
how they prove it.

## Classification of every libpq parameter

The list below comes from `psycopg.pq.Conninfo.get_defaults()` of the libpq that ships with
psycopg 3.3.3 (libpq 18.0, 50 keywords), plus `servicefile`, which newer libpq versions
accept. The rule is in one place in `databases/postgresql_connector.py`: two frozensets,
`_DSN_SECRET_KEYS` (literal secrets) and `_DSN_READER_CREDENTIAL_KEYS` (settings that
choose or control a credential). Together they are the **reader-owned** parameters.

### Reader-owned: literal secrets (omitted on save, refused on load)

| Parameter | Why |
|---|---|
| `password` | the password (also the password of a URI, which psycopg returns as `password`) |
| `sslpassword` | the passphrase of the client key |
| `oauth_client_secret` | the OAuth client secret |
| `scram_client_key`, `scram_server_key` | SCRAM keys derived from a password; anyone with them can authenticate (new: today they are saved) |

### Reader-owned: credential sources and credential controls (omitted on save, refused on load; new)

| Parameter | Why |
|---|---|
| `passfile` | names the password file to read |
| `service` | names a service entry, which can set the user, password, client certificate and every other parameter |
| `servicefile` | names the service file to read (not known to this libpq: such a string already cannot be parsed and is refused; listed so a newer libpq is covered) |
| `sslcert`, `sslkey` | the client certificate and key: a credential |
| `sslcertmode` | whether the client certificate is sent |
| `krbsrvname` | which Kerberos service principal the reader's ticket is requested for |
| `gsslib` | which GSSAPI library supplies the reader's Kerberos credentials (Windows) |
| `gssdelegation` | whether the reader's Kerberos credentials are forwarded to the server |
| `oauth_issuer`, `oauth_client_id`, `oauth_scope` | which OAuth issuer, client and scope the reader's token is obtained from |
| `sslkeylogfile` | writes the session's TLS keys to a file: a saved value would make the reader's process write its session secrets where the saver chose |

### Connection settings (saved and used as today)

Where and how to connect, and how to check the server:

`host`, `hostaddr`, `port`, `dbname`, `user`, `options`, `application_name`,
`fallback_application_name`, `client_encoding`, `connect_timeout`, `keepalives`,
`keepalives_idle`, `keepalives_interval`, `keepalives_count`, `tcp_user_timeout`,
`target_session_attrs`, `load_balance_hosts`, `min_protocol_version`,
`max_protocol_version`, `replication`, `sslmode`, `sslnegotiation`, `sslcompression`,
`sslrootcert`, `sslcrl`, `sslcrldir`, `sslsni`, `ssl_min_protocol_version`,
`ssl_max_protocol_version`, `gssencmode`, `channel_binding`, `require_auth`, `requirepeer`.

Notes on the ones that touch authentication:

- `user` stays a connection setting. It names the role, not the proof; the reader's
  password file and service file match on it. A reader who must connect as another role
  binds their own source (`job.bind(sources=...)`) or their own database
  (`PipelineJob.load(path, database=...)`). See open question Q2.
- `sslrootcert`, `sslcrl`, `sslcrldir`, `sslmode`, `require_auth`, `channel_binding`,
  `gssencmode`, `requirepeer` decide how the server is checked and which methods are
  allowed. They choose no credential, so they stay.

### Unknown parameters

A keyword libpq does not know makes the string unparseable. `dsn_may_hold_secret` already
treats such a string as one that may hold a secret, and the save keeps it as given. That
does not change: on load it is refused (below).

## Save

`_dsn_for_save` omits every reader-owned parameter (both sets) when psycopg parses the
whole string, and keeps the rest; the result is rebuilt with `make_conninfo`, as today. A
string psycopg cannot parse (or holding a NUL) is saved as given, as today, and is refused
on load. This covers every place that applies the save policy today:
`PostgreSQLConnector.to_config`, `PostgreSQLConnector.config_for_resave` (a loaded job saved
again with its recorded settings) and `PostgreSQLTableSource.to_config` /
`config_for_resave`.

A live source or connector built in code with any of these parameters keeps working: the
check is only on save and load. The author's own string is the author's choice.

## Load: what is refused, and the error

`refuse_saved_credentials` checks the `dsn` of every PostgreSQL source and connector config
(as today, at any depth) against both sets.

1. **Every load mode** (change): a full file load, a full repository load and a read-only
   view all refuse a saved connection string with a reader-owned parameter. A file Orcapod
   saved never holds one, so such a string was written by hand or by an earlier version.
   Today a full file load does not check at all; a hand-written `password` in a file is
   used. See open question Q1.
2. **The error** is `SavedCredentialError` (exists, a `ValueError`), raised before anything
   connects. Its message names the parameters it found, sorted, and never a value, e.g.:
   `the saved PostgreSQL connection string sets 'passfile', 'sslkey', which choose the
   reader's credential; a saved job never does: remove them from the saved file and
   supply credentials from your own environment (PGPASSFILE, PGSERVICE, PGSSLCERT,
   PGSSLKEY, ...) or bind your own source`. A string that cannot be checked (unparseable,
   NUL) names no parameter: `the saved PostgreSQL connection string cannot be checked for
   credentials`. Neither message contains any part of the string.
3. **What the refusal does** stays what each mode does today with a source that cannot be
   rebuilt: in a read-only view the slot is listed as unavailable with its reason; in a
   full load the source is left unbound with a warning (type of the error only, never its
   text, ITL-1391) and the reader binds it with `job.bind(sources=...)`; a saved database
   or result database that is refused is left unresolved with the existing warning, and the
   reader passes `PipelineJob.load(path, database=...)`. The reason text for a view
   (`SAVED_CREDENTIAL_REASON`) gets one sentence about credential-source settings.

`dsn_may_hold_secret` keeps its name and its contract ("must not be used to connect on a
reader's behalf"), now over both sets. A second helper, `dsn_reader_owned_parameters(dsn)
-> tuple[str, ...]`, returns the sorted names for the error message (private, `_` prefix,
unless the coordinator prefers it public).

## How a reader supplies credentials

Nothing new: libpq reads a parameter from the connection string, else from its environment
variable, else from its default file. With the reader-owned parameters gone from the saved
string, the reader's own settings apply:

- environment variables: `PGPASSWORD`, `PGPASSFILE`, `PGSERVICE`, `PGSERVICEFILE`,
  `PGSSLCERT`, `PGSSLKEY`, `PGSSLCERTMODE`, `PGKRBSRVNAME`, `PGGSSLIB`, `PGGSSDELEGATION`;
- default files: `~/.pgpass` and `~/.pg_service.conf` (or the system service file);
- an explicit object: `job.bind(sources={slot: PostgreSQLTableSource(dsn=..., ...)})` or
  `PipelineJob.load(path, database=..., result_database=...)`, built with the reader's own
  connection string. No new argument.

One consequence to document: a job saved over `service=<name>` alone (the host, port and
database all from the service file) saves a string without them, and the reader must set
`PGSERVICE` (or their own service default) to connect. The source id is unaffected: it is
saved (`source_name`) and never recomputed from the connection on load.

## Existing saved jobs

Pre-0.4.0, no shim (CLAUDE.md, Backward compatibility). A job saved before this change
that holds a reader-owned parameter is refused on load as above; the error says what to
remove. Saving such a loaded job again (with the source rebound, or with its recorded
settings) writes the string without the parameters.

## Public API and saved job format

- **Saved job format: no change.** The `dsn` field and every other key stay; only which
  parameters the saved string holds changes. No format version bump. No hash, golden value,
  stored path or source id moves: the connection string enters no identity.
- **Public behaviour changes** (for the coordinator to bring to the developer):
  1. `to_config()` of a PostgreSQL connector or table source omits 15 more parameters.
  2. A full file load (not only a reader view) refuses a saved string with a reader-owned
     parameter, including a hand-written `password` (Q1).
  3. `dsn_may_hold_secret` (public name in `databases/postgresql_connector.py`, not
     re-exported from `orcapod.databases`) returns True for more strings.
- No new public function, argument or error class.

## Tests (failing first)

- Save: for each reader-owned parameter, keyword form and URI form, `to_config()` of the
  connector and of the table source, and `config_for_resave` of both, omit it and keep the
  connection settings; each connection setting is kept. Fake placeholders only
  (`passfile=/nonexistent/placeholder.pgpass`, `service=placeholder`), never a real path.
- Load: for each reader-owned parameter, a hand-edited saved job (source `dsn`, nested
  `cached` source, connector database, result database) is refused in a full file load,
  a full repository load and a read-only view, before anything connects (psycopg's connect
  patched to fail the test if called); the message names the parameter and contains no
  value.
- Two parameters at once: the message names both, sorted, in either order in the string.
- The existing tests that assert `passfile` is kept on save
  (`tests/test_databases/test_postgresql_connector.py`,
  `tests/test_pipeline/loaded_job/test_saved_credentials.py`) are changed to assert it is
  omitted.
- Docs: `docs/concepts/pipeline-job.md` (save and load sections) and the PostgreSQL part of
  `docs/concepts/sources.md` state the rule and the environment variables.

## Decisions (coordinator, 2026-12-09)

- Q1: yes, one rule in every load mode, full file loads included. Q2: yes, `user` stays a
  saved connection setting. An unparseable string is refused, naming nothing.
- The existing `SavedCredentialError` is reused, moved to `orcapod.errors` (no new class),
  exported and given an API reference entry.

## As implemented

- The check is `refuse_saved_dsn` in `databases/postgresql_connector.py`, applied by
  `PostgreSQLConnector.from_config` and `PostgreSQLTableSource.from_config`, so every
  path that rebuilds one from a saved config (a job load in any mode, a nested cached or
  derived source, an observer's or a dependency's database) refuses it.
  `refuse_saved_credentials` uses the same function for its early check in reader views.
- A connector database (`bindings.database` / `bindings.result_database` over a
  connector) is never rebuilt from a saved job (the loader must pass it), so there is no
  load path to test there; its save is tested.
- A view's unavailable reason for a `SavedCredentialError` is the error's own text
  (library-written, parameter names only).

## Open questions (answered above)

- **Q1. Refuse in a full file load too?** Recommended: yes, for both sets, so that one rule
  holds in every mode and a hand-edited file cannot choose the loader's credential. The
  alternative keeps today's split: credential sources refused only where literal secrets are
  refused (reader views and repository loads), and a full file load uses the saved string
  as it is. The brief's problem statement names the full load, so the spec takes the first.
- **Q2. `user`.** Kept as a connection setting (recommended): it names a role, and removing
  it would break every job whose reader relies on the saved role. Treating it as
  reader-owned would let a reader's `PGUSER` apply, at the cost of every reader setting it.
