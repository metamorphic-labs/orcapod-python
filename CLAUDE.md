# Claude Code instructions for orcapod-python

## Running commands

Always run Python commands via `uv run`, e.g.:

```
uv run pytest tests/
uv run python -c "..."
```

Never use `python`, `pytest`, or `python3` directly.

## Updating agent instructions

When adding or changing any instruction, update BOTH:
- `CLAUDE.md` (for Claude Code)
- `.zed/rules` (for Zed AI)

## Design issues log

`docs/dev/design_issues/` is the canonical log of known design problems, bugs, and code
quality issues: one file per entry (developer, November 11, 2026; ITL-968). There is no
`DESIGN_ISSUES.md` and no top-level `design_issues/` (moved in ITL-1169; `--check` refuses both);
never bring either back, and never put two entries in one file.

- An entry is the file `docs/dev/design_issues/<LINEAR-ISSUE-ID>-<ENTRY-ID>.md` (e.g.
  `docs/dev/design_issues/ITL-955-GB1.md`). Its first line is the `## <area heading>` it belongs
  under, then a blank line, `### <ENTRY-ID> — <title>`, the `**Status:**` (`open`,
  `in progress` or `resolved`), `**Severity:**` and `**Issue:**` lines, a blank line and the
  body.
- Read the log with `uv run python scripts/design_issues.py` (index by area; `--status open`
  filters; `--full` prints every entry). Find one entry by id: `ls docs/dev/design_issues/*-GB1.md`.
- Check the files with `uv run python scripts/design_issues.py --check`
  (`tests/test_design_issues.py` runs it in CI).
- `docs/dev/design_issues/README.md` is the full statement of the convention, with the severity
  guide.

When fixing a bug or addressing a design problem:
1. Check `docs/dev/design_issues/` first — if a matching entry exists, edit its file: update its
   status to `in progress` while working and `resolved` once done, adding a brief **Fix:**
   note.
2. If no matching entry exists, ask the user whether it should be added before proceeding.
   If yes, add it as a new file (status `open` or `in progress` as appropriate).

When discovering a new issue that won't be fixed immediately, ask the user whether it should be
logged in `docs/dev/design_issues/` before adding it.

## Development documents

Documents written during development are kept in the repository, under `docs/dev/`
(developer, November 16, 2026; ITL-1169):

- Specs go in `docs/dev/specs/`, plans in `docs/dev/plans/`, and the scripts and evidence
  they cite in `docs/dev/scripts/` (or beside the spec, under `docs/dev/specs/<topic>/`).
- Never put them in the published documentation (`docs/` outside `docs/dev/`) or at the top
  level of the repository. There is no top-level `superpowers/`; `scripts/design_issues.py
  --check` refuses one.
- `docs/dev/` is developer material: the site build never publishes it (`EXCLUDED` in
  `scripts/docs_site_content.py`), and the documentation sample test does not run it.

## Backward compatibility

This is a greenfield project pre-v0.1.0. Do **not** add backward-compatibility shims,
re-exports, aliases, or deprecation wrappers when making design or implementation changes.
Just change the code and update all references directly.

The keyed backend is `SpiralDBKeyedConnector` (`databases/spiraldb_keyed/`). A saved
job uses `connector_type: spiraldb_keyed`. Loading the retired `spiraldb` connector
type raises an error naming `spiraldb_keyed`. The source kind stays `spiraldb_table`.

## No `sys.modules` hacks

Never manipulate `sys.modules` directly (e.g. `sys.modules.setdefault`). If a subpackage
import path doesn't work, create a proper re-export package with an `__init__.py` instead.

## No message-only parameters

Never pass a value into a function only so that the function can put it in an error or log
message (developer, November 11, 2026). If the function does not use the value to do its job,
it must not receive it: the function raises what it knows, and the caller, which has the
context, catches and wraps or annotates the error (path, row, column, node label). A helper
whose job is to report or record (log a suppressed failure, attach a note) legitimately takes
the label and context it records.

## Docstrings

Use [Google style](https://google.github.io/styleguide/pyguide.html#38-comments-and-docstrings)
Python docstrings everywhere.

**Never mix in ReST markup.** Do not use `:meth:`, `:class:`, `:exc:`, `:attr:`,
`:func:`, or any other ReST cross-reference roles. Use plain ``backtick`` notation
to refer to names (e.g. ``PollingSource``, ``iter_data``, ``CursorInvalidatedError``).

## Documentation samples

`docs/` outside `docs/dev/` holds library documentation only. `docs/dev/` (the design issues
log, the design specification, specs, plans and their scripts) is developer material, kept out
of the published site (`EXCLUDED` in `scripts/docs_site_content.py`) and out of the sample test.

Every fenced `python` block in `README.md`, `docs/index.md`, `docs/getting-started.md`,
`docs/troubleshooting.md`, `docs/concepts/`, `docs/reference/` and `docs/tutorial/` is executed
by `tests/test_docs/test_doc_samples.py`. When writing docs:

- Blocks on one page share a namespace and run top to bottom.
- Every line a block prints must appear as a `# ...` comment in that block; `...` inside the
  comment is a wildcard for hashes and other run-dependent values.
- Put `<!-- docs-test: skip -->` on the line above a fence only when the sample needs
  infrastructure the test run lacks (e.g. a Postgres server) — never to hide a wrong sample.
- If a sample fails because the library changed, fix the page to match the code.
- Tutorial pages (`docs/tutorial/`) all use one synthetic dataset, written by
  `docs/tutorial/workshop_data.py` (standard library only, deterministic; tested by
  `tests/test_docs/test_workshop_data.py`). Each page starts with
  `from workshop_data import make_dataset`; the harness puts `docs/tutorial` on `PYTHONPATH`.
  Do not add a second dataset or a dependency to the generator.
- Output that the library does not guarantee to be ordered must not be shown as if it were:
  print `sorted(job.nodes)`, and sort rows read back from a database before showing them.

## Documentation site

The documentation is published as an Astro Starlight site, built from `docs/` (developer,
November 16, 2026, ITL-1170; `site/README.md` has the commands). mkdocs is gone.

- `docs/` is the only source. `scripts/docs_site_content.py` writes the site's pages
  (`site/src/content/docs/`, `site/public/`, both ignored by git) on every build: never
  edit or commit them, and never copy page text into `site/`.
- Write pages as before: a `# <title>` first line, mkdocs-style admonitions (`!!! note "Title"`,
  `??? success "Solution"`) and relative `.md` links; the script converts them. A link to a
  missing or unpublished page or file fails the build, and the site build validates every
  link and anchor.
- What is published is decided in `scripts/docs_site_content.py` (`PUBLISHED_FILES`,
  `PUBLISHED_FOLDERS`, `EXCLUDED`). A new top-level entry under `docs/` fails the build until
  it is added to one of them; `docs/dev/` is never published.
- The API reference is generated from the source by `scripts/docs_site_api.py` (griffe).
  `docs/api/*.md` are its input: an introduction and one `::: <object path>` line per object;
  never write a signature or a docstring there. A docstring griffe warns about (an `Args:`
  entry the signature does not have) fails the build.
- Build locally with `cd site && pnpm install && pnpm build`; CI builds the site on every pull
  request (`.github/workflows/docs-site.yml`) and `tests/test_docs/test_site_content.py` runs
  the content build without Node.
- The same workflow publishes the site to GitHub Pages
  (`https://metamorphic-labs.github.io/orcapod-python/`; developer, November 17, 2026): its
  `deploy` job runs on a push to `main` and on a manual run from `main` (Actions >
  Documentation site > Run workflow), in this repository only, never on a pull request, and
  only a run that deploys uploads the built site. It needs Settings > Pages > Source =
  GitHub Actions; it deploys in the `github-pages` environment. Every page shows a banner
  saying the site documents the development version (`site/src/routeData.ts`); it never
  names the current release, and links to PyPI and the changelog instead. An agent never
  runs the deploy by hand or changes a Pages setting or the `github-pages` environment.
- The site's address is never hard-coded: `DOCS_SITE_URL` (origin) and `DOCS_SITE_BASE`
  (base path) come from the environment, in CI from the repository variables of the same
  names, with the address above when unset or empty; `site_settings` in
  `scripts/docs_site_content.py` is the one place that reads and checks them. A custom
  domain is set in both places the developer controls: the variables
  (`DOCS_SITE_URL=https://<domain>`, `DOCS_SITE_BASE=/`) and Settings > Pages > Custom
  domain. An agent never creates or changes those variables.

## Linear issue tracking

All work must be linked to a Linear issue. Before starting any feature, bug fix, or
refactor:

1. **Check for an existing issue** — search Linear for a corresponding issue.
2. **If none exists** — ask the developer whether to create one. Do not proceed without
   either a linked issue or explicit approval to skip.
3. **When starting work on an issue** — update its Linear status to **In Progress**.
4. **When a new issue is discovered** during development (bug, design problem, deferred
   work), create a corresponding Linear issue using the template below.

When creating Linear issues, always use this template for the description:

```
## Overview
What is this project about? Describe the problem space and the high-level approach.

## Goals & Success Criteria
* Specific, measurable outcomes.

## Scope & Boundaries
(Optional — remove if not needed.)
In scope:
* ...
Out of scope:
* ...

## Dependencies & Risks
(Optional — remove if none.)
* ...

## Resources & References
(Optional — remove if none.)
* ...

## Milestones
(Optional — only for projects longer than ~4 weeks. Remove for shorter projects.)
* ...
```

Remove any optional sections that don't apply rather than leaving them empty.

### Branches and PRs

When working on a feature, create and checkout a git branch using the `gitBranchName`
returned by the primary Linear issue (e.g. `eywalker/plt-911-add-documentation-for-orcapod-python`).

**Feature branch PRs always target `main`.** Create a feature branch from `main` and open PRs against `main`.

If a feature branch / PR corresponds to multiple Linear issues, list all of them in the
PR description body so that Linear's GitHub integration auto-tracks the PR against each
issue. Use the format `Fixes PLT-123` or `Closes PLT-123` (GitHub magic words) for issues
that the PR fully resolves, and simply mention `PLT-456` for issues that are related but
not fully resolved by the PR.

## Responding to PR reviews

When asked to respond to PR reviewer comments:

1. **Read all comments carefully** — fetch every review comment on the PR before forming any opinion.
2. **Evaluate each comment** — decide whether to accept, partially accept, or decline, and why.
3. **Present a revision plan** — show the full plan (table: comment summary, verdict, proposed action)
   and **wait for user approval before touching any code or posting any replies**.
4. **Fix, then reply** — once approved, make all fixes in a single commit, then post replies to each
   reviewer comment explaining what was done (or why it was declined).

Never implement changes or reply to reviewers before the plan has been approved.

## Coordinating issue-specific agents with Orca

When the developer asks you to coordinate, supervise, or dispatch issue work across agents,
follow `AGENT_COORDINATION.md` at the project root. In short:

- The coordinator owns scope, task specs, and reporting. It never edits issue code and never
  substitutes generic subagents for Orca workers.
- Each Linear issue gets its own Orca worktree (from `origin/main`, on the issue's exact
  `gitBranchName`) and one dedicated worker, started with `orca orchestration worker-start`.
- Workers route every question through the orchestration `ask` command. Wherever this file
  says to ask the user or wait for approval, a dispatched worker asks its coordinator.
- Workers push and open PRs against `main`. No agent merges a PR, cuts a release, or marks
  an issue Done.
- The coordinator approves obvious plans and specs itself and raises only critical decisions
  (public API, hash or stored-schema changes, new dependencies, scope growth, release) to
  the developer.
- Every wave opens with a discussion of its key decision points, and the developer selects
  what is dispatched. Issues the developer did not file are suggestions to triage, not
  decisions.
- A PR reaches the developer only after its CodeRabbit rounds are addressed and CI is green
  (the runbook's PR readiness pipeline). Every GitHub comment, reply, and review an agent
  posts ends with the agent signature the runbook gives.

Load the version-matched guides (`orca skills get orca-cli`, `orca skills get orchestration`)
before running Orca commands.

## Git commits

Always use [Conventional Commits](https://www.conventionalcommits.org/) style:

```
<type>(<optional scope>): <short description>
```

Common types: `feat`, `fix`, `refactor`, `test`, `docs`, `chore`, `perf`, `ci`.

Examples:
- `feat(schema): add optional_fields to Schema`
- `fix(data_function): reject variadic parameters at construction`
- `test(function_pod): add schema validation tests`
- `refactor(schema_utils): use Schema.optional_fields directly`

## Changelog

A pull request never edits `CHANGELOG.md` (developer, November 11, 2026; ITL-961). It adds
exactly one file, `changelog.d/<ISSUE-ID>.md` (e.g. `changelog.d/ITL-955.md`; a PR that
resolves several issues uses its primary issue's id).

- The file holds only the text that would have gone under the release heading in
  `CHANGELOG.md`: the same category headings `CHANGELOG.md` uses
  (`### Breaking changes and migration`, `### Added`, `### Changed`, `### Fixed`,
  `### Known limitations`), each followed by its text: bullet lines, or `####` sub-headings
  with paragraphs, as `CHANGELOG.md` itself has. No version heading, no date, no other
  `#`, `##` or `###` heading, and no empty category.
- If your branch already edits `CHANGELOG.md`, restore `CHANGELOG.md` to its state on the
  branch's base and move that text, unchanged, into the fragment.
- Check a fragment with `uv run python scripts/assemble_changelog.py --check`
  (`tests/test_changelog_fragments.py` runs it in CI).
- Only the release PR changes `CHANGELOG.md`: it folds the fragments in with
  `uv run python scripts/assemble_changelog.py --version X.Y.Z`, which also deletes them
  (see `RELEASING.md`). Entries already in `CHANGELOG.md` on `main` stay there.
- `changelog.d/README.md` is the full statement of the convention.

## Releasing and the public repository

Developer decisions, November 16, 2026 (ITL-1193); the full procedure is `RELEASING.md`.

- `metamorphic-labs/orcapod-python` is the one repository: development, review, CI and
  releases. The developer cuts a release by running the Release workflow there, from `main`.
  `nauticalab/orcapod-python` cut the releases up to 0.3.0 and is being retired (made
  private): never push to it, add a remote for it, or point a link at it as the project's home.
- The repository is public. Nothing private goes into a commit, branch name, pull request,
  issue, review or comment: no internal hostname, address or path, no content of another
  private repository, no credential or secret value, no Linear text that is not about this
  repository, and nothing about the full EDI dataset (its location, storage, projects or
  tables).
- Linear's linkback comments stay enabled (developer, November 16, 2026): every PR that links a
  Linear issue gets a comment holding that issue's text, in public. So nothing about the full
  EDI dataset or internal infrastructure is written into a Linear issue that an Orcapod PR
  links; put such material in an issue no PR links.
- An agent never runs the Release workflow, creates or pushes a tag, or touches a setting,
  secret, environment, ruleset or the visibility of the repository. The `v0.2.0` tag stays as
  it is.
- The Linear, Codecov and SpiralDB jobs run only when
  `github.repository == 'metamorphic-labs/orcapod-python'`, so a fork's push run skips them
  (Codecov uploads by GitHub OIDC, with no stored token; `RELEASING.md`, *Coverage uploads*);
  `lint.yml` runs on every repository (ITL-1181). Every workflow sets a read-only token
  (`permissions: contents: read`); a job that needs more grants it to itself.

## Lint, format and type checks

Every pull request must pass these lint, formatting and type checks:

```
uv run --with ruff ruff check .
uv run --with ruff ruff format --check .
uv run --with basedpyright basedpyright
```

What runs where (developer, November 16, 2026; ITL-1181):

- The metamorphic-labs required CI (organization ruleset `python-required-ci`, a shared
  workflow this repository cannot change) runs these checks and the full pytest suite on every pull request: pytest on
  Python 3.11, 3.12 and 3.13, the others on 3.11. It applies only while the repository is
  private (ITL-1193).
- `lint.yml` (job `Ruff and basedpyright`) runs the first three on every pull request and
  push to `main`. PR and merge-queue test runs use Python 3.13. The main pytest job
  runs `uv run pytest --test-profile=quick -m "not postgres" tests/` with coverage.
  Locked goldens and hash-label checks run whole in a separate job. The specification,
  PostgreSQL and fresh dependency-range hashing jobs also run whole on PRs.
- Pushes to `main` run the full main, specification and PostgreSQL suites on Python
  3.11, 3.12 and 3.13. They also run both dependency-range hashing jobs and the live
  integration where configured. The release gate requires a successful push or manual
  dispatch run of each of these three suites at the exact release SHA, with successful
  jobs on Python 3.11, 3.12 and 3.13 in each run's latest attempt. The summary links the
  qualifying runs. Release always reruns the main suite for other branches and reruns
  it on `main` only when `rerun_tests` is enabled.
- Plain `uv run pytest tests/` and explicit file or node selection retain full behavior.
- Each test job names its suite, so no two checks share a name (ITL-1212): `Tests (3.x)`
  (`run-tests.yml`), `Specification tests (3.x)` (`run-specification-tests.yml`, `test-specification/`)
  and `PostgreSQL tests (3.x)` (`run-postgres-tests.yml`). A new test job gets its own
  `name:` with the suite and the Python version; the job id `test` stays.
- In CI the tests run in parallel, one worker per logical CPU (pytest-xdist, `-n logical`;
  `-n auto` counts physical cores, one on a GitHub runner). One place turns it on,
  `tests/conftest.py`, when `CI` is `true` and no `-n` is given; `-n 0` keeps a run serial
  (the PostgreSQL and SpiralDB integration jobs). In `run-tests.yml`, line coverage uses
  `COVERAGE_CORE=sysmon` on Python 3.12 and later and CTracer on Python 3.11.
- Locally the tests run serially. `uv run pytest -n 4 tests/` runs them on four workers;
  each worker holds its own copy of the suite's memory, so do it only on a machine with
  cores and memory to spare, never beside another heavy process.

- New and changed code must be ruff-clean and ruff-formatted, and must add no
  basedpyright errors. Warnings are reported but do not fail the check
  (`failOnWarnings = false`); still do not add them needlessly. Run
  `uv run ruff format .` and `uv run ruff check .` before committing;
  `uv run pre-commit install` once per clone runs both on every commit.
- Check types with `uv run --with basedpyright basedpyright` and read its **exit code**:
  non-zero means a new error and fails CI.
- The tool versions are the ones in `uv.lock`: `--with ruff` and `--with basedpyright` are
  satisfied by the locked dev dependencies, so a version bump in `uv.lock` can change what
  CI reports.
- Existing type errors and warnings are recorded in `.basedpyright/baseline.json`, a debt
  list to pay down. Never regenerate the baseline (`basedpyright --writebaseline`) to
  hide a new error; regenerate it only to **remove** entries you fixed. Fix the
  new diagnostic, or, when it is a genuine false positive, suppress that one line with a
  targeted `# pyright: ignore[<rule>]` and a reason.
- Do not lower the basedpyright strictness mode, and do not add repo-wide or per-directory
  ruff ignores or excludes to make a check pass. A targeted `# noqa: <rule>` on one line
  needs a reason.
- Orcapod depends on neither Graphviz nor matplotlib, and CI installs no system package
  (developer, November 17, 2026; ITL-1216): a pipeline draws itself with `diagram()`. Never
  add either back; `tests/test_packaging.py` imports Orcapod and draws a diagram with both
  blocked.
- A security advisory that a CI check accepts (`allow-ghsas` of the dependency review) is
  listed in `docs/dev/security-exceptions.md`, the one list of exceptions: one is added only
  with the developer's approval and a Linear issue with a due date, and the list is
  reviewed at every release.

## Logical type identifiers

A logical type's identifier is its Arrow extension name plus its Arrow extension metadata
(developer, November 11, 2026, ITL-935/ITL-938); see `docs/concepts/logical-type-identifiers.md`.

- Each non-container logical type declares value_hash in its extension metadata. Use
  the algorithm's label constant or stored for a type hashed as stored. Native
  containers embed the innermost element's declaration and carry no key of their own.
- The identifier is declared in one place, the extension type returned by
  `get_arrow_extension_type()`, and read through `logical_types/identifier.py`
  (`logical_type_identifier`, `LogicalTypeIdentifier.text`). Never put a logical type's bare
  name into a hash input: use the identifier text. Exception (developer, November 12, 2026):
  the leading type text inside a library value hash (`numpy.ndarray`, `torch.Tensor`, pandas,
  polars) is the extension name alone, because the metadata holds the ignore list, which must
  not enter the value's preimage; the full identifier (name plus metadata) still enters every
  type, schema and cell hash.
- Change a type's identifier when, and only when, an existing value would be stored or hashed
  differently. It is not a package version. Built-in types use `version_metadata(N, value_hash)`
  (`{"value_hash":"stored","version":N}`); a new built-in type must write one, never empty metadata.
- A changed identifier is a schema change: it moves stored paths and golden values of that
  type. Treat it like any other hash change (developer approval, migration assessment). There
  is no exemption for a logical type's own change (developer, November 15, 2026, ITL-946): if
  a golden value it moves has shipped in a release, it needs a new data context version.
- The native containers `list[T]` / `set[T]` of a logical type (`ListLogicalType`) have no
  version of their own, by design: never add a `"version"` key to their metadata. Their
  identifier is the container kind plus the element's identifier; the type hash treats them
  like any generic alias (origin and arguments). A change to how they are stored or hashed is
  a data context (global hash version) change, not a logical type change.
- `set[T]` of a primitive is a native container too (developer, November 14, 2026, ITL-611):
  `ListLogicalType` over an `ArrowElement`, extension name `set[<large Arrow type text>]`
  (`set[int64]`), metadata `{"category": "set", "element_kind": "arrow"}` (developer,
  November 15, 2026: the name holds the element as it is and is the registry key; the
  metadata never repeats it), elements in the canonical set order (`sort_set_elements`). A
  reader takes the element from the storage (`large_list<int64>`) and refuses
  (`LogicalTypeIdentifierError`) a storage that is not a list of the element the name names.
  It reads as `set[<Python type of the element Arrow type>]` (`set[int8]` and `set[int64]`
  both as `set[int]`, as for lists), so it is
  registered by identifier only, never bound to a Python type (`binds_python_type`), and
  `set[T]` maps to Arrow through `T`. `list[T]` of a primitive stays a plain
  `large_list`: never wrap it. A native container, like any logical type, inside a dict key
  or value or a tuple field is refused at definition (Arrow has no extension type in a struct
  field; developer, November 15, 2026, ITL-1150): one guard, `nested_storage.require_storable_in_struct_field`,
  never a silent strip to storage. A container's elements
  are value-hashed only when its innermost element is a logical type. A saved schema rebuilds
  an unregistered native container from its identifier (`serialization.parse_arrow_type_string`).
  `frozenset[T]` is refused (ITL-1140).
- On read, stored metadata must be one of the type's `readable_extension_metadata()`;
  otherwise raise `LogicalTypeIdentifierError`. Never wrap a stored column by name alone and
  never fall back to the storage type. List an older value in `also_reads` only when the
  current code decodes that layout.

## Library value types: storage, strict hash, ignore list

Developer, November 12, 2026 (ITL-981); see `docs/concepts/arrays.md` and
`docs/reference/hashing.md` section 8.

- The type passes its algorithm's label constant to ignore_metadata, which writes
  value_hash beside ignore and version.
- Storage and hashing are decided separately. A value of a library type (`numpy.ndarray`,
  later tensors and data frames) is stored with the library's own serialization and reads
  back as given. Its hash is defined by Orcapod on the content: never hash the stored bytes.
- The hash is strict by default: every property of a value that storage keeps is part of
  its identity. A property storage does not restore never counts and has no option name,
  because `hash(read(write(v)))` must equal `hash(v)`.
- The float rule (section "Float rule in hashing") does not apply to library values:
  `-0.0` and NaN payloads stay part of a library value's hash.
- What the hash may ignore is a closed set of property names per type (`OPTIONS`). The names
  a data context ignores are declared once, in `hash_ignore` of
  `contexts/logical_types.json`, and referred to as `hash_ignore:<extension name>` by the
  logical type entry and the value handler entry.
- The list is in the extension metadata, `{"ignore":[...],"value_hash":"<label>","version":N}` (sorted names,
  sorted keys, `ignore` always present), written only by `ignore_list.ignore_metadata`. Two
  lists are two logical types. Never put the list into a hash preimage: an ignored property's
  field is always written, with its canonical value.
- Build such a type from `logical_types/ignore_list.py` (`IgnoreListLogicalType`,
  `IgnoreListHandler`). A bare value is hashed with the handler's configured list; a cell
  with the list of its own column (`SemanticHashingVisitor` calls `hash_ignoring`). A data
  context reads only columns stored under its own list; anything else raises
  `LogicalTypeIdentifierError`.
- Extension names of library value types are lower case `orcapod.<library>.<type>`
  (`orcapod.numpy.ndarray`). The leading type text of a value hash is the extension name.
- `numpy.ndarray`: one `.npy` file per cell (`numpy.lib.format`, format 3.0,
  `allow_pickle=False` on write and read; never raise `max_header_size`). Options:
  `memory_order`, `byte_order`, `struct_layout`. No operator orders stored arrays (ITL-1281).
- Library value types are provisional until the library value type audit, after 0.4.0rc1
  (developer, November 13, 2026, ITL-1068; moved past 0.4.0rc1 on November 17, 2026): their
  extension names are listed in `provisional` of `contexts/logical_types.json`, and using
  one issues `ProvisionalHashWarning` once per type
  per process. A new library value type must be added to that list. Its golden entries live in the
  provisional golden files (ITL-1324), and so do those of a user class with a field of such a
  type, whose identity embeds the type's identifier. The list never enters a
  hash, identifier or stored path.

## User classes: exact and structural

A class a user defines is one of two kinds (developer, November 12, 2026, ITL-972; see
`docs/concepts/your-own-data-types.md`).

- The user class metadata writer declares value_hash as stored at the top level,
  beside category and the identity record.
- An ordinary `@dataclass` or a pydantic model is an **exact** class: named by module path
  and qualified name, and one type only with itself. Never make two different exact classes
  equivalent (no declared names, no equivalence by description). Python subclassing still
  applies at a pod input: a subclass column is accepted at a base-class parameter, and the
  subclass keeps its own identity and fields.
- A class made with `orcapod.dataclass` is **structural**: identified by its name (default
  the class name) and its fields in declared order. Two structural classes with equal
  identity records are compatible in the schema check and their instances compare equal.
  Equality and hashing of a structural class cover exactly its stored fields; never let a
  per-field `compare=` or `hash=` choice through, because a class rebuilt from metadata
  cannot know it. Pydantic has no structural kind (ITL-973).
- **No automatic conversion.** Orcapod checks compatibility and passes a value as it is. A
  function annotated with a structural class may receive another class of the same
  identity; a structural class promises its fields, not its methods. `from_instance` is the
  only conversion, and Orcapod never calls it.
- A declared class stores its own instances and subclasses (`UserClassLogicalType.accepts_instance`);
  only the declared class fields enter storage. Unrelated look-alike classes are refused.
- For 0.4.0, build a refusing Python-to-Arrow converter for native `set[T]` storage
  when the element is a struct-stored user class (developer decision D47, ITL-922).
  Use the converter's normal resolution and caching, including deferred types.
  A logical type selected for the whole set owns its storage.
  The refusal surfaces on a Python value write. Declarations and Arrow reads use
  their existing paths. Direct writers to `list[T]`. ITL-1691 tracks canonical ordering.
- The identity record (`logical_types/user_class_identity.py`) is `{kind, name, fields}`
  with JSON type tokens. The Arrow extension name is `name@<SHA-256 of the record>` and the
  record is part of the extension metadata; together they are the logical type identifier. A nested
  class embeds its whole record and a logical-type field the whole identifier text, so a
  structural class can be rebuilt from metadata alone. A change to the record or token
  format moves every user-class identifier: treat it as a hash change.
- Arrow-backed data carries the identifier, not a class object: the registry binds an
  identifier to the newest class object with that identity, and data is read as that class.

## Float rule in hashing

Developer, November 19, 2026 (ITL-1179, ITL-1251); see `docs/reference/hashing.md` section 9.
Orcapod hashes with starfix 0.6.0 or newer, with `normalize_negative_zero` and
`normalize_nan` explicitly on (starfix's own default is off, and the options are not in the
digest), for the Arrow tables Orcapod itself builds only: streams, rows, tag and data
datagrams, preimages, the tables behind default source ids (`StarfixArrowHasher.hash_table`,
`arrow_v1`). There `-0.0` hashes as `0.0` and every NaN as the ordinary NaN, as Polars
matching treats them. Out of scope, strict (every bit counts): library values (numpy, torch,
pandas, Polars, a pyarrow `Table` or `RecordBatch` given as a value: `arrow_strict_v1`) and
the semantic hasher's Python floats. Stored values are never rewritten. Every starfix call
goes through `hashing/starfix_digest.py`, which passes both options on every call;
`tests/test_hashing/test_starfix_calls.py` fails on a call that bypasses it or takes the
wrong options. A table Orcapod builds enters an identity structure as `OrcapodTable`, never
as a bare `pa.Table` (which the semantic hasher hashes as a value).

## Golden hash values

Frozen hash values must stay identical across releases (developer, November 10, 2026).
Provisional features and their downstream hashes are outside the freeze as described below.
Orcapod pins the hashes it stores or embeds in names in the golden folder of the current data context,
`tests/test_hashing/golden/data/<folder>/<group>-NN.json`, and checked by
`tests/test_hashing/golden/test_golden_hashes.py`. The mechanism is
`docs/reference/golden-hashes.md` (developer, November 15, 2026, ITL-946).

- A failing golden entry means a hash moved. Treat it as a bug in the change, not a stale
  file. Never edit or regenerate a golden file to make a test pass.
- Data context v1 is open until the 0.4.0 release (developer, November 17, 2026, ITL-1255).
  0.3.0 was withdrawn on 2026-11-17, before anyone used it: its release revision is out of the
  golden history, and the pins it shipped are kept under `withdrawn` in
  `released_manifests.json`, with the date and the reason, so no v1 file is released today.
  Until 0.4.0, a change to any v1 golden value needs the developer's approval of the exact
  list of entries that move, each explained; it is made with `--remove <entry>`, then the
  generator writes the new value. `--release 0.4.0` freezes v1. A pre-release freezes
  nothing (developer, November 21, 2026, ITL-1329): `0.4.0rc1` carries the hashes intended
  to be final, the release gate (`scripts/check_golden_tags.py`, `release_version` is the
  one rule) requires that no release record at HEAD names a pre-release (`releases` and
  `withdrawn` keys of every context, the manifest's `released_in`, golden history,
  snapshot `released_in`; a record it cannot classify fails closed, in every run), the tag
  check gives a pre-release tag no protecting power, and `--release` (golden and `data_function_types.py`) refuses it. Between a
  candidate and the final release a golden value changes only for a blocking reason, with
  the developer's approval of the exact list, then a new candidate; data stored with a
  candidate is not guaranteed valid under the final release. A version withdrawn in any
  data context is never released again.
- Provisional operators are outside the freeze (developer, November 18, 2026, ITL-1266):
  a provisional operator's behaviour and arguments may change in a later version, not only
  its identity and hashes.
  `orcapod.operators.PROVISIONAL_OPERATORS` (`core/operators/provisional.py`) is the one
  list (name to the issue deciding its identity), and each listed class sets
  `PROVISIONAL = True` (a test checks they agree, and that every exported operator is either
  provisional or frozen). The list (developer, November 19, 2026, ITL-1279: "anything whose
  identity choice isn't obvious and feels solid should be put into provisional first"):
  `PolarsFilter`, `GroupBy`, `TagBy`, `AddTags`, `MergeJoin`, `MapTags`, `MapColumns`,
  `Pick`, `Index`, `Batch`, and `Rejoin` (ITL-1336). Frozen: `Join`, `SemiJoin`, `MapData`, the Select/Drop column
  operators, `DropNulls`. An operator joins the group only while no release has frozen its
  values, and leaves it when its identity is decided (before or at a release), never the other
  way after a release. Building one (directly, through a stream method, or by loading a saved
  job) issues `ProvisionalHashWarning` once per operator per process. A golden case that depends on one
  declares it (`@case(..., provisional=("PolarsFilter",))`; `compute_group_kinds` refuses a
  case that builds, hashes or applies an undeclared one, also one built before the case);
  its entries live in
  `data/<folder>/provisional/<group>.json`, listed in `golden.provisional` of the manifest,
  outside the history, so no release freezes them. They are checked like every other value
  and change only with the developer's approval of the exact list, without a new data
  context. `generate_golden_hashes.py --relocate` moves entries, values unchanged, between
  frozen and provisional files; an operator leaving the group has its entries relocated into
  a frozen file before the release step. Never put a value that depends on a provisional
  operator in a frozen file. The provisional library value types are outside the freeze the
  same way (ITL-1324): a case declares one by extension name
  (`provisional=("orcapod.numpy.ndarray",)`), and each use of one is noted for the refusal.
  The refusal sees a direct use only: a user class with a field of such a type embeds its
  identifier in an identity built once and cached, so golden items are split by
  `cases.provisional_types_of` (checked against every fixture class's identity record).
- `SideEffectPod` and its decorators (`@side_effect_pod`, `@sink_pod`, `@tap_pod`) are
  provisional as a whole in 0.4.0 (developer, November 28, 2026, ITL-555). The pod's
  identity, firing rule, `tdb` log layout and all hashes downstream are outside the freeze.
  `core/provisional_pods.py` lists provisional pod kinds by issue. Building the pod or restoring
  its node from a saved job or blueprint uses the shared `warn_provisional_use` helper.
  Golden cases that do either declare `provisional=("SideEffectPod",)`.
  A function pod configured with a context argument is also provisional in 0.4.0 (ITL-947):
  its identity, firing rule, stored tables, and downstream hashes are outside the freeze.
  Golden cases declare `provisional=("FunctionPod with a context argument",)`.
  Ordinary function pods retain their 0.4.0 freeze.
- SpiralDB entry references are provisional as a whole in 0.4.0 (ITL-2031). The
  `SpiralDBEntry` API and behavior may change in a later release, including its fields,
  `read()`, `scan()`, `prefetch`, the trusted-service rule, the two entry errors, and the
  cache and its limits. The `orcapod.spiraldb.entry` value hash and stored identity are
  outside the freeze under the existing provisional library value type rules.
- `PipelineJob.load(read_only=True)` is provisional (ITL-1966). It uses
  `utils/provisional.warn_provisional_use` with `record_identity=False`; the load
  interface introduces no hash recipe. The view lists every saved label, opens
  sources by their saved slot names under the reader's access, and exposes saved
  function results by node label. It bypasses source caches and refuses execution.
  File-based views can also expose stored operator results.
- Provisional sources are outside the freeze too (developer, November 21, 2026, ITL-1314:
  "make polling source provisional"; ITL-1331: "Let's also make DerivedSource as
  provisional?", both forms): `orcapod.sources.PROVISIONAL_SOURCES`
  (`core/sources/provisional.py`) is the one list (today `PollingSource`, its identity
  decided by ITL-1316, `DerivedSource`, plain and `tags_as_data`, by ITL-1317, and
  `Constant`, by ITL-2213), each
  listed class sets `PROVISIONAL = True` (declared on `RootSource`, which warns when one is
  constructed, also through `node.stored_source()`, `from_config` and a loaded job), and building
  one issues `ProvisionalHashWarning` once per source kind per process. Everything downstream
  of a provisional source is provisional. The warning and the use record are one helper,
  `utils/provisional.warn_provisional_use` (operators use it too); a source notes its use
  again where its identity is read (`source_id`, `content_hash`, `pipeline_hash`, the
  identity structures; a `DerivedSource` also on every read or `head` of rows, and in
  `from_config`, so a loaded job over a job node it cannot rebuild warns too), as an
  operator does where its identity is read or it is applied (one helper pair,
  `provisional_class_name` and `note_provisional_use`). A `ProvisionalHashWarning` turned
  into an error propagates from a load: no reconstruction catch swallows a `Warning`.
  A golden case declares a `DerivedSource` as it does an operator
  (`provisional=("DerivedSource",)`; `cases.DECLARABLE_PROVISIONAL_SOURCES`), and its
  entries live in the provisional files; a case that builds a `PollingSource` is refused,
  declared or not (its pins were removed, ITL-1314). The guard sees a provisional object
  built or read inside a case, not one behind a hash cached before it, so golden cases
  build their pipeline objects inside the case (`test_cases_hold_no_prebuilt_pipeline_objects`).
  The mark never enters a hash, an identifier, a config or a stored path.
- The unit of immutability is the golden file. The manifest's `golden.history`
  (`src/orcapod/contexts/data/<version>.json`) lists every file with the sha256 of its bytes;
  a release appends a revision with `added: {}`, pinned in
  `src/orcapod/contexts/released_manifests.json`. A file listed by a released revision never
  changes and is never removed or renamed.
- Adding golden values is allowed in any release:
  `uv run python tests/test_hashing/golden/generate_golden_hashes.py` writes only entries no
  file pins yet (into a new `<group>-NN.json` once the group's newest file is released) and
  records them in the open revision. Check the diff adds and changes no value. `--check`
  reports drift without writing.
- Any change to a released golden value needs a new data context version, with no exemption
  (also not a logical type's own identifier change). A new data context version ships only in
  a minor release (before 1.0) or a major one, never in a patch. When it starts, the old
  context's golden files and code move to `orcapod-sanctuary`; this repository carries only
  the current context's golden folder.
- Before a release, a value no release lists changes only with the developer's approval and
  a migration assessment: `generate_golden_hashes.py --remove <entry>` (refuses an entry a
  release lists), then the generator writes the new value.
- The release pull request runs `generate_golden_hashes.py --release X.Y.Z`. CI checks HEAD
  against every release tag (`scripts/check_golden_tags.py`); the tag of a withdrawn release
  is checked against its `withdrawn` record instead, so the check passes whether or not that
  tag still exists. Never mark a golden entry `skip` or `xfail`; the only skip is the
  optional-package rule (`torch`).
- Never move or rename the fixtures in `tests/test_hashing/golden/cases.py`: function pods,
  dataclasses and pydantic models hash with their module path.

## Hash labels

One rule holds for every hash (developer, November 15, 2026; ITL-1154, revising ITL-945;
stated with examples in `docs/reference/hashing.md`, "The hash label rule"): **a hash always
carries its label, except where it is written into a name, whose grammar fixes which
algorithm produced it.**

- A logical type imports the label constant from beside the algorithm and writes it
  as value_hash in its extension metadata. A renamed label moves every hash the type's
  identifier feeds.
- A label names the algorithm that produced a digest (the whole procedure: canonical form,
  preparation, encoding, digest function) and nothing else. Format `<algorithm>_v<N>`,
  integer `N`: `semantic_v1`, `arrow_v1`, `arrow_ordered_v1`, `directory_v1`, `ndarray_v1`,
  `polars_expr_v1`, `batch_v1`, `group_v1`, `function_signature_v1`, `function_content_v1`,
  `pipeline_identity_v1`, `pipeline_document_v1`.
  The file content hash keeps `sha256`, the only
  exception. A logical type's implementer picks its label.
- Change a label only when its algorithm would give an existing input a different digest.
- Define each label in exactly one place, as a constant beside its algorithm. Never write a
  label literal anywhere else in code, and never in a data context file.
- A hash fed into another hash carries its label. Inside a structure, return the
  `ContentHash` object and let the structure hasher embed it
  (`{"__type__": "hash", "label": ..., "digest": ...}`); never its `to_hex()` text. Into a
  preimage table or digest input, feed `to_prefixed_digest()` (binary) or `to_string()`
  (text), never `.digest` or `to_hex()`. A logical-type cell is
  `<identifier>::<label>:<digest>`. Renaming a label moves every hash it feeds.
- A hash inside a name (path component, column name, `uri`, slot name, run URI) is the bare
  hex digest: `to_hex()`. A name later fed into a hash (the function `uri` in a pod's
  identity, system-tag column names in an entry-id table) is still a name.
- Source ids: every source id is `<kind>_v<N>:<name>` (ITL-1425). A default name built from
  a hash is `<label>:<hex>` (via `to_string()`, never a label literal; built by
  `hash_source_name`). A job-backed derived source prefixes the labelled node content hash
  and the labelled writer hash of its rows with the job path, giving
  `derived_v1:<job path>:<label>:<hex>:<label>:<hex>` (`derived_source_name`, ITL-1564,
  ITL-2237).
  A value folded by an operation is
  `<operation label>:<hex>` (`batch_v1:` / `group_v1:`, for the folded source id and record id
  alike).
- Record ids (developer, November 16, 2026, ITL-1154; reworded December 10, 2026,
  ITL-2213): a record id is an opaque identifier string for the record (the record-id
  system tag, `large_string`), never treated as a hash of anything, whatever it is derived
  from: a position (`row_<n>`), key text (the canonical JSON of the key columns in key
  order, `{"unit":"u1","time":1700000000}`), a hash, or a lineage fold. Some record ids
  carry information that is easy to extract (a position, key values); never rely on it.
  Build these identifiers only in `stream_builder`. `key_row_identifier` defines the
  canonical key text row by row. `row_identifiers` writes the same text for whole columns,
  and a property test in CI checks that the two agree byte for byte over generated keys.
  Never format a record id by hand or build it with `uuid5`. A record id holds no source
  id. Derived sources derive theirs from the labelled lineage fold (ITL-1564). The
  provisional `Constant` (always named, `constant_v1:<name>`) derives the record id of its
  one row from the labelled `arrow_v1` hash text of its values
  (`stream_builder.value_row_identifiers`), still an opaque identifier, with the marker
  `("record_id_policy", "row_values")` in its content hash (ITL-2213).
  A source-info token is `<source id>::<record id>::<column>`.
- A hash stored as a value in its own column or field carries its label: `to_string()` as
  text, `to_prefixed_digest()` in a binary column.
- A random identifier (`uuid7`, `uuid4`) is not a hash and carries no label.
- Handler routes: a value handler describes its value as tagged data (`Encoded`, hashed by
  `semantic_v1`: `bytes` / `bytearray` as `Encoded("bytes", {"hex": ...})`, `uuid.UUID` as
  `Encoded("uuid", {"hex": ...})`). It returns a labelled hash of its own only when the
  identity needs a dedicated algorithm: external content (`File`, `Directory`) or a library
  value's canonical form (arrays, tensors, pandas, Polars, Arrow tables, Polars
  expressions). `frozenset` is its own type (`{"__type__": "frozenset", ...}`), never `set`.
- Column value handlers: the column identifier's `value_hash` selects the algorithm.
  `stored` hashes the stored representation, and native containers follow their innermost
  element. A column handler exposes `HASH_LABEL` and returns a `ContentHash` with that label.
  Configured handlers are checked when the context or deferred type loads, and runtime
  registrations are checked when the column is hashed. A missing or mismatched handler,
  a column handler registered for a `stored` type, or a labelled column in Arrow storage
  form raises `ValueHashMismatchError`. The bare UUID handler has no column hash label.
- Grammar restrictions the encodings rest on: no label contains `:`; the registry refuses `;`
  in an extension name; extension metadata enters the identifier text as hex
  (`tests/test_hashing/test_hash_grammar.py`).
- Every place that produces or reads a digest is listed, with its class (into a hash, stored
  value, in a name, row identifier, id from a recipe, display only), in the "Hash site
  inventory" of `docs/reference/hashing.md`. A new hash site is added there with its class;
  `tests/test_hashing/test_hash_site_inventory.py` traces the library and fails on a call
  site the table does not list.
- `tests/test_hashing/test_hash_label_rule.py` recomputes every golden value under renamed
  labels: a value moves if and only if a label feeds it.

## Testing conventions

Tests use the **public interface** wherever possible (developer, November 10, 2026): drive an
operator by calling it, `op(stream)`, and read the result through the stream's public methods.
Use a non-public entry point (`unary_static_process`, `static_process`,
`binary_static_process`, `_private` helpers) only when the test is specifically about that
entry point. The standing exception is verifying a schema prediction, which must compare
against `static_process(...).output_schema(...)`; see "Important implementation details".

Tests and golden fixtures that build a source with tag columns pass `tag_only_columns=True`
unless the test is about the default (developer, November 16, 2026, ITL-1159). This covers the
sources that take the option (the table, file and database sources and `PollingSource`);
`ListSource`, `DerivedSource` and `CachedSource` do not take it.

Every argument or input that can take several items (column names, a mapping, keywords,
input streams, sources to bind, output keys) is tested (developer, November 17, 2026,
ITL-1236): with two or more items; in more than one order, asserting what the order does or
must not change (rows, column order, content hash, pipeline hash, system-tag column names);
in each role it accepts (plain tag, data, data-tag: build the role you test, whatever the
`tag_only_columns` default above says); on inputs with two or more tag columns AND two or
more data columns, in more than one arrangement (tag order, table layout); and on the sync
and the async path. A test whose streams have one tag and one data column does not test an
operator. The shared family of such inputs is `tests/test_core/operators/several_items.py`;
the inventory is `docs/dev/specs/itl-1236-several-item-test-audit.md`. The docs show the
several-item form of such an argument, not only the one-item form.

**Order never counts, except where you give it** (developer, November 18, 2026, ITL-1271):
no operator result and no stream depends on the order of the tags or columns fed into it
(declared `tag_columns`, table layout, which tags are data-tags), on the order of the items
of an argument that names a set (names, mapping entries, keywords, predicates), or on the
order of the inputs of a commutative operator or a function pod. "If any operations COULD
vary output by tag order, then explicit ordering of tags to be used should be an explicit
input into the function/operator." Nothing that enters a hash, an identity, a stored path or
a stored value may follow such an order: hold a set of names sorted (or as a dict), and
place columns by an explicit argument or by name. The places where order is meant to count
are listed once, `ORDER_EXCEPTIONS` in `tests/test_core/order_rules.py`, each with its
reason, and rendered in `docs/concepts/identity.md` ("Order never counts, except where you
give it"); add one only with the developer's decision. Column placement following the
declared order is presentation only. `tests/test_core/test_order_invariance.py` checks every
exported operator, source and stream kind, the function pod forms and a job: a new operator
or stream kind fails there until it has a case; a case owned by an open issue is
`xfail(strict=True, raises=AssertionError)` naming it (`KNOWN_VIOLATIONS`, exactly the
issues the marks name), on the comparison only, removed when the issue lands. The
audit is `docs/dev/specs/itl-1271-order-invariance-audit.md`.

---

## Project layout

```
src/orcapod/
├── types/                      # Schema, ColumnConfig, ContentHash (__init__.py);
│                               # Condition (condition.py)
├── system_constants.py         # Column prefixes and separators
├── errors.py                   # InputValidationError, DuplicateTagError
├── config.py                   # Config dataclass
├── contexts/                   # DataContext (semantic_hasher, arrow_hasher, type_converter)
├── protocols/
│   ├── hashing_protocols.py    # PipelineElementProtocol, ContentIdentifiableProtocol
│   └── core_protocols/         # StreamProtocol, PodProtocol, SourceProtocol,
│                               # DataFunctionProtocol, DatagramProtocol, TagProtocol,
│                               # DataProtocol, TrackerProtocol
├── core/
│   ├── base.py                 # ContentIdentifiableBase, PipelineElementBase, TraceableBase
│   ├── static_output_pod.py    # StaticOutputPod (operator base), DynamicPodStream
│   ├── function_pod.py         # FunctionPod, FunctionPodStream, FunctionNode
│   ├── data_function.py      # DataFunctionBase, PythonDataFunction, CachedDataFunction
│   ├── operator_node.py        # OperatorNode (DB-backed operator execution)
│   ├── tracker.py              # Invocation tracking
│   ├── datagrams/
│   │   ├── datagram.py         # Datagram (unified dict/Arrow backing, lazy conversion)
│   │   └── tag_data.py       # Tag (+ system tags), Data (+ source info)
│   ├── sources/
│   │   ├── base.py             # RootSource (abstract, no upstream)
│   │   ├── arrow_table_source.py  # Core source — all other sources delegate to it
│   │   ├── derived_source.py   # DerivedSource (backed by FunctionNode/OperatorNode DB)
│   │   ├── csv_source.py, dict_source.py, list_source.py,
│   │   │   data_frame_source.py, delta_table_source.py  # Delegating wrappers
│   │   └── source_registry.py  # SourceRegistry for provenance resolution
│   ├── streams/
│   │   ├── base.py             # StreamBase (abstract)
│   │   └── arrow_table_stream.py  # ArrowTableStream (concrete, immutable)
│   └── operators/
│       ├── base.py             # UnaryOperator, BinaryOperator, NonZeroInputOperator
│       ├── join.py             # Join (N-ary inner join, commutative)
│       ├── merge_join.py       # MergeJoin (binary, ordered; colliding cols → [first, second])
│       ├── semijoin.py         # SemiJoin (binary, non-commutative)
│       ├── batch.py            # Batch (group rows by count, types become list[T])
│       ├── group_by.py         # GroupBy (many→one reduction keyed on tag values)
│       ├── column_selection.py # Select/Drop Tag/Data columns; SelectColumns/DropColumns (tag or data)
│       ├── mappers.py          # MapTags, MapData, MapColumns (rename columns; strict by default)
│       ├── filters.py          # PolarsFilter
│       └── drop_nulls.py       # DropNulls (drop rows with a null in named or all columns, T | None → T)
├── hashing/
│   └── semantic_hashing/       # BaseSemanticHasher, type handlers
├── semantic_types/             # Type conversion (Python ↔ Arrow)
├── databases/                  # ArrowDatabaseProtocol implementations (Delta Lake, in-memory)
└── utils/
    ├── arrow_data_utils.py     # System tag manipulation, source info, column helpers
    ├── arrow_utils.py          # Arrow table utilities
    ├── schema_utils.py         # Schema extraction, union, intersection, compatibility
    └── lazy_module.py          # LazyModule for modules `import orcapod` does not load

tests/
├── test_core/
│   ├── datagrams/              # Lazy conversion, dict/Arrow round-trip
│   ├── sources/                # Source construction, protocol conformance, DerivedSource
│   ├── streams/                # ArrowTableStream behavior
│   ├── function_pod/           # FunctionPod, FunctionNode, pipeline hash integration
│   ├── operators/              # All operators, OperatorNode, MergeJoin
│   └── data_function/        # DataFunction, CachedDataFunction
├── test_hashing/               # Semantic hasher, hash stability
├── test_databases/             # Delta Lake, in-memory, no-op databases
└── test_semantic_types/        # Type converter tests
```

---

## Architecture overview

See `docs/dev/orcapod-design.md` for the full design specification.

### Core data flow

```
RootSource → ArrowTableStream → [Operator / FunctionPod] → ArrowTableStream → ...
```

Every stream is an immutable sequence of (Tag, Data) pairs backed by a PyArrow Table.
Tag columns are join keys and metadata; data columns are the data payload.

### Core abstractions

**Datagram** (`core/datagrams/datagram.py`) — immutable data container with lazy dict ↔ Arrow
conversion. Two specializations:
- **Tag** — metadata columns + hidden system tag columns for provenance tracking
- **Data** — data columns + per-column source info provenance tokens

**Stream** (`core/streams/arrow_table_stream.py`) — immutable (Tag, Data) sequence.
Key methods: `output_schema()`, `keys()`, `iter_data()`, `as_table()`.
Every stream, source and node has `run()` with no positional arguments (developer, November 13,
2026, ITL-1081): it does the work `as_table()` does (a job node runs as in a job) and returns a
`StreamView` of every row; the view's `head`/`tail`/`sort_by_tags` choose what is shown.
`head()` and the notebook preview never compute (ITL-991, ITL-912): they never compute, poll or deliver a row (they read only what is held or stored, or a bounded table read), never call user code (a function, a predicate, a side effect) and never
write. With no rows to show they learn the column types by applying operators to zero-row
tables, which processes no data; an operator whose output schema is its input's
(`OUTPUT_SCHEMA_IS_INPUT_SCHEMA`, `PolarsFilter`) is not applied at all. A user-defined operator's `static_process` is applied to zero-row tables and must not have effects. A job node's `run()` takes one keyword-only
argument, `load_only` (ITL-1095); never give any other `run()` an argument.

**Source** (`core/sources/`) — produces a stream from external data. `ArrowTableSource` is the
core implementation; CSV/Delta/DataFrame/Dict/List sources all delegate to it internally. Each
source adds source-info columns and a system tag column. `DerivedSource` wraps a
FunctionNode/OperatorNode's DB records as a new source.

**Function Pod** (`core/function_pod.py`) — wraps a `DataFunction` that transforms individual
data. Never inspects tags. Two execution models:
- `FunctionPod` → `FunctionPodStream`: lazy, in-memory
- `FunctionNode`: DB-backed, two-phase (yield cached results first, then compute missing)

**Calling a function pod** (developer, November 12, 2026, ITL-807). `pod(a, b)` is the
convenient call and `pod.process(a, b)` the exact primitive:

- `pod(a, b)` joins the inputs as `process` does and, when the joined stream carries data
  columns that are not parameters of the function, places one automatic `SelectDataColumns`
  after the automatic join and before the pod (`_FunctionPodBase.__call__`, the one place
  that decides it). The select is an ordinary operator step: graph, hashes and stored tables
  must equal those of a pipeline with that select written by hand (the stream's
  `select_data_columns` method builds the same operator, and `a.join(b)` the same `Join`).
  Nothing to drop means no step. One info log names the dropped columns; it is not a warning.
- `pod(a, b, strict_columns=True)` and `pod.process(a, b)` reject an extra column.
  `strict_columns` is part of no identity. `process` always uses the exact column contract.
- A missing required column is an error in every form. Tags are never dropped. A data column
  shared by two inputs fails at the join, used or not: no special handling.
- No select is added when the data function's `accepts_arbitrary_keywords` is true (no kind
  today; `PythonDataFunction` rejects `**kwargs`).
- Function pods only. An operator's and a `SideEffectPod`'s `__call__` stay aliases of
  `process` with no `strict_columns` argument. There is no global setting.
- A test of the exact input contract uses `process` or `strict_columns=True`.

**Operator** (`core/operators/`) — structural pod transforming streams without adding or
synthesizing data; it may add a tag (`AddTags`). All subclass `StaticOutputPod`:
- `UnaryOperator` — 1 input (Batch, Select/Drop columns, Map, Filter, AddTags)
- `BinaryOperator` — 2 inputs (MergeJoin, SemiJoin)
- `NonZeroInputOperator` — 1+ inputs (Join)

**OperatorNode** (`core/operator_node.py`) — DB-backed operator execution, analogous to
FunctionNode.

### Strict operator / function pod boundary

| | Operator | Function Pod |
|---|---|---|
| Inspects data content | Never, except filters (see below) | Yes |
| Inspects / uses tags | Yes | No |
| Can rename columns | Yes | No |
| Adds or synthesizes data | Never (may add a tag: `AddTags`) | Yes |
| Stream arity | Configurable | Single in, single out |

**No data element comes from a tag value** (developer, November 11, 2026, ITL-955). An operator
may *use* tags (to join, filter, group or order), but tag content never becomes data: every
element of an output data column came from an input data column, and an operator never turns a
tag column into a data column. When adding or changing an operator, check `keys()` of the output:
no input tag name may appear among the data columns.

**An operator may add a tag, never data** (developer, November 16, 2026, ITL-1196): "synthesizing
a tag is fine — that's not a value. Operator may never add data." `AddTags`
(`stream.add_tags(cohort="A", run=3)`) adds tags holding one constant value on every row, after
the input's tags, in name order; data columns, source info and system tags pass through
unchanged. A value is exactly a `bool`, `int`, `float`, `str` or `bytes` (Arrow `bool`, `int64`,
`double`, `large_string`, `large_binary`, non-nullable); anything else (`None`, `Decimal`,
`datetime`, `date`, a subclass) is refused. The new tags are a set (developer, November 18,
2026, ITL-1269: "I absolutely agree to make it entry order independent"): the operator holds
them in name order, and its identity is the names and values in name order, so the order of the
keywords never changes a hash, a stored path or a column name. A function form
(new tags computed from a row's tags and data) is future work, not designed yet.

Two operators reduce row count many→one. `Batch` groups consecutive rows by count; `GroupBy`
groups by tag values: it collapses the N rows sharing a tag tuple into one row with
list-valued members. Neither synthesizes new data values — every emitted element came from an
input row — and `GroupBy` keys only on tags, never on data. `GroupBy` keeps only its `by`
tags and drops every other tag (developer, November 13, 2026, ITL-1070): a list of the members'
values is not a key, as SQL drops a non-key column after `GROUP BY`. `Batch` has no key and keeps
every tag, list-valued (developer, same day): its lists are what tells a batch's members apart.

Filters are the operators that read data columns (ITL-943): `PolarsFilter` evaluates its
predicate on values, and `DropNulls` reads only whether a value is present (its validity),
never the value. A filter decides which rows exist and never synthesizes a value; no other
operator reads data content.

No operator carries its inputs' `Data` meta (`__`) columns (developer, November 13, 2026,
ITL-1080): on the sync and the async path, in rows and in the predicted output schema, for a
raw `ArrowTableStream`'s `__` columns and for the meta a cached pod's or function node's rows
carry. The rule is in one place, `core/operators/meta_columns.py` (sync results through the
operator base classes, async rows through `WithoutMetaWriter`). A carry-forward mode is ITL-867.
The meta prefix (`__`) is reserved: `ArrowTableStream` and the source builder refuse a tag named
with it, and `MapTags` / `MapData` / `MapColumns` (targets) and `Pick` / `Index` (`out`) refuse it as a new name
(`schema_utils.require_names_not_meta`, at construction). The three mappers also refuse a new name
that a stream reads as a system column (system-tag or source-info prefix, the context key column;
`schema_utils.require_names_not_system`, ITL-1160).

**Operator or derived source?** (developer, November 11, 2026) The test is: does any data
element come from a tag value, or from anywhere other than the input's data elements? If yes,
the step is not an operator: it is a derived source. So a tag's value is offered as data only
by a source, `DerivedSource(origin, tags_as_data={tag: data_name})` (ITL-939), never by an
operator. That form is a new root: fresh provenance through `SourceStreamBuilder`, schema-only
`pipeline_hash`, and a full source id. A derivation over another root source requires an explicit
source_id and refuses its absence before reading the origin, including when loaded
from a saved config (ITL-1313). A job-backed derivation uses the same default id with
or without tag copies (ITL-1564). The given string is its name (`derived_v1:<name>` in system-tag values and source-info
tokens, ITL-1425), and with the sorted mapping the source id is the source's identity (the
origin enters only through the schema). The
config type key stays `derived`. `DerivedSource` without `tags_as_data` (a job node's stored records)
uses the root source identity: full source id, Arrow schema identity and an empty key
tuple. The default source id carries the job path, the node's labelled content hash and
the labelled writer hash of its rows (ITL-1564, ITL-2237). A given source name also
enters the content hash. Both forms put the
record-id policy into the content hash when it is not key columns: the marker
`("record_id_policy", "lineage_fold")` for the default fold, `"position"` for explicit
`record_id_columns=()`, so a cache kept under the hash never mixes two policies' rows.
A derived source keeps its origin's user-column order and appends tag copies in sorted
new-name order.

Both forms stamp one pair and fresh tokens through SourceStreamBuilder. The default
record id folds all upstream pairs with arrow_utils.fold_system_tag_values, sorting by
full record-id column name and flattening each triple (record-id column name, source-id
value, record-id value). DerivedSource defines the derived_row_v1 label once. An explicit
record_id_columns for tags_as_data keeps its configured key policy. A job node serves the
most recent readable stored record per lineage, breaking a function recording-time tie by
the greater result UUIDv7. Rows still tied (an operator's rows of one recording time, a
function's rows sharing the recording time and the result id) are refused, naming the
lineage fold and both candidates' stored row indices, recording times, and result IDs
when available. Other selection rules are planned. The source refuses missing
or incomplete pairs and repeated lineages that survive selection.

The `tags_as_data` argument is provisional and may be removed (ITL-1020), so when in
doubt start with a data-tag, or start with data and promote it to a data-tag if needed.

### Three identity chains

Pipeline structure, bound sources, and slot names contribute to three hashes:

1. **`content_hash()`** — the pipeline bound to its named sources: schema, topology and source
   identity. For a source it is a stable *address*, not a digest of its rows (developer,
   November 11, 2026: "sources content hash is meant to be a stable address and is not
   necessarily going to reflect the very data content"). A root source hashes
   `(source_id, Arrow schema identity, key columns)`, no class name (ITL-1425: the source id's
   kind part names the kind and implementation version); given a `source_id`, changed, added or
   reordered rows leave it unchanged. The key columns are the resolved `record_id_columns` in key
   order (`()` for the position; a database or SpiralDB table's primary key by default): two
   sources that differ only in how they name their rows are two sources, with one pipeline
   hash and one source id (developer, November 16, 2026, ITL-1154). Row content enters only where a source puts it into its own
   identity: the default `source_id` of the in-memory sources
   (`<kind>_v<N>:<algorithm label>:<hex>` of the table hash, used when none is given; the rows
   in the order given, or sorted by the key columns with `hash_in_key_order=True`, ITL-1272). A
   `ListSource` has no rule of its own (developer, November 21, 2026, ITL-1272): its elements
   and tag function enter only through that default and its output schema (their types), and
   with a given `source_id` it is an address like every other source (the review of every source's identity is ITL-1311). A downstream stream or node hashes the pair of its pipeline hash and
   source chain under the label defined in `core/identity_chains.py`. A function pod's
   identity is its uri, not its body. The uri holds the hash of the output schema, a set of named, typed outputs
   in no order (developer, November 17, 2026, ITL-1244): reordering `output_keys` changes it
   only when a key's type changes; when a name now receives another value (same-typed keys
   reordered without the returned values, or the reverse), what the function computes
   changed, like a body edit, and it needs a MAJOR version bump (`v0.0` to `v1.0`: the uri
   holds only the major, so a minor bump serves the earlier order's stored values) while
   there is no check on a cache hit (ITL-1253); reordering both together changes nothing. The input parameters (names and order) are in no part of the uri. Only a datagram (one row's tags or data) has a `content_hash()` that is a
   digest of its values; that row hash, not the node's content hash, is what results are
   memoized by. The node's content hash tells apart, inside a shared table, the rows of
   pipelines bound to different sources (`__node_content_hash`).
2. **`pipeline_hash()`** — schema + topology only. Ignores data content. Used for DB path
   scoping so that different sources with identical Arrow schemas share database tables.
3. **`node_hash()`** — the pipeline hash with its name chain. The name chain still
   exists when a contributing slot is unbound. Bound graph keys use content identity
   while unbound graph declarations use name-based identity.

Base case: `RootSource.pipeline_identity_structure()` returns the Arrow schema identity of
its tag and data schemas (below, "Schemas are hashed as Arrow schemas").
Each downstream node's pipeline hash commits to its own identity plus the pipeline hashes of
its upstreams, forming a Merkle chain.

The pipeline hash uses a **resolver pattern** — `PipelineElementProtocol` objects route through
`pipeline_hash()`, other `ContentIdentifiable` objects route through `content_hash()`.

**No identity follows column order** (developer, November 18, 2026, ITL-1246, ITL-1227): "it
shouldn't depend on tag order -- generally nothing should depend on tag order". A list of tag
or data-tag names enters an identity as a set of sorted names (`FallThroughPod`'s
`fall_through_tags`, also in its config and a saved job; a raw stream's tag columns and
data-tags). A raw `ArrowTableStream` (no producer) hashes its whole identity
table once (every column group but `_content_hash`; `hash_table` covers the schema, so a stream
with no rows still commits to its columns) with its rows in the canonical row order of an
identity table (`arrow_utils.canonical_identity_row_order`, developer, November 19, 2026,
"option 2"; the specification is in `docs/reference/hashing.md`): a pyarrow value sort, ascending
and nulls last, over the user tags in name order then every other column in name order, each
only when its type is on the closed list `arrow_utils.canonically_sortable` (decided from the
type, never by trying a sort; no extension, list, struct, `float16` or `decimal256`), and rows
still tied ordered by their own one-row `hash_table` digest (prefixed bytes), computed for tie
groups only. Outputs still list the
data-tags first in the input's tag order: column order is presentation. An operation whose
result could depend on a column order takes that order as an explicit argument that is part
of its identity (GroupBy's `member_order`), never the input's column order.

### Column naming conventions

All column names beginning with `_` are reserved for Orcapod (ITL-1165). Sources refuse
raw input with these names and tell callers to rename the columns or drop them first.
Sources, raw Arrow streams, operators and function pods validate user column names
with `schema_utils.require_names_not_system`.

| Prefix | Meaning | Example | Controlled by |
|--------|---------|---------|---------------|
| `__` | System metadata | `__data_id`, `__pod_version` | `ColumnConfig(meta=True)` |
| `_source_` | Source info provenance | `_source_age` | `ColumnConfig(source=True)` |
| `_input_source_` | Source-info provenance of an input data column as stored by a function node | `_input_source_age` | `ColumnConfig(source=True)` |
| `_tag_` | System tag | `_tag_source_id::abc123` | `ColumnConfig(system_tags=True)` |
| `_context_key` | Data context | `_context_key` | `ColumnConfig(context=True)` |

Prefixes are computed from `SystemConstant` in `system_constants.py`. The `constants` singleton
(with no global prefix) is used throughout.

### Stored tables: data context and layout versions

Every row Orcapod stores carries `__data_context` (`constants.DATA_CONTEXT_COL`,
`large_string`): the key of the data context that wrote it (`std:v1:default` since v0.3;
developer, November 11, 2026, ITL-944). The key names one generation of hashing; rows of the
current data context are the current entries.

| Table | Layout (last path component) | Constant |
|---|---|---|
| Function pipeline | `pdb_v3` | `PIPELINE_DB_SCHEMA_VERSION` |
| Function result | `rdb_v1` (after the type's revision, `rev1`) | `RESULT_DB_SCHEMA_VERSION` |
| Side-effect log | `tdb_v2` | `TRACKING_DB_SCHEMA_VERSION` |
| Operator cache | `odb_v4` | `OPERATOR_DB_SCHEMA_VERSION` |
| Cached source | `sdb_v2` | `SOURCE_DB_SCHEMA_VERSION` |

The `tdb` layout and the `SideEffectPod` identity are outside the 0.4.0 freeze while the
pod is provisional. The stored tables for a function pod that takes the invocation context
are also provisional and will be designed alongside the side-effect log (ITL-947).

- Every layout marker started at `v1` for the first release, 0.4.0 (developer, November 18,
  2026, ITL-1259; 0.3.0 was withdrawn). The pipeline, side-effect log and operator cache
  layouts moved to `v2` before that release, with the three row ids (developer, November 25,
  2026, ITL-1471; below, "Row ids"). Before the first release, changes to stored
  columns may keep the layout marker (decision D33, November 29, 2026). Function pipeline
  tables kept `pdb_v2` when their input-token columns became `_input_source_<column>`
  (ITL-1524). Once released, a change to the common bookkeeping columns moves the
  layout version, so the table gets a new path.
  ITL-1396 adds `__recorded_at` to the unreleased `sdb_v2` at the same path. An earlier
  prerelease `sdb_v2` table without the column must be rebuilt.
  Every pipeline-table and operator-cache row stores `__node_hash`, the labelled node hash
  of the node that wrote it (`to_prefixed_digest()`, `large_binary`; developer, December 11,
  2026, ITL-2237), and the layouts moved to `pdb_v3` and `odb_v4`. A stored view (stored
  source, load-only run, read-only load, discovery, provenance) keeps the rows that hold
  both its content hash and its node hash in either table scope. Custom operators
  are not supported for now (ITL-2269). A saved job records each function and
  operator node's node hash (`run.node_hashes`), and a stored-binding locator
  records the writer's node hash. Reopened nodes read a saved run by its saved
  hash. A new run writes and reads under the node hash of its current wiring. The
  result tables (`rdb_v1`) did not move: a run over a new `pdb_v3` table rebuilds its rows
  from stored results with no function call. `orcapod migrate-node-hash` (ITL-2239,
  `pipeline/node_hash_migration.py`) carries `pdb_v2` / `odb_v3` rows over from saved jobs,
  Delta and writable SpiralDB only: values bit for bit, only the row key recomputed.
  Best effort (developer, December 11, 2026): a row goes only to a job it traces to through
  the results its result stores hold; refuse rather than guess; `__computed` stays as stored.
- A plain function's result table is at
  `<function>/<output schema hash>/v<function major>/python.function.v1/rev1/rdb_v1`, three
  components with three owners (`docs/reference/data-function-types.md`):
  - `python.function.v1`, the data function type and its MAJOR (what a function means and how
    it is run): the last part of the uri, so in every pod and node hash. A new major moves
    hashes.
  - `rev1`, the REVISION of the type's own record (the `pf_var_*` / `pf_exec_*` columns),
    declared by the type: path only. It never enters a uri, content or pipeline hash,
    source-info token or record id; a new revision is a new result table and moves no hash.
  - `rdb_v1`, the common result columns (input data hash, outputs, their source-info
    tokens, `__pod_ts`, `__data_context`, record id; `result_cache.COMMON_RESULT_COLUMNS`),
    global: path only.
  - The test between a new major and the other two: is a row stored before the change still a
    correct result for the same input? No: a new major. Yes: a new revision (the type's
    columns) or a new `rdb` version (the common columns). Components are delimited, never
    parsed out of one string; the major is not repeated.
  - Pipeline tables carry no revision (`.../python.function.v1/schema:<pipeline hash>/pdb_v3`).
    A saved job names the type and major only (`data_function_type_id`); the revision comes
    from the installed library's declaration (`declaration_for(type id)`).
- Context-taking result tables start with `side_effect_function`. They group the
  output schema hash, function major and `ctx:<parameter>` in one component to
  preserve the path depth available to callers (ITL-1559). Live jobs can repeat
  actions recorded at the previous paths. Saved jobs can read their original results.
- A data function type's declaration (`PYTHON_FUNCTION`, beside its class in
  `core/data_function.py`; the classes in `core/data_function_types.py`, a leaf module) is
  the source of truth: type name, major, revision, identity recipe, run rules, and its record
  (every column with name, Python and Arrow type, nullability, meaning, and for a hash its
  label CONSTANT and what it covers). The data function builds its stored columns from it;
  never a second list. Each declaration is written out as a snapshot
  (`src/orcapod/data_function_types/<type>/v<major>-rev<revision>.json`, pinned in
  `released.json`; `scripts/data_function_types.py --check`, `--write`, and `--release`, run
  by `generate_golden_hashes.py --release`). An open snapshot must equal the code; a released
  one never changes: a change to what a type stores is a new revision, to what its functions
  mean a new major.
- Every new stored table kind writes `__data_context` (`contexts/stored.with_data_context`),
  and every read or lookup keeps rows of the current data context only
  (`keep_rows_of_data_context`, or a lookup constraint on the column).
- A table at an older layout is never read as current and never modified. What a node does
  about such tables, and about rows of another data context, is decided in one place,
  `contexts/stored.account_for_stale_tables`: count and report, or, for a node that delivers
  side effects (a `SideEffectPod` node, or a function node whose pod takes the invocation
  context, `ctx_arg`), raise `SideEffectLogDataContextError` before any delivery. A new kind
  of node goes through that function; never decide it locally.
- A table of another layout is found by NAME, never by a computed hash (ITL-954): the
  hashes in a path differ between builds. `find_stale_tables(..., name_path=...)` lists the
  store under the hash-free beginning of the node's path (`ArrowDatabaseProtocol.list_table_paths`;
  `<function>`, `side_effect_function/<function>`, `side_effects/<pod>`, relative to the
  node's database; the explicit `cache_path` or `<prefix>/source` for a cached source) and every table there whose last
  component is not in `contexts/stored.CURRENT_LAYOUTS` is of another layout
  (`tables_of_another_layout`). A new layout constant must be added to `CURRENT_LAYOUTS`. A
  store that cannot list raises `TableListingNotSupportedError`: side-effecting nodes then
  warn and proceed (developer, November 11, 2026). Every database class implements
  `list_table_paths`. Stores of the versions before 0.4 are not looked for otherwise (no
  old-layout names, no layout-less paths, no job-wide total): nobody has one, and their
  layouts had the names the first release uses (ITL-1259).
- A released data context manifest (`contexts/data/<version>.json`) is frozen: the digest of
  its canonical JSON without `golden` is pinned in `contexts/released_manifests.json`
  (`manifest`), with one `releases` line per library release (ITL-946). Only its `golden`
  section changes: the history grows, by appending, and the `provisional` listing follows the
  provisional files, which no release freezes (ITL-1266). A change that moves a released
  golden hash value, for any reason (a logical type's own change included), needs a new data
  context version with its own manifest file, never an edit of a released one. A withdrawn
  release freezes nothing:
  its pins move to a `withdrawn` record (0.3.0, ITL-1255: v1 is open until 0.4.0).
- In memory the data context column is still `_context_key` (`ColumnConfig(context=True)`).
- A writer refuses an input of another data context than its own
  (`contexts/stored.require_same_data_context`, `InputValidationError` naming both keys)
  before anything is written; a whole-input condition is checked outside the row error
  policy. The eventual behaviour is ITL-951.
- `std:v0.1:default` is not shipped; saved files that name it load through
  `contexts.resolve_saved_context`. There is no `SchemaVersionError`, `ignore_schema` or
  `orcapod.migrations`: do not reintroduce a per-layout migration path without a decision.
- Logical types and the value handlers that hash their Python values are registered in
  `contexts/logical_types.json`, never in a data context manifest: a logical type is
  versioned by its own identifier, and that file is not frozen.

### Row ids: entry, instance, record

A row that passes through a node has three nested ids (developer, November 25, 2026,
ITL-1466, ITL-1471; `docs/reference/hashing.md` section 3). All three, with their preimages,
are defined in one module, `core/row_ids.py`; never build one of these preimages anywhere else.

| Id | Hash of | Column |
|---|---|---|
| entry id | user tags, system tags, the labelled input data hash | `__pipeline_entry_id` |
| instance id | the entry id (labelled), the input's source-info tokens in name order | `__pipeline_instance_id` |
| record id | the node's content hash (labelled), the node hash (labelled; ITL-2237), the instance id (labelled), the result id (`__data_id`) | `__pipeline_record_id` |

- A function node identifies a row by its **instance id** (tokens included): it is the plain
  lookup column of the pipeline table and the key of the node's in-memory cache. A new instance
  of a known entry (same values, other tokens) writes a new row; its result normally comes from
  the result store (same input hash), so nothing is computed.
- A pipeline row stores its **record id** (`__pipeline_record_id`). It is the table's key,
  and it covers the content hash of the node that records the row (developer, November 26,
  2026): with the default pipeline-hash scope one table holds the rows of several nodes, told
  apart by `__node_content_hash`, and two of them can record one instance with one cached
  result, each under its own record id. Never take the node's content hash out of the record
  id: the second node's row would be dropped as a duplicate. The row stores
  `__node_content_hash`, so it gives its record id again from its own columns. The row also
  stores `__node_hash` (ITL-2237, developer decision): it enters the record id (two jobs
  that bind the same sources under other slot names have one content hash and two node
  hashes, and each keeps its row) and the operator cache's row key, never the entry or
  instance id, and it selects a stored view with `__node_content_hash`. A write skips only a row this node already stored under that record id; a
  recompute has a new result id, so it writes a new row. There is no recomputation index:
  among the rows of one instance, `__recorded_at` says which is the latest.
- Only side effects and functions that take the invocation context are keyed by the **entry
  id**: the side-effect log's row key and its `entry_id` column, and
  `InvocationContext._entry_id_hash_ch` (`invocation_hash` is `pipeline_hash :: entry id`). A
  token never reaches that key, so a token-only change upstream delivers nothing again.
- The operator cache keeps its whole-row key (`_record_hash`, which covers
  `__node_content_hash` and `__node_hash`: ITL-2237) and stores, outside that key,
  the row's entry id (`__pipeline_entry_id`) and its insertion time (`__recorded_at`); a row
  passed again is skipped and keeps its first time. Every read of the cache drops both
  (`_STORED_ONLY_COLUMNS`).
- The column names inside a preimage are part of its recipe: renaming one moves the ids made
  from it (the golden cases pin a pipeline table's instance ids; a record id holds a random
  result id and cannot be pinned).
- The placeholder of an ephemeral result that is gone (`EmptyData`) carries the source-info
  tokens a real output would, with the sentinel `row_ids.EPHEMERAL_RESULT_GONE` in place of
  the result id (one constant; built by `data_function.output_source_info`, as a real output's
  tokens are). A node given a placeholder computes its instance id from those tokens, finds its
  result in the result store by the input hash, calls nothing and writes no pipeline row
  (developer, November 26, 2026; `FunctionJobNode._empty_data_cache_hit` is the one place
  that holds that choice, to be reconsidered in ITL-1475).
- The Arrow type of every source-info token column is determined by the pipeline, like
  every other column type; it is never taken from values (developer, November 27, 2026,
  ITL-1491). A source builds plain `large_string` tokens, and each operator determines its
  output's token column types from its inputs' types, as it does for every column: the
  types are those of its result over its inputs' zero-row tables (`typed_zero_row_table`),
  defined where the operator builds its output (a list of tokens by
  `arrow_utils.aggregated_list_type`, as for a data list). Never summarize this as a rule
  per operator family: the operators differ (one keeps a column's token type, one adds a
  list level to some columns and folds others into one token, one removes a level, one
  makes a new string token). A row read from an Arrow table carries its typed token
  columns, and every route keeps them, sync and async alike:
  `Data.as_table(columns={"source": True})` (so the row-built table at the edge between two
  nodes, `_rows_to_table`), `Data.schema(columns={"source": True})` (the Python type of that
  Arrow type), the row-built form of a whole table (which only normalizes a token column to
  large types, like any column, drops the field's own metadata as a row does, and sets its
  field flag), every change of a row (a selection, a drop, a rename, added columns), a
  function pod's stream outside a job (`_table_from_pairs` takes each row's token columns)
  and a function node, which takes the token types from its input's rows. A data-tag that
  falls through a function pod keeps its token with its type unchanged
  (`Data.with_columns_of`); a column a function returns is never a pass-through, even with
  an input's name and value: its token points to the function. Never write "a function
  passes a column through", and never type a token from its value where an Arrow type
  exists. An operator that derives a token from its input's gives it the derived type:
  `Join` writes the token it merges for a data-tag both inputs hold with the type the
  inputs declare for that token column, on both paths (through `join._token_array`, which
  refuses to write a token that does not fit its column: pyarrow stores a string given for
  a list type as its characters); `Index` gives the element's token the token type with one
  list layer removed, as an Arrow scalar (`with_source_info` keeps a scalar's type). The
  one exception: a token is typed from its value (`arrow_utils.source_info_arrow_type`)
  only where it is first created and no Arrow type exists: a `Data` built by hand from
  Python values, or given a Python value by `with_source_info` for a column it holds no
  Arrow token column for, and the string tokens Orcapod itself creates (a source's, a
  function output's, `Pick`'s, `Index`'s over a string token, a placeholder's).
  `with_source_info` writes a Python replacement under the row's held token type and
  preserves the item name, nullability and metadata (`arrow_utils.source_info_replacement`,
  ITL-1557). It refuses a string for a list, a list for a string, a wrong depth, a null item
  under a required item field, and `None` for a list type at any depth. Under a held string type,
  `with_source_info(x=None)` writes a `large_string` null in both `as_table` and
  `source_info_table`. The `Data` constructor also checks non-`None` replacements against
  the held type. `Data(table, source_info={"x": None})` keeps the token the table already
  holds for `x`.
- **A token's shape is its data's shape** (developer, November 27, 2026, ITL-1491). A token
  column's type is some list layers on top of `large_string`. Those layers must match
  EXACTLY the outer list layers of its data column's type, kind for kind: a `large_list`
  layer needs a `large_list` layer, a fixed-size list a fixed-size list of the same size
  (compared after large normalization, so a plain `list` is a large list). Under its layers
  a token is a string: any other leaf (an integer, a binary, also as a plain scalar token
  column) is refused. The data may be deeper than its token
  (`large_list<large_list<int64>>` under a `large_list<large_string>` token), and a plain
  `large_string` token has no layer, so it fits any data. A data column of a logical list
  type (the extension type built for a list of a logical element, such as a list of `Path`)
  is read as its storage: one large-list layer per list level, which is what `Batch`,
  `GroupBy` and `MergeJoin` build over a logical element. A token's list is never null AT ANY
  LEVEL (developer, November 27, 2026): a null is allowed only at the innermost level,
  where the element is a string (`["a::row_0::x", null]` is valid; `[null, ["a"]]` under
  a two-level token type is not); a plain string token may be null. Valid: `large_list<large_string>` over `large_list<int64>`;
  `fixed_size_list<large_string>[2]` over `fixed_size_list<int64>[2]`; `large_string` over
  anything. Invalid: `large_list<large_string>` over `int64`; a large list over a
  fixed-size list or the reverse; two list levels over one; a null list token;
  `large_list<int64>` as a token. Only lists are layers today: a token type with a nested
  layer of another kind (a struct, a map) is refused, and no code is written for layers
  that do not exist yet. A layer's item field (name, nullability, metadata) is NOT compared
  between a token and its data, nor between two inputs' declarations of one token column
  beyond what `require_shared_arrow_type` compares (ITL-1519 decides a consistent
  treatment); never add a refusal for it. The rule is checked where a stream is built from
  a table (`ArrowTableStream.__init__`, so every source, operator result, table built from
  rows, typed zero-row input and the sync orchestrator's held-rows stream), from the
  columns' types and the token column's null count only: no value is read and nothing is
  computed. The error lists the violating columns in name order (`token_shape_error`
  sorts them). KNOWN LIMIT (ITL-1534): the rule is checked where a stream is built, and
  the async orchestrator hands a held node's rows on without building one, so a
  hand-built held row with an invalid token shape is refused on sync and accepted on
  async (pinned by `test_rows_on_read.py::test_held_rows_that_break_the_token_shape_rule_differ_by_route_itl_1534`).
  A check of held rows on the async route was tried in this PR and taken out (developer,
  November 27, 2026): never add one back here, ITL-1534 decides it. Whatever is done
  there, NEVER hash an Arrow type object or use one as a dict or set key: an extension
  type need not be hashable (Orcapod's own `list[Path]` type is not), which made a held
  batch of such lists fail on replay
  (`test_token_types_review_4.py::test_a_replay_over_logical_lists_reuses_its_rows`).
  The type rule is the pure function
  `schema_utils.token_layers_fit`; `token_shape_violations` lists the violating columns and
  `token_shape_error` words the `InputValidationError`, which names the token column, the
  data column and both types. Never loosen it. A record batch sent into an
  `OutputChannel` is checked by the same rule, per batch, after its token types are settled
  (ITL-1845, in part ITL-1526). NOT covered: a `Data` built by hand outside a stream. The null check reads the
  validity of EVERY list level of a list-typed token column (`schema_utils.null_list_level`:
  the null count of each level's arrays, no value), and the error says at which level (0 is the
  token itself). A typed zero-row table and a plain string token are unaffected. No
  source, operator or function builds a violating stream. The operators that need an
  inner list keep a guard for input no stream can hold any more (rows built by hand and
  sent over a bare row channel, hand-built record batches): `Index` on a null inner list,
  and `Join` / `MergeJoin` and the streaming-join kernels merging the tokens of a shared
  data-tag (`join.NullTokenListError`, which says what it found, worded for the user by
  `join.null_token_list_error`). Each guard has a unit test; never remove one, and never
  raise a blank internal exception from one.
- Two inputs that declare one token column with two types are refused, on the sync and the
  async path, with `require_shared_arrow_type`'s error naming the column and both types
  (developer, November 27, 2026): a column that collides under `MergeJoin`, and the token
  column of a data-tag both inputs of a `Join` or a `MergeJoin` hold (compared before
  `MergeJoin` renames the second input's column, so the outcome never depends on whether a
  row matches). ORDINARY sources reach this: `Batch(1)` over a source of scalars gives list
  data with LIST tokens, a source that already holds such lists has STRING tokens, and
  joining the two on that data-tag (or merging that column) is refused; the remedy is to
  bring both inputs to one form before the join (it is a known limitation in the
  changelog; keep refusing; the follow-up is ITL-1522). The decision comes from the declared
  types: the sync path reads its inputs' tables; the async `Join` takes each input's first
  row as its declaration and compares it with every other input's as it arrives, whether
  or not any row matches. An input that sends NO row over a bare row channel
  (`Join().async_execute` called directly) declares nothing there, as for the shared-key
  type check (a stated limit, never fix it here: ITL-1527); in a job the node knows its inputs' types and both orchestrators refuse.
  `MergeJoin` reports its first disagreement in name order (`_output_types` iterates
  sorted names, never a set). The async `Join` folds only the tokens of columns it merged
  (`merged_so_far`, one set per join, shared by the steps of a staggered chain): a
  column's own token that happens to start like the join's internal pending marker is the
  user's and is kept, as on the sync path. Record batches of one stream declare one token
  type, compared strictly (`settle_token_types`: list kind, depth, and each item field's
  name, nullability and metadata), so the order of the batches never decides a type; a
  batch that declares another is refused, and a streaming-join kernel holds every batch to
  its input stream's token type. The first-batch rule (ITL-1557): the token type an output
  channel's stream declares (`declared_token_types`) binds every batch sent into it, the
  first and an empty one included, so a batch never replaces a declared token type (item
  metadata included); the first batch settles a token column's type only where the stream
  declares none for it. A token column may carry metadata on a list's item field,
  as its stream declares it.
- The instance id and the pipeline table use the same `_input_source_<column>` fields from
  `row_ids.input_source_info_table`. The helper takes the typed columns from
  `DataProtocol.source_info_table()`. Result tables and streams use `_source_<column>`
  (ITL-1524). Every field is nullable; a null token is a `large_string` null, for
  the id and for the stored column (developer decision of November 26, 2026). A stream's
  rows have a null token only in a `large_string` column (the token-shape rule); the
  rewrite of a null in a column declared otherwise matters only for a `Data` built by hand
  from a table outside a stream. A rename moves a column's token with it; a token held for
  the destination name before is dropped. There is one column per data column: a data
  column with no token has a null token. For the same entry and token values, a row built
  from Python values and a row read from a table have one instance id when
  `source_info_arrow_type` infers the table's declared Arrow token types. For example,
  Python `["a", "b"]` infers a large list of strings. The same values in a fixed-size list
  give another instance id. A value with fewer visible list levels than its declared
  type (`[[]]` in a three-level column) also gives another instance id. Ids are a function
  of the row alone, independent of session order. A pipeline table keeps one type per token
  column. A row whose token column has another type than the rows recorded (a list token
  beside a string or null token) is refused, naming the column and both types
  (`_require_one_type_per_token_column`), and the write fails as a database write error; it
  is the safety net for a hand-built row given straight to a node and for an
  implementation bug. A lookup must never fail on a row its stream holds as valid Arrow.
  The pipeline row stores that same table (`_add_pipeline_record`): every stored row gives
  its instance and record id again from its own columns.
- A trace resolves a held row by its **instance id**, on every branch of a function step
  (over a source and over another node): a function node says which instance it holds each
  row under (`FunctionJobNode.held_instance_ids`), and `provenance._entries_for` keeps the
  stored records of that instance. Never select by comparing token values. Another run's
  record of the same entry, with other tokens, is not that row's; several records of one
  instance stay an inconsistency.
- On the async path as on the sync path, a placeholder input goes to
  `_empty_data_cache_hit`, never to the function or the pipeline writer, and under the same
  row failure policy and events: the row starts before the lookup, and a placeholder with no
  stored result is one failed row (`continue`) or stops the run (`fail_fast`).
- `PostRunPayload.result_id` is the result's id (a UUID, not a hash).

### System tag evolution rules

1. **Name-preserving** — single-stream ops (filter, select, map). Column name and value pass
   through unchanged.
2. **Name-extending** — multi-input ops (join, merge join). Each input's system tag column
   name gets `::{pipeline_hash}:{canonical_position}` appended. Commutative operators
   canonically order inputs by `pipeline_hash`. For tied inputs, `Join` orders each row's
   complete provenance bundles, keeping all of an input's source and record IDs together.
   `MergeJoin` is ordered (ITL-1281): the position is the argument index.
3. **Reducing** — many→one ops (`Batch`, `GroupBy`). Data columns become `list[T]`; `Batch`
   makes every user tag `list[T]` and keeps it a tag, while `GroupBy` keeps its scalar keys and
   drops every other user tag (ITL-1070). No tag ever moves to the data group. Source-info
   columns become `list[str]` with one element per member. System
   tag columns must stay **scalar**, because `entry_id_preimage`
   (`core/row_ids.py`) hashes them directly to derive a row's entry id. They fold
   to a deterministic digest via `arrow_utils.fold_system_tag_values` and their column name
   gains `::{pipeline_hash}` — a blend of rules 2 and 3.

   The fold is SHA-based (one helper for both system tags: the SHA-256 of the canonical JSON
   member list after the operation's label, `batch_v1:<hex>` / `group_v1:<hex>`, each label
   defined beside its operation; ITL-1154) and so is stable across processes. Never use `hash()` or a set-based construction there: the digest
   becomes a cache key, so a per-process value would look correct in a single-process test and
   miss the cache on every new driver run.

### Schema types and ColumnConfig

`Schema` (`types/__init__.py`) — immutable `Mapping[str, DataType]` with `optional_fields` support.
`output_schema()` always returns `(tag_schema, data_schema)` as a tuple of Schemas.

`ColumnConfig` (`types/__init__.py`) — frozen dataclass controlling which column groups are included.
Fields: `meta`, `context`, `source`, `system_tags`, `content_hash`, `sort_by_tags`.
Normalize via `ColumnConfig.handle_config(columns, all_info)` at the top of `output_schema()`
and `as_table()` methods. `all_info=True` sets everything to True.

### Key patterns

- **Imports: direct, or `LazyModule` only for a module `import orcapod` does not load**
  (developer, November 22, 2026, ITL-1349). Every attribute read through a `LazyModule` is
  a `__getattr__` call (42.9 million in one warm workshop-scale `job.run()`), so a module
  that `import orcapod` loads anyway (pyarrow, `pyarrow.compute`, polars, numpy, pandas,
  asyncio) is imported directly: `import pyarrow as pa`. `LazyModule` (in an
  `if TYPE_CHECKING:` / `else:` block at module level) stays only for a module a plain
  `import orcapod` never loads (networkx, deltalake, `pyarrow.fs`, `pyarrow.dataset`, git)
  and for the optional extras (psycopg, ray, spiral).
  `tests/test_utils/test_lazy_module_use.py` checks it.
- **Argument symmetry** — `structural_argument_symmetry(streams)` describes the occurrences
  in a structural identity. A commutative `SymmetricGroup` sorts hashes and keeps repeats.
  A tuple preserves argument order. Content hashes use the resulting pipeline hash
  and the source chain. System-tag suffixes use the same structural digest as stored
  table paths (ITL-1590).
- **`StaticOutputPod.process()` → `DynamicPodStream`** — wraps `static_process()` output
  with timestamp-based staleness detection and automatic recomputation.
- **Source delegation** — CSVSource, DictSource, etc. all create an internal
  `ArrowTableSource` and delegate every method to it.

### Schemas are hashed as Arrow schemas

Developer, November 18, 2026 (ITL-640; option B): a schema enters every identity as its Arrow
schema, large-normalized, hashed by the one function `StarfixArrowHasher.hash_schema`
(label `arrow_schema_v1`, `ARROW_SCHEMA_HASH_LABEL`), never as Python types. The places: a
source's pipeline and content identity and an input slot's
(`schema_utils.arrow_schema_identity`: the tag and data schemas hashed apart, as nested
`ContentHash` objects), the system-tag column names (`compute_schema_hash`, the semantic hash
of that pair, bare hex) and the output schema in a function's `uri` (the converter's Arrow
schema of the declared outputs, fed as a one-schema tuple, bare hex). `output_schema()` still
reports Python types; a function's INPUT check stays at the Python level; a function's input
types are in no schema hash.

- Which Arrow schema: a source's or node's typed zero-row table (never computed from rows),
  cached per source (`RootSource.arrow_schemas`); a `DerivedSource` takes its origin's and
  refuses a stored read of another type (top-level nullability aside); a `CachedSource` its
  source's, and refuses a cache read of another type by the same rule
  (`schema_utils.stored_type_mismatch`); a slot made from a stream, that stream's (`SourceNodeBase.arrow_schemas`); a
  saved job writes each slot's own Arrow types and a load rebuilds them; an unbound slot with
  known Arrow types types its zero-row table from them; a loaded function node types its
  zero-row output from its saved Arrow text.
- Declared Python types mean one Arrow type each, the converter's (`int` is `int64`,
  `datetime` is `timestamp[us, tz=UTC]`): a hand-declared slot, an unbound `SourceProxy`, a
  `PollingSource` whose `impl.schema()` returns a Python `Schema`. A source, slot or batch of
  another Arrow type is refused (bind: `SourceSpecMismatchError`; a polled batch:
  `SchemaInconsistencyError` before commit), never converted. The remedy is declaring in
  Arrow: `SourceNode(name, tag_schema=pa.schema(...), data_schema=pa.schema(...))`,
  `impl.schema()` returning a `pa.Schema`. Never loosen this.
- `hash_schema` ignores column order, large/non-large, list item field names, dictionary
  encoding and field metadata other than `ARROW:extension:*`; it tells apart width, sign,
  nullability at every depth, timestamp unit and zone, decimal precision, date types,
  fixed-size against plain lists, struct fields, and a logical type's whole identifier.
- `hash_schema` hashes the DECLARED schema (developer, November 21, 2026, ITL-640, option
  (a)): every logical type, live, in metadata (IPC) form or unregistered in the process, is
  first brought to its storage form, its storage type with its identifier as
  `ARROW:extension:*` field metadata, at any depth (`canonical_form.storage_form_schema`,
  applied by `hash_schema` itself). No value-handler rewrite, no registry lookup: the
  identifier pins how the values are hashed. `hash_table` is unchanged and a separate
  procedure; never rely on `hash_schema(t.schema)` being the schema inside `hash_table(t)`.
  The saved-schema writer writes the storage form; an Arrow declaration and a saved schema
  read back take `declaration_form_schema`: a top-level logical type live, a nested one
  (inside a plain list, struct or map) always in the storage form, never a nested live
  extension type (Arrow cannot build an empty table of one). The tests enumerate every
  registered logical type from the converter (`test_schema_hash_storage_form.py`).

### Arrow types

Governing principle (developer, November 9, 2026): minimize convenient inference and hold to
complete predictability, even when that is more tedious for the user; explicit type conversion
is always preferred over implicit coercion. So an operator never widens, promotes or picks a
side when its inputs' types disagree; a result's type never depends on data values, argument
order or the path the data took; and inferring a type from Python values is a last resort for
when no type is known.

Large variants everywhere (developer, November 14, 2026, ITL-1122): every column of every table
Orcapod presents or stores has its string, binary and list types in their large variants
(`large_string`, `large_binary`, `large_list`, recursively), for every supported Arrow type, with
no exception: a user's own Arrow table (`ArrowTableSource`, a raw `ArrowTableStream`) and an
explicit Arrow `schema=` / `data_schema=` are normalized too. The one place is
`ArrowTableStream.__init__` (`arrow_utils.normalize_table_to_large_types(table, keep_null=True)`),
where every source and every operator result becomes a stream; never add a per-source or
per-operator normalization. Names, nullability (top level and nested), field metadata, widths and
logical (extension) types are untouched, and large and non-large variants hash identically, so no
hash or default source id moves. Not covered: what is inside a library value (numpy, pandas,
polars, torch) keeps its library's own distinction. `list_view` and `large_list_view` are not
supported (ITL-1129), and neither is a union (dense or sparse) or a run-end-encoded type: a
source and a raw `ArrowTableStream` refuse a column whose type is or contains one when they
are built (developer, November 21, 2026, ITL-640, for unions and list views; run-end-encoded
by the same rule, the coordinator the same day: one rule for every type the schema hash
rejects. A stream's identity is its Arrow schema hash, which cannot hold them; a raw stream
used to hold them as given). One rule beside the dictionary refusal,
`schema_utils.schema_hash_rejected_columns` with `schema_hash_rejected_columns_error`
(`InputValidationError` naming each column with its role and type), applied by
`ArrowTableStream.__init__` and first by `SourceStreamBuilder.build`; the rejected kinds are
one constant, `SCHEMA_HASH_REJECTED_KINDS`, checked by a test against starfix's public schema
hash.

Dictionary-encoded columns are refused, tags and data alike (developer, November 18, 2026,
ITL-1264: "Say it is not currently supported in orcapod. We MAY support but not immediately in
the plan"; November 19, 2026, ITL-1277: "safe default, though could be inconvenient, is to
reject working with it"). Every column of a stream (tag, data-tag, data, and Orcapod's own
system-tag, source-info, context and meta columns, which only a hand-built table could encode)
whose Arrow type is, or contains, a dictionary (list, list-view or fixed-size list item, struct
child, map key or item, run-end-encoded values, extension storage) raises `InputValidationError` naming each such
column with its role, its type and its decoded type (`arrow_utils.decode_dictionaries`), then
the pyarrow and polars ways to decode. One rule, `schema_utils.dictionary_columns` with
`schema_utils.dictionary_columns_error`, applied by `ArrowTableStream.__init__` (every source
and operator result) and first by `SourceStreamBuilder.build` (before the key columns and the
hash); never check it elsewhere. A library value in a cell (a pandas or polars data frame with
a categorical column) is an extension column, not a dictionary, and is accepted. Supporting
dictionary columns later is ITL-1277.

Respect the Arrow types the inputs already have, normalized to their large variants (developer,
November 10, 2026: large and non-large variants hash identically, so always normalize to large
for consistency). Infer an Arrow type from Python values only when no Arrow type is known, and
then through the data context's type converter — never call `pa.array(values)` /
`pa.Table.from_pylist(rows)` without a type for a column whose input type is known, because
inference widens `int8` to `int64`, `float32` to `double`, and takes decimal precision from the
data. The rules:

- **An explicit CSV schema is read as declared** (developer, November 21, 2026, ITL-1322):
  `CSVSource(schema=...)` parses each cell's text as its column's declared type
  (`csv_source._read_declared`), never infers a type and casts afterwards: `007` under a string
  type stays `"007"`, and a cell that is not a value of its type raises naming the column. The
  schema names every column of the file, in order. Nulls (option C; the class is decided once,
  `_is_text_like`): in a text-like column (string or binary of any width, or a logical type
  stored as one) only an unquoted empty field is null (a quoted `""` is empty, `NA` is text); in
  any other column pyarrow's null markers are null. A finite value too large for its float type
  raises; a spelled infinity is kept. `float16` and `decimal256` are read as text and cast with a
  checked cast; a type the reader cannot parse, and a nested type, are refused naming the
  column. Every parse reads one in-memory snapshot of the file.
- **The Arrow schema is never computed** (developer, November 13, 2026, ITL-912): "Generally
  Orcapod should never have to compute anything to get the arrow schema, all function pods and
  operator pods can deterministically derive the output stream schema from the input stream
  schemas, and ultimately no source can be created without having schema specified somehow."
  A table with no rows (before a run, after `clear_cache()`, a zero-row result or input) has
  exactly the types of the rows: get it from `streams/base.typed_zero_row_table`, never from
  the Python schema (except when a stream cannot type itself without rows: an unbound input or a
  `PollingSource` not yet polled, ITL-1089, which fall back to the declared schema), and never by
  computing, reading or polling a row or calling a function.
  An operator's is its result over its inputs' zero-row tables; a function pod's is the
  input's tags plus the declared outputs (`function_zero_row_table`); a source's is the table
  or schema it holds. A new stream kind implements `_typed_zero_row_table`. A head with no
  rows is built in one place, `StreamBase._head_without_rows`, from the stream's
  `_zero_row_table(config)`, which equals `as_table(columns=config)` with no rows; a kind
  whose `as_table` shapes its table its own way overrides `_zero_row_table` with that shaping.
  The zero-row table has the populated table's columns in the populated order too (ITL-1131).
  A table built from rows (and a node's or operator input's table with no rows) is in row
  order, user tags, system tags, data, source info, stated once in
  `StaticOutputOperatorPod._in_row_order`; a node that keeps a run with no rows keeps
  `_zero_rows_in_row_order`, and an operator's own empty result built from its input
  goes through `_as_row_built_table`. An operator node keeps and stores the row order on every
  path (`_kept_output`: a job run, sync or async, and `node.run()` on its own; ITL-1133),
  and reads a stored operator cache in row order (`_in_row_order_on_read`). Never change
  the order of any other populated table: stored tables depend on it.
- **Data-tags come first among the data columns** (developer, November 17, 2026, ITL-1205):
  a stream lists its data-tags first in its data keys and data schema, in tag order, then
  its other data columns in table order. A table built from rows lays a data-tag out among
  the tags, so this is every row's order, on every path. `ArrowTableStream` applies it to
  its keys (its table keeps its column order) and every operator's prediction applies it
  through `data_tags.data_tags_first`. No hash of a stream, schema, row or table depends on
  the order of a stream's columns, so the order moves none; a library value's own hash (a
  polars or pandas DataFrame in a cell) does include that value's column order.
- **Type strictness** (developer, November 10, 2026): Orcapod is type strict. It never
  expands or converts a type implicitly; the only exception is normalization to large variants.
  Inputs that disagree on a column's type are an error naming the column and both types, on
  every execution path (sync and async).
  Something that used to complete may be changed to a refusal when the behaviour that let it complete was erroneous: a result reached through a bug (a silently changed type, a value that is not what it claims to be) is not protected by "nothing that completes may stop completing". The refusal stands until a proper fix exists, and is often the proper permanent answer. (Developer, November 27, 2026.)
  Function-output rule (developer, November 12, 2026): the returned value must be an instance of the declared type, or an exact numeric equivalent; a subclass stands in for its base.
  The output check is a convenience and must stay cheap (developer, December 9, 2026,
  ITL-2132; narrowed by developer decision ITL-2132-NARROW, December 10, 2026). One case
  only takes a fast path (`semantic_types/output_conformance.py`, `_flat_list_passes`):
  a returned value that is itself an exact `list` (`type(value) is list`) with more than
  `ELEMENT_CHECK_LIMIT` (10) elements, declared `list[T]` (optionally `| None`), where `T`
  is an exact builtin scalar (`_FAST_PATH_SCALAR_TYPES`: `bool`, `int`, `float`, `str`,
  `bytes`, optionally `| None`) or a `Literal` whose members are all of an exact builtin
  type whose hash runs no user code (`_LITERAL_SCREEN_CLASS_IDS`: `str`, `int`, `bool`,
  `bytes`, `None`). Its elements are screened at C speed by class identity
  (`set(map(id, map(type, ...)))`, never class equality; no element hashed), a `Literal`
  by class then value in one pass that stops at the first miss. A miss, or any exception,
  runs the full check, so the error and hint are those of a short list. Every other value
  (nested lists, dicts, sets, tuples, subclasses, user classes, logical types, tensors,
  NumPy scalars, dates, any other `Literal`) takes the full check unchanged: nothing a
  full check refuses reaches storage (earlier, broader fast paths let storage truncate
  `1.5` to `1`, merge distinct float keys of a `dict[int, ...]`, and store a raw string
  for a `File`). The walk for converted tensors is unchanged. Widening the fast path is
  ITL-2181, which lists each case as a required test; never widen it without them.
  What is stored for a subclass instance is decided by the logical type of the declared
  class (developer, November 12, 2026, ITL-871): a plain user class is stored as the base
  (the declared class's fields only; subclass-only fields are omitted and do not enter the
  stored row hash), while the tensor type keeps the class (an `nn.Parameter` returned for
  `-> torch.Tensor` is stored, read back and hashed as an `nn.Parameter`).
  Structural classes additionally accept equivalent structural identities. Numeric
  narrowing and unrelated container types require explicit conversion.

- `-> datetime` is an instant, stored as `timestamp[us, tz=UTC]` (developer, November 21,
  2026, ITL-1268; the mapping does not change in data context v1). Every Arrow timestamp
  type reads as `datetime`. One rule stores a Python `datetime` the type converter
  converts (function outputs at any depth, `DictSource` and `ListSource` values; not a
  `DataFrameSource` over a plain dict or list, ITL-1330): `universal_converter.storable_instant`.
  An aware value of any zone is stored as its exact instant (an offset with a part below
  one second is converted to UTC first: Arrow drops that part; any other value is handed to
  Arrow as before, so no stored value moves); a naive value raises `NaiveDatetimeError` (strict policy); a
  value with a part below one microsecond (a `pandas.Timestamp` with nanoseconds) raises
  `SubMicrosecondDatetimeError`, never truncated. A function output shows the error's
  `reason` and `hint` (no value). No unzoned or nanosecond output exists yet (ITL-1325).

- Every output column takes the large-normalized form of its input type
  (`arrow_utils.normalize_to_large_types`: `string` to `large_string`, `binary` to `large_binary`, `list`
  to `large_list`, recursively). Width, nullability and logical (extension) types are never
  changed, so `int8` stays `int8`. Sources refuse Arrow type `null` at any depth, including
  in reserved raw columns. Declare a supported nullable type for missing values.
  Orcapod constructs system tags (ITL-1751). Public source and stream inputs refuse
  columns in the system-tag namespace. Function pod outputs and operator rename targets
  cannot use reserved system column names. Saved source configs that nominate system
  tags are refused before loading a wrapped source or resolving its cache.
  Tables built by operators, sources, row transport
  and storage reads enter through the private Arrow stream factory. It preserves system-tag
  field declarations and requires string values without nulls. Cached source rows also
  require non-nullable fields without metadata, pending ITL-1561.
  Join sorts each row's complete provenance bundles among tied inputs after all operands
  are present, keeping each input's source and record IDs together. The sync table, row
  channel, and record-batch paths use the declared Arrow system-tag types and nullability,
  widening corresponding fields among tied inputs when any declaration is nullable.
  Streams, rows and record batches declare every `_source_*` token field nullable (ITL-1557).
  The top-level flag comes from `arrow_utils.source_info_field` and is independent
  of the token values and of any list item fields. CachedSource writes these fields
  and their record hashes under `sdb_v2`. The operator cache stores and hashes the
  output stream's declared fields under `odb_v4` (ITL-1562, ITL-2237).
  A cached-source table (`sdb_v2`) also stores `__recorded_at`
  (`cached_source.SOURCE_RECORDED_AT_COL`, `timestamp[us, tz=UTC]`, non-nullable; the
  developer's "written-at" column, November 28, 2026, ITL-1396): when the cache wrote the
  row, one time per write. It is appended after the record hashes, so it is in no hash,
  record id or token; every read of the cache drops it (`CachedSource._STORED_ONLY_COLUMNS`);
  a row delivered again is skipped and keeps its first time. Nothing selects by it: it
  exists so that "present the latest" can be offered later without a new layout. A
  `CachedSource` refuses, before anything is written, a delivery holding a row whose
  record id the cache holds under another `_record_hash` (`CachedSourceChangedRowError`,
  `_require_no_changed_rows`): one rule for every wrapped source, key columns or
  position. A positional edit, reorder, insertion or removal is refused when it changes
  the content delivered at a cached position. Rows at new positions are accepted if
  every delivered cached position keeps its content. A cache table that already holds two
  contents for one record id (two writers that both passed the check and both wrote, or
  a table written by hand) is refused on read, with the same error, when the stored
  schema identifies the generated record-id column
  (developer, November 28, 2026: "(b) for now"; `_require_one_content_per_record_id`,
  called by every read of the cache's rows, by the delivery check, by cold or changed
  freshness checks and by `head()` when it holds no rows). A conflict requires different hashes
  for one record id. A source object that holds rows it already read shows them without
  reading the cache again, on a full read and on `head()` alike. An unchanged warm
  freshness check uses the last read and the wrapped source's modified time. The two-writer race
  itself stays open (both can still write). Resolving the case by
  time or another tie-breaker instead of refusing is ITL-1592; never add it here. Tests
  build the state with `tests/test_core/sources/cache_versions.write_outside_the_rule`.
  Each cache validates its delivery before calling the database's append. Nested
  caches use actual database readback. An inner cache can commit its own accepted
  delivery before an enclosing cache refuses a changed row (ITL-1396-CS1).
  The same applies to sibling cached sources: one may write before another refuses.
  A row built by `Data` still gives an untyped null the `large_string` type.
  `PolarsFilter` is the one operator that still round-trips its columns through Polars; it
  casts them back to the normalized input types (`arrow_utils.restore_column_types` and
  `restore_schema_nullability`). The round trip changes values (a `date64` off midnight comes
  back at midnight) and is not fixed (ITL-1296, deferred; developer, November 28, 2026):
  building a `PolarsFilter` issues `PolarsFilterWarning` every time (not once per process; a
  load warns once per saved `PolarsFilter` node, rebuilt or kept read-only; one helper,
  `filters.warn_polars_filter_values`),
  `Filter` is the filter the user documentation shows, and `PolarsFilter` is mentioned there
  only with that warning. Every other operator takes its values from the input's Arrow
  arrays (`take`, a slice, list offsets; `Join`, `SemiJoin`, `MergeJoin` and `GroupBy` give
  Polars only prepared keys and row numbers), so its values are the input's, bit for bit.
  This holds for every operator, also one that passes its rows through unchanged (select,
  map, a no-op filter, `Join`, `SemiJoin`), on a plain stream as inside a job: its result
  is an `ArrowTableStream` (ITL-1122).
- List columns built by `Batch`, `GroupBy` and `MergeJoin` are typed by
  `arrow_utils.aggregated_list_type`:
  `large_list<normalized T>`, or for a logical `T` the logical list type from the type converter
  (it raises, naming the column, if the converter has none; never strip the element to its
  storage type). Source-info list columns are `large_list` of the incoming source-info type:
  `large_list<large_string>` over scalar tokens, one list level deeper for each further
  aggregation (`Batch` or `GroupBy` after `MergeJoin`, `Batch` or `GroupBy` gives
  `large_list<large_list<large_string>>`, ITL-849). An already list-valued data column
  likewise becomes a list of its incoming list type; never flatten it. Zero-row and
  non-empty results have the same types.
- Lists built by an operator are parallel by origin row (developer, November 19, 2026,
  ITL-1281): element `i` of every list of an output row (each data and tag list and its
  source-info list) comes from the same input row. A member order is decided once per output
  row (`Batch`: the input's row order; `GroupBy`: its member order; `MergeJoin`: argument
  order) and every list follows it; never sort one list column on its own values.
- When two inputs give the same column different Arrow types, normalize both: equal proceeds,
  anything else raises `InputValidationError` naming the column and both types — no widening,
  promotion or picking a side. The rule is `arrow_utils.shared_arrow_type`, which takes only the
  two types and returns the shared large type or `None`; the error is raised by
  `core/operators/base.require_shared_arrow_type`, called by `MergeJoin` in
  `binary_static_process` and by `Join` (shared tag keys, sync and async) before the join.
  Keep error wording in the caller, not in the type rule. `output_schema()` exposes only Python
  types, so such disagreements are invisible at graph-build time.
- An operator with its own `async_execute` must yield exactly the rows of its sync path (types,
  nullability, column order, system tags, content hashes). Build output rows from the incoming
  datagrams' Arrow tables (`as_table()`), never from `as_dict()` values, and take the data
  context from those datagrams (`data_context_key`). Add new async operators to
  `tests/test_core/operators/test_async_sync_equivalence.py`.
- Record-batch channels (ITL-1347, ITL-1362; wired into the async batch region, ITL-1845):
  `InputChannel` (`core/streams/record_batch_input.py`) and `OutputChannel`
  (`core/record_batch_channels.py`) carry a stream's rows as Arrow record batches; operators
  see them only through the protocols `RecordBatchInput` / `RecordBatchOutput` of
  `protocols/core_protocols/streams.py` (beside `StreamProtocol`), which imports no concrete
  core module (keep modules interacting through protocols: basedpyright counts local and
  `TYPE_CHECKING` imports as import cycles). A channel owns no description: an input channel
  refers to its stream (`stream.open_channel()`), an output channel to the stream it produces,
  and `OutputChannel.result()` closes it into that stream. The conversions are in one place,
  `core/operators/static_output_pod.py` (`stream_from_batches`, `transport_schema`, and F,
  `_row_built_form`); never build a stream from record batches elsewhere.
  `channel.to_stream()` is the one conversion from an input channel to a stream (a plain
  method that reserves the channel when called and returns the conversion to await; it imports
  the builder inside its body, since the operators sit above the streams): it reads the
  channel to its end (one pass, every read error raised before an operator runs) and rebuilds
  a fixed snapshot through `stream_from_batches`; only an unread channel opened on a stream
  marked `ROW_BUILT_OUTPUT` gives that stream as it is. The flag is set where a complete node
  output in the row-built form is made, and nowhere else: `_as_upstream_stream` (the rows'
  rebuild, F's output, a stored-table output) and the typed zero-row input of
  `_materialize_upstream`; `to_stream()` reads it. An
  operator's record-batch form (`async_execute_batches`, renamed `async_execute` when wired)
  applies its one `static_process` body: per record batch when the class declares `ROW_BY_ROW
  = True` (each output row comes from one input row), otherwise as a barrier over the whole
  input (`to_stream()`); `Batch` with a size has its own form, grouping rows by arrival. A new
  operator whose output rows each come from one input row declares `ROW_BY_ROW`; write no
  other per-operator batch code.
  The async orchestrator's batch region (stage 5a, ITL-1845; `_batch_region`): bound
  snapshot source job nodes (the `StreamBase` default `async_iter_data`, or a source that
  answers `snapshot_batch_streams()`, a required `SourceProtocol` member every source kind
  and wrapper answers for itself: never probe it) and library unary operator job nodes whose
  one input is a region node with declared Arrow types send record batches
  (`async_execute_batches` of `SourceNodeBase` and `OperatorJobNode`, with `main`'s hook
  placement, `LOG`, `REPLAY`, zero-row keep and failure handling). Every other node (joins,
  function, side-effect, held, polling) keeps the row form and gets rows from the boundary
  adapter `_rows_from_batches`, batch by batch, which turns an `UpstreamFailedError` into a
  normal row-channel close. A region producer that fails calls `output.fail(error)`, so its
  readers raise at the failure point and a region `LOG` node never stores a partial
  result; failure selection skips `UpstreamFailedError`. An output channel and its readers
  share one `BatchStreams` (`static_output_pod.py`): the description is derived once per
  channel, never per batch; read it when wiring, inside `shared_zero_row_memo()`.
  A source with its own `async_iter_data` joins only where its batches are read exactly as
  `snapshot_batch_streams` gives them, asked once when the region is decided, before it is
  wired (`SourceJobNode.region_snapshot_batches`; the streams are what it sends), and only
  when one class defines both its `async_iter_data` and its `snapshot_batch_streams`; `None`
  keeps it on main's row route, its own reader; never read it whole in place of that reader. Every region
  output holds its end (`OutputChannel(hold_end=True)`) until its node's work after the last
  batch (kept output, `LOG` store, modified time, end hook) returned; the orchestrator then
  calls `release_end()`, so a failure there reaches readers as `UpstreamFailedError`, never
  as a normal end. A region node that sent no row is collected as the sync route collects
  it (`rows_on_read([], node)`). A source keeps the whole batches of a narrowed whole read
  only when the run collects results (`keep_whole`).
- A Python declaration with a `float32` or `float16` dict key or set element raises
  `NarrowFloatKeyError` (ITL-1591, D16, D25 and D41). Narrowing can turn two distinct
  keys or elements into one stored value and lose an entry. The check in
  `semantic_types/narrow_float_keys.py` reads Python annotations at declaration
  boundaries, including native user-class fields at any depth. A registered custom
  logical type owns its storage. Inferred types and Arrow inputs use their existing
  conversion paths. Plain narrow floats, list elements and dict values are supported.
- The type converter keys synthesized struct classes by the large-normalized struct, so
  `struct<b: string>` and `struct<b: large_string>` are one Python type (a workaround,
  `TODO(ITL-841)`).
- Data context v1 gives nested fields produced from Python declarations implicit nullability
  (developer, November 28, 2026, ITL-445/ITL-842). For example, `list[int]` and
  `list[int | None]` give the same Arrow type. Sources, datagrams and function inputs can
  carry a nested null where the codec supports it. A function checks nested values against
  each declared output type, using the explicit `output_schema` for that output when
  specified and the return annotation otherwise. A plain `T` at any depth refuses `None`.
  Top-level flags distinguish T from T | None. An explicit nested Arrow flag is
  kept as declared and enters the Arrow schema hash. Strict checking of Python input
  annotations at nested positions is a later opt-in (ITL-1584).
- `normalize_to_large_types` changes layouts only: every nested field (list items, struct
  children, map keys and items) keeps its name, nullability and metadata, so it never changes
  a schema or value hash. Never rebuild a nested type as `pa.large_list(element_type)`, which
  drops the item's non-null flag.

### Important implementation details

- `ArrowTableSource.__init__` raises `ValueError` if any `tag_columns` are not in the table.
- The pipeline determines every node's schema; a bound source never changes it (developer,
  November 14, 2026, ITL-1112). No accepted bind changes any node's stored path or the
  columns of any node's or stored table (names, tag or data roles, types, nullable flags,
  system-tag column names); only values differ. Column order is not part of it: matching a
  source to a slot, columns match by name within the tag group and within the data group,
  and their order never decides acceptance (developer, November 14, 2026). Do not reorder
  columns without a reason. `SourceNodeBase.validate` is the one check, used by
  `PipelineJob.bind`, the `bound_source` setter (and `SourceJobNode.__init__`) and
  `PipelineJob.load`: per column the declared Python type (structural classes of one identity
  are one type, `equivalent_hints`), or `T` where the slot declares `T | None`, AND the slot's
  Arrow type, compared by `hash_schema`, with only a top-level non-null column accepted where
  the slot's is nullable (nested nullability exact; ITL-640); and exactly
  one source-id (`str`) and one record-id (`str`) system-tag column, no other. Anything
  else raises `SourceSpecMismatchError` before anything is bound. The
  source's rows are given as the declared schema at one place, `_DeclaredForm` (nullable
  fields over the same arrays; the system-tag column NAMES of the declared schema hash,
  taken from the source's own pair by prefix, the VALUES the source's own; as a stable
  convenience, not a guarantee, the declared column order, source id before record id). A
  difference in Arrow width only (`int32` against `int64`) is refused (ITL-949, resolved by
  ITL-640); never loosen this for timestamps or widths: a declared Python type means one
  Arrow type, and the remedy is declaring the slot from the source or in Arrow. A source whose system-tag columns
  are not exactly one source-id and one record-id column (a joined or merged stream, a raw
  stream with none) is refused by the same check (developer, November 14, 2026, ITL-1126);
  binding one properly is ITL-1127. That includes a pipeline's input: `Pipeline.compile`
  binds each leaf through `SourceJobNode.from_stream`, so a pipeline built directly over a
  raw `ArrowTableStream` is refused (developer, November 14, 2026; wrap the table as a
  source). Never pass a bound stream's own system tags through.
- A source id is the source's name (developer, November 11, 2026; ITL-957; every source,
  November 15, 2026, ITL-1154), and every source id is `<kind>_v<N>:<name>` (developer,
  November 23, 2026, ITL-1425). The kind part names the kind and implementation version that
  read the data: the class's `SOURCE_KIND`, which is also its config type key (`arrow_table`,
  `dict`, `list`, `data_frame`, `derived`, `csv`, `delta_table`, `sqlite_table`,
  `postgresql_table`, `db_table`, `spiraldb_table`, `polling_source`, `cached`), and its
  `SOURCE_VERSION`, declared beside it on every class (all start at 1). Orcapod always adds
  the kind part, to a given name as to a default: a `source_id` the user gives is the
  **name**, used exactly as given (`units` read by Delta v1 is `delta_table_v1:units`). A
  given name that starts like an id of a registered kind (`delta_table_v1:units`) is accepted
  as the name, nested, with `SourceNameWarning`; never refused. The id is built only by
  `source_ids.build_source_id` and parsed only by `source_ids.parse_source_id` (split at the
  first `:`; the kind part never holds `:`, the name may). Bump a kind's version when a row
  read before a change could read differently after it (other values, Arrow types or record
  id). The provisional `DerivedSource` is an exception. It retains `derived_v1` when its
  default record IDs move from positional IDs to folded upstream lineage (ITL-1564).
  A saved config holds `source_name`, `source_name_given` (given or default:
  read back, never guessed, by `RootSource._from_saved_name`) and `source_version` apart (the kind is
  `source_type`); loaded where the class declares another version, the source has the
  installed version's id (`SourceVersionWarning`), never a rewritten one. A slot (a
  `job.nodes` and `bind` key) is named by the source's name, not its full id, and two
  different sources with one name are refused in a job (`SourceSlotNameCollisionError`,
  `pipeline/base._refuse_sources_sharing_a_slot_name`). A `CachedSource` presents its
  wrapped source's id and refuses, when the cache is first read or checked and before the
  wrapped source is checked or read, a cache table whose rows name
  another id (`CachedSourceIdMismatchError`; once found, no wrapped row is read or returned
  and nothing written; building the wrapped source on load may read it; never a silent
  move to another path); a
  `SourceProxy` the saved id (rebuilt from the saved name fields, or the `full_source_id`
  identity field). A legacy config (`source_id`, no `source_name`) is refused, also nested,
  by `PipelineJob.load`. The name-shaped-like-an-id warning is for a given name only, not a
  default location. Tokens,
  system tags and `source_id` show the full id; a record id never holds the source id. A
  job-backed derivation takes the job path from PipelineJob.name, joining its components with
  `/`. A missing or empty name or a component containing `/` or `:` requires an explicit
  source_id. The database location does not enter the id (ITL-1564).
  A default name built from a hash is `<algorithm label>:<hex>`, built
  only by `core/sources/source_ids.hash_source_name` (an in-memory source hashes its table as
  given; `hash_in_key_order=True`, refused without key columns or with a `source_id`, hashes
  it sorted by the key columns in key order, `arrow_utils.key_row_order`, an Arrow sort after
  the keys are validated, rows presented as given; developer, November 21, 2026, ITL-1272);
  one built from where the data lives is
  the location, built only by `location_source_name`: `csv_v1:<path as passed>`,
  `delta_table_v1:<path or URI as passed>`, `sqlite_table_v1:<db path as passed>:main.<table>`,
  `postgresql_table_v1:<host>:<port>/<database>.<schema>.<table>` (the server the connection
  reached, as libpq reports it: a host name lower-cased, an IPv6 address bracketed and
  exploded, a socket directory as given, the port always a number; parameters naming several
  servers, or a host beside a `hostaddr` that is not that address, give no default;
  developer, November 18, 2026, ITL-1267),
  `spiraldb_table_v1:<project>.<dataset>.<table>@<table id>` (developer, November 16, 2026); a
  location whose parts hold their separator has no default (`source_ids.joined_location`). A
  `DBTableSource` used directly (a generic connector, no database address) has no default:
  it requires a `source_id` (developer, November 16, 2026). `::`
  is refused in every source id, given or default, and in every column name
  (`schema_utils.require_names_without_separator`), as are an empty source id, a source id ending
  with `:` and a column name starting with one, so a source-info token splits at its first and last `::`. Key columns (developer, November 16, 2026, ITL-1154): every source accepts
  `record_id_columns` (a name or several, in key order; `()` asks for the position).
  Defaults: database tables and SpiralDB, the primary key (a database table without one is
  refused); in-memory, CSV and Delta, the position; `PollingSource` requires key columns. A
  key value is a string, an integer, a boolean, a timestamp or a date (the last two as
  ISO-8601 text, four-digit years: a value outside years 1 to 9999 is refused); any other type,
  a null key, a repeated key and an unordered collection of key columns (a set) are refused
  when the source is built, and a `PollingSource` refuses a key an earlier batch already
  holds. Never format one by hand, and
  never write a label as a literal; a new root source declares `SOURCE_KIND` and
  `SOURCE_VERSION` and builds its default name with one of the two. `PollingSource` hashes
  `impl.identity()`, never its `repr`, and its identity holds its source id (ITL-1425).
  `node.stored_source()` gives no id of its own; it takes the `DerivedSource` default. The
  origin's source id is never written into a default id. `SourceStreamBuilder.build` needs
  the kind part (`kind_part`) and takes the name (`source_name`) or makes the hash default.
- `ArrowTableStream` requires at least one data column; raises `ValueError` otherwise.
- A job node shows its current run. `node.stored_source()` reads the most recent readable
  stored row for each lineage (ITL-1564). After a run, a `FunctionJobNode` returns exactly
  the rows of that run's inputs, sync or async (ITL-1093). Before a run in this process (a
  fresh or loaded job), after a run that raised, after `clear_cache()`, and while stale, every
  function and operator job node reads empty (zero typed rows; `head()` is `not_computed` and
  points to `run()` and `stored_source()`), in every cache mode: no read touches the database. A
  never-run or cleared node has no modified time, so it is stale; a job node is stale also
  when any function or operator job node it depends on is (`core/nodes/staleness.py`), and a
  `SourceJobNode` is modified when it is bound or its bound source is. A run skips inputs
  whose entry is already stored. A loaded operator's stored view raises when its run's rows
  cannot be named (ITL-1043). `job.run(load_only=True)` computes nothing and writes nothing: function nodes
  load their own stored entries for this run's inputs and skip (and count) the others,
  operators run without storing, side-effect nodes pass rows on undelivered.
  A job node's `run(*, load_only=False)` is state-driven: a node that holds a completed,
  non-stale run (for a full run: not load-only, nor anything above it) runs nothing;
  otherwise its non-current dependencies run first, each once, on the sync orchestrator
  (`pipeline/node_run.py`), and the run commits as `job.run()` does. A failed end-of-run
  commit clears only the nodes that ran; nodes it held keep their earlier run. A load-only run's rows have status
  `loaded_only`. Only job nodes' `run()` takes an argument (`load_only`).
  A full `PipelineJob.load` restores available function pods. A read-only function
  node replays stored results and refuses a full run when an input needs computation.
  `job.run()`/`run_async()` use the same state rule and plan (`node_run.plan_run`): a current node is
  held (not run; its rows feed its successors, both orchestrators take held rows), sources
  are read only for nodes that run, a failed end-of-run commit clears only the nodes that ran,
  and the summary reports held nodes (`NodeRunSummary.held`). REPLAY replays every logged run
  of its key (ITL-1098).
- A run checks its sources first (developer, November 14, 2026, ITL-1102). `job.run()`,
  `run_async()` and a job node's `run()` (load-only too) call `check_for_new_data()` once on
  each source feeding them (`node_run.check_sources`) before the state rule judges any node;
  `head()` and the preview never do. A source that finds new data takes it in and moves its
  modified time to NOW (never to a time the data reports, such as a cursor's `modified_at`);
  one that finds nothing moves nothing. A `CachedSourceChangedRowError` fails the run
  (ITL-1396). Any other failing check warns once
  (`SourceCheckFailedWarning`), keeps the source's data and modified time, lists the source
  in `RunSummary.unchecked_sources`, and the run proceeds (a `PollingSource` a run reads
  is polled again by that read, and a failing poll raises: ITL-1139). A `SourceJobNode`'s `run()` checks
  too; a bare source's `run()` never does. A source over another (`CachedSource`, `DerivedSource`)
  reads it again when its modified time moved since the last read, never on what the
  inner check returned (another wrapper may have taken the change), and records that time
  only after the read succeeded. Without key columns a row's record id is its position: a
  change of row order is a change; with one, only content counts
  (`reload.same_rows(..., ordered=)`, decided by the caller; in doubt, order counts).
- A restriction is not an operator (developer, November 17, 2026, ITL-1218). It is attached
  to a source, chooses which of its rows flow, and changes no row, schema, DAG node or
  identity: `content_hash`, `pipeline_hash`, `source_id`, schema, system-tag column names and
  every row's record id equal the unrestricted source's (a positional record id is never
  renumbered). Selecting rows as part of what a pipeline computes is an operator
  (`SemiJoin`, `PolarsFilter`). The conditions are one public class, `orcapod.types.Condition`
  (defined in `types/condition.py`; developer, November 18, 2026): row conditions only, no limit, no source, in no hash; a
  future in-pipeline filter operator is to take the same class (its identity then: ITL-1265).
  Its factory `Condition.of(mapping=None, /, **columns)` takes `where()`'s arguments and does
  every check that needs no table (`None`, a value not exactly `bool`/`int`/`float`/`str`/
  `bytes`/`datetime`/`date`, mapping against keyword); `combined` adds two and refuses a
  contradiction; equality is by value, order-free, exact types, floats as Orcapod matches them
  (0.0 equals -0.0, NaN equals NaN), an aware datetime by its instant (`fold` counts, zones do
  not; never Python's `==`, which ignores `fold` within one tzinfo), with a consistent hash.
  That equality decides whether two restrictions are one, never which rows a source returns:
  a condition is pushed down as `column == value` and the table system's equality decides
  (developer, November 19, 2026: an infinity or a zero is accepted, pushed down and
  documented, never filtered on the client; a NaN or infinite value is saved as
  `{"float": "nan" | "inf" | "-inf"}`). For now, SpiralDB where refuses equality to -0.0 or a NaN
  (developer, November 27, 2026), checked on the arguments as given, before merging. SpiralDB
  matches them by their bits, so the rows read would depend on which of two equal values was
  kept. Float ranges are also refused for now (ITL-1477). Revisit the float refusals in
  ITL-1480. The condition has `text()`/`str` and
  `to_config`/`from_config` (the saved `where` mapping). Internally terms (column, operator,
  value), including equalities and supported ranges. Never add a second
  restriction class: a limit stays the source's own (`limit=`). Today only
  `SpiralDBTableSource.where(mapping=None, /, **columns)` exists: `Condition.of`, then the
  source checks it against its table (unknown column, the column's exact Python type and
  Arrow range, no conversion) and combines it with `where=`'s, applied by SpiralDB in the
  scan. `where()` is `_copy()` then `_apply_restriction()` in place on the copy, the future
  public `copy()` and `apply_restriction()`; other source kinds and `limit()` are ITL-1219.
  `PollingSource.where(...)` (ITL-2254) takes the same conditions (`where_condition` in
  `types/condition.py`, `check_restriction` against the declared schema, which it
  requires) and matches every polled batch exactly in Orcapod (`filter_mask.filter_table`,
  tuple memberships included) before its rows are committed; every polled key is still
  recorded, so a repeated key is refused in a non-matching row too.
  A source states its restriction through two read-only members of `SourceProtocol`,
  `condition` (the empty `Condition` when it reads every row) and `row_limit` (`None`
  for none): `RootSource` answers the defaults, `SpiralDBTableSource` its own, and a
  source over another (`CachedSource`, `SourceProxy`) answers for itself only
  (developer, November 20, 2026: `StreamProtocol` gets them when restrictions reach
  general streams, ITL-1219). Every rule that reads them is in one module,
  `pipeline/restrictions.py`, typed, never probing a private attribute.
  `RunSummary` records each restricted source by slot: `conditions` (slot to `Condition`),
  `limits` (slot to limit), `restricted_source_ids` (every such slot), filled by one walk;
  the saved job keeps `where` and `limit` in the source config. A slot's new restriction need not
  match its previous one (bind does not compare the two), but `bind` refuses, before replacing
  any binding, a bind after which two slots would read one source identity under different
  restrictions (below). A job run over a restricted source feeding `GroupBy`, `Batch` or `MergeJoin` issues one `RestrictedAggregationWarning`.
  Each source content hash belongs to one source object per pipeline or job
  (ITL-1469). Capture, compile, binding through either API, loading and running
  check the sources the graph reads. A slot binding replaces its former source.
  A job accepts new steps only while every slot holds the exact source object
  it held when that slot was first compiled. A slot originally compiled unbound
  must be unbound. Rebinding or unbinding a slot blocks recording until all
  original bindings are restored. InconsistentSourceError names the changed
  slots. Restore the original bindings or build a new job. A job can compile
  and run with its replacement bindings. ITL-1559 tracks capture after rebinding.
  As a stopgap pending ITL-1559, a job refuses another job's or a standalone
  SourceJobNode, including through prebuilt streams. Its bound_source can change
  even if currently unbound. Pass the source itself, or use node.stored_source()
  for another job's stored results. The job's own slots are allowed with their
  original bindings. A schema-only SourceNode declares a new unbound slot.
  The ITL-1559 stopgap also refuses prebuilt streams over the job's own slots.
  Build the step inside the job from the slot, or pass the source itself.
  A slot binding must be independent of every bindable slot and every node
  of its own job, including through stored-result sources and other wrappers
  (ITL-1559). Binding, direct reads, and both job and node runs (including
  load-only) report a dependency as SourceSpecMismatchError. Pass the
  underlying source or use another job's node.stored_source() for stored results.
  A stored-result source still uses its origin's schema and keys. Binding checks
  follow the origin's inputs through other jobs and refuse cycles, naming the
  slots involved. A one-way stored-result binding stays supported.
  Call where() once and reuse the resulting object. A source object conflict
  raises InconsistentSourceError before the separate restriction check, which
  can see restrictions beneath wrappers.
  A pipeline keeps one restriction (or none) per source identity (a restriction leaves the
  identity unchanged), so one table restricted two ways (or with and without a restriction) in
  one pipeline is refused (`restrictions.require_one_restriction`, over the sources the streams
  read now, `sources_read`; nothing is remembered between checks, since a rebound slot changes
  what they read) at capture, at compile, by `bind` before it binds and at the start of every
  run (`refuse_restriction_conflicts`), whatever streams lead there: projections, operator
  chains, streams built before the capture. A bind's walk matches the job's own slots by object
  (`Rebinding`), never by name. `RunSummary` keeps one condition and one limit per slot (ITL-1293).
  Capture and restriction checks follow job bindings and the live_source_inputs
  declared by wrappers. A wrapper over stored results ends this walk. Source
  registration uses the wrapper itself and its content hash.
  A `CachedSource`
  over a restricted source is refused at construction (a cache is kept under the table's
  identity; developer, November 18, 2026), and so is an operator job node that caches (`LOG` or
  `REPLAY`) over a restricted source (developer, November 19, 2026: its cache is kept under the
  node's identity): `restrictions.refuse_restricted_operator_cache(s)`, called where the cache mode
  is attached, by `bind` before it binds, before a job distributes its databases, by the
  `upstreams` setter, by `execute` (on the streams it is handed) and `async_execute`, and at
  the start of `job.run()`, `run_async()` and a job node's `run()`, before any source is
  checked or anything computed or written; a new way to run or rewire a caching operator node
  calls it too (it reads the node's public `cache_mode`). `CacheMode.OFF` and function nodes
  are not concerned. The refusal is for now: how an operator node logs and replays is to be
  redesigned to load its cache and then apply the restriction (`TODO(ITL-1219)`).
- Empty data → `ArrowTableSource` raises `ValueError("Table is empty")`.
- An observer only watches (developer, November 22, 2026, ITL-1369): an observer or callback
  that changes the job, its nodes or its bound sources during a run is unsupported; what the
  run then does is undefined and is not part of the equality with `main`. Preventing it (a
  guard, then a read-only view) is ITL-1369; never chase a case that needs such a change.
- A side-effect job node delivers only when it runs (developer, November 13, 2026, ITL-1091):
  `job.run()`, `node.run()` (state-driven, ITL-1095: a node holding a current run delivers
  nothing, so `clear_cache()` it first to deliver again; otherwise the job run's work for that
  node: with `track_completion` only what the invocation log does not record, without it every
  row), `execute`, `async_execute`; a load-only run delivers nothing. Every read (`iter_data`, `as_table`, dataframes, `flow`, `head`, preview, a
  downstream node's read) returns the rows its last run in this process passed on, held in
  memory (`SideEffectJobNode._held_rows`), and delivers nothing; with none (no run, a run that
  raised, or stale by `is_stale`) a read returns zero rows. Never route a job node's read to
  the standalone delivery path. The standalone `SideEffectPodStream` still delivers on every
  consuming read (`iter_data`, `as_table`, dataframes, `flow`, `run`); its `head()` and
  preview deliver nothing.
- `DerivedSource` over a job node with nothing stored → presents zero rows with the origin's columns
  (no computed records; no error), in the plain form and with `tags_as_data`.
- Join requires non-overlapping data columns; raises `InputValidationError` on collision.
- `Rejoin` (provisional, developer, November 21, 2026, ITL-1336) is the operator a diamond
  (one stream split into branches, then put back together) is expected to use; `Join` is
  unchanged and still extends every input's system-tag names. Rejoin keeps the system-tag
  columns unchanged (a result row has its origin row's provenance): every input that states
  its system-tag columns states the same ones (a branch through `Join`, `GroupBy` or `Batch`
  is refused); an input that states none is checked on its table when computed. It is an
  inner join on EVERY column its inputs share (developer, November 22, 2026, ITL-1355): the
  system tags, a shared user tag, a shared data-tag's source info and the data context,
  with `Join`'s equality (NaN equals NaN, `-0.0` equals `0.0`); a null system tag matches
  nothing, a null in any other shared column equals a null (on purpose unlike `Join`,
  where a null tag key matches nothing). Rejoin never refuses on what
  rows hold, only on what the inputs' columns show (system-tag names, a shared column's
  Arrow type, disjoint data columns): a row that matches nothing is left out, and rows of
  one origin row that differ in another shared column raise `RejoinDifferingColumnWarning`
  once per operator and set of columns. The warning is computed from the inputs' own rows
  (`_differing_columns`: per shared column, the inputs that have it stacked and counted per
  origin row), never from the rows rejoined so far, which have lost the origin rows an
  earlier input lacks or disagrees on. System tags are assumed unique (no input is refused
  for repeating one); the warning compares repeats by occurrence, and a surplus repeat is
  never compared, so it warns for none (developer, November 22, 2026: no code for it). With
  repeats and three or more inputs the fold is pairwise in the canonical order and a surplus
  repeat left out at one step is not considered again, so which repeats remain can follow
  that order (documented; no order-free N-ary rule for repeats without a design). A
  shared column keeps the values of the first input that has it, in
  the canonical input order (by pipeline hash; equal hashes stay in argument order, which
  only the bits of equal floats can follow). With unique system tags the rows are matched
  on the system tags first, by the same join as before ITL-1355, and the pairs filtered,
  so inputs whose shared columns agree give the same rows in the same order (Polars' join
  order depends on the inputs' sizes: never replace that join). When an input repeats an
  origin row, rows are paired one to one by occurrence number (`_pairs_of_repeated_origins`:
  the k-th with the k-th among rows equal in every shared column, in row order, arrival
  order on the async path), in linear time: never join repeats on the system tags alone,
  which builds their cross product. The result's data
  context is read from its rows (some operators return rows in the default context,
  ITL-1339); a result whose table holds rows of several data contexts keeps each in the
  data context column, while the rows it yields one by one report the stream's one
  context, as for any `ArrowTableStream` (`iter_data`'s limit, not Rejoin's: ITL-1359); N-ary and
  commutative; identity `"Rejoin"`; async is the barrier, which rebuilds each input in its
  rows' data context.
- `Join` and `SemiJoin` give Polars only their key columns and row numbers (ITL-1284): Polars
  decides which rows match, and every output column is taken from the input tables by row
  number (`take`), so every value is the input's, bit for bit (they used to carry every column
  through Polars: a `date64` off midnight came back at midnight, a `decimal256` made Polars
  panic). Keys are prepared in one place, `core/operators/arrow_keys.py` (`polars_ready`: a
  logical type as its storage, a temporal value as its integer, `float16`
  as `float32`, a view as its large variant, `decimal256` as four 64-bit limbs, through lists,
  fixed-size lists and structs; `part_without_rule` says what may reach Polars). A key whose
  type has no rule (a map, an interval, a union, a list view) is refused with
  `InputValidationError` naming the column (`base.require_matchable_key`) on both paths,
  before rows are matched (never at validation, which would derive every input's zero-row
  table on each graph build). `MergeJoin` matches through the same inner join
  (`join._inner_join`), and `GroupBy` imports the same preparation (ITL-1281), its rule
  refusing structs (`part_without_rule(..., structs=False)`).
- `MergeJoin` is ordered, not commutative (developer, November 19, 2026, ITL-1281):
  `MergeJoin()(a, b)` and `MergeJoin()(b, a)` are two operations with two identities
  (`argument_symmetry` is a tuple), and each input's system-tag columns end in its argument
  index. A colliding data column becomes `large_list<T>` holding `[first argument's value,
  second argument's value]` on every row, and its source-info column the two tokens in the same
  order; nothing is sorted and no values are compared, so any value merges (a struct, a logical
  type, a null). The lists are built from the joined Arrow arrays
  (`arrow_utils.aggregated_list_array`), so every value is the input's, bit for bit (a
  `null`-typed column read as rows or on the async path is typed `large_string`, `Data`'s
  null convention: ITL-1319). Colliding
  columns must have identical Python types; inputs whose Arrow types still differ after
  normalization raise `InputValidationError`. `T` is the large-normalized input Arrow type.
- Operators predict their output schema (including system tag column names) without
  performing the actual computation. Verify a prediction against
  `unary_static_process(stream).output_schema(...)`, **not** against `process(...)` (which
  delegates straight back to the pod, making the check circular) and **not** against
  `as_table()` (which legitimately differs: `ArrowTableStream.output_schema` ignores
  `columns.source`, so `_source_*`, `_content_hash`, and `_context_key` appear in the table
  but never in the schema).
- `DropNulls` keeps the rows where every named column (tag or data) is non-null and clears
  the nullable flag of each named field, so `T | None` becomes `T`. Only top-level validity is
  read (not list items, struct children or NaN). Its identity is the sorted tuple of unique
  names. Both paths apply one rule, `DropNulls._narrow_table`: an Arrow validity mask and
  the same arrays re-wrapped under the new field flags, with no Polars round-trip and no cast
  other than large normalization. A named column that is already non-nullable is a no-op.
- `DropNulls()` with no argument (`columns=None`) means every user tag and data column of
  the input (developer, November 12, 2026). The names are resolved from each input
  (`DropNulls._target_columns`: `stream.keys()`, or the row's tag and data keys on the
  async path) and never stored, so its identity is the fixed `("DropNulls", None)`,
  different from any list of names. System-tag, source-info, context and meta columns are
  never included. An explicitly empty collection is not "no argument": it raises `ValueError`.
- `SemiJoin`'s match keys are exactly the names that are tag columns of both inputs
  (developer, November 13, 2026, ITL-1088), from one helper, `SemiJoin._match_keys`, used by
  validation, the sync path and the async path. A shared data column name, or a name that is a
  tag on one side and data on the other, is ignored (by name only); the right input's data
  columns are never read. No shared tag column: every left row is returned. Ignored names
  raise `SemiJoinIgnoredColumnWarning` once per operator and set of names (provisional in
  v0.3: may become an error); the job's async path warns only without validation of the
  current pair. Direct row-channel calls always require `validate_inputs(left, right)`
  for that exact pair.
- `Join`, `MergeJoin` and `SemiJoin` accept a shared TAG key whose types differ only in
  nullability (`T` against `T | None`), because a null key matches nothing (developer,
  November 13, 2026, ITL-829). `Join` and `MergeJoin` give the key `T` when any input has it
  `T`, and `T | None` only when every input has it nullable; `SemiJoin`'s output is the left
  input's schema as it is (its nullability; types in their large variants, ITL-1122). The rule is `core/operators/key_nullability.py`
  (`reconcile_key_nullability` on tag schemas before they are combined, `key_nullable` for the
  Arrow field flag, set by re-wrapping arrays, never by a cast). Equal nullability takes the
  unchanged path; any other type difference, and every data column, behaves as before.
- `GroupBy` requires every column in `by` to be a scalar tag column; it raises
  `InputValidationError` for unknown, data, or list-valued columns (the last usually means the
  stream came from `Batch` — group before batching, not after). Members are sorted by the
  non-key tags in name order (or as `member_order` gives), with the system `record_id` and
  then the source id as tiebreakers (a record id names a row within its source only), so the
  hashed lists are stable across runs. Groups themselves are emitted sorted by their keys in
  name order, so reordered rows yield a byte-identical table when the source has key columns
  (`record_id_columns`). Without them a record id is the row's position: reordering the rows
  changes the folded record ids, and members sharing every tag can swap places.
- `GroupBy`'s output tag columns are its `by` columns, scalar, in the input's tag order; every
  other tag is dropped (ITL-1070; ITL-955 had kept them as `list[T]` tags, never released). The
  dropped tags still order the members, so the data lists are as before. Their values are not
  carried: a step that needs them makes the column data before grouping (at the source, or
  `DerivedSource(tags_as_data=...)`). A list-valued tag of the input (a list-typed source tag)
  can still order members, element by element, nulls last at every depth. A grouped stream grouped again on a coarser key
  orders its members by the first grouping's keys outside the coarser key, then by record id. An opt-in mode that keeps non-key tags is ITL-1071.
- GroupBy never depends on how its input's columns are arranged (developer, November 17,
  2026, ITL-1226). Members are ordered by the non-key tags in name order (each ascending,
  NaN after every number, nulls last), then the record-id and source-id columns; `member_order` (non-key TAG names
  only: a data column, a key, a repeat, a set or an empty list is refused; `"name"` is the
  default; an ordering function is reserved, refused for now) names tags to order by first,
  the rest follow in name order. A member is never ordered by a data value. The keys in `by`
  are kept in name order: their order is not identity, and groups are emitted sorted by them.
  `member_order` enters the identity and config only when given. Every arrangement of the
  input (tag order, data order, table layout, the order of `by`) gives identical values,
  record ids, folds, source-info tokens and hashes; only the output's column order follows
  the input, as presentation. `TagBy`'s identity is its sorted names, and its new tags are
  placed in name order.
- `GroupBy` groups keys by their Arrow value, as the joins match them, except null (developer,
  November 17, 2026, ITL-1234; November 19, 2026, ITL-1250): all rows with a null key form one
  group, and so do all rows with a NaN key; `0.0` equals `-0.0`. It decides which rows group
  and in what order with Polars, never through Python values: one stable sort of a frame of
  the keys (name order), the member-order tags, the record-id and source-id columns
  (`nulls_last`; Polars ties `0.0` with `-0.0` and every NaN, and puts NaN after every number
  and before null), group boundaries by Polars' equality (`rle_id`). Keys that differ below
  Python's precision (`time64[ns]` within a microsecond, `date64` on one day) are separate
  groups. A list-valued tag sorts through `(is_null, value)` pairs at every depth (`_sort_key`:
  Polars puts a null inside a list first). The sort frame only sees prepared columns
  (`arrow_keys.polars_ready`: a logical type as its storage, a temporal value as its integer, `float16` as `float32`, a view as
  its large variant, `decimal256` as four 64-bit limbs, which Polars cannot read (it panics,
  which no caller can catch), every list kind, fixed-size lists included, as a large list
  over its prepared values). What may reach it is one rule, `arrow_keys.part_without_rule(..., structs=False)` (an integer,
  float, decimal, boolean, string, binary, date, time, timestamp, duration or null, through
  logical storage and lists of every kind at every depth; no dictionary, since no stream
  carries one, ITL-1264), checked from
  the schema at validation and from the table when grouping (the async path skips
  validation); anything else is refused, never passed through. The output is built from the input's Arrow table: `take()` in the
  sorted order and list arrays from group offsets (`arrow_utils.aggregated_list_array`, the
  one way an operator builds a list), so every key and list element is a value
  a member holds, bit for bit (`time64[ns]` keeps its nanoseconds, a float32 signaling NaN
  its bits; ITL-1248 for `GroupBy`). The hashes read a float's bits, so a group emits, for
  each float key column (a logical type stored as a float included), its members' value with the smallest bit pattern at the column's own width
  (`0.0` over `-0.0`, a positive NaN over a negative one; a signaling NaN has smaller bits
  than the canonical quiet NaN, so it wins): never the first row's, never chosen by
  `member_order`. Every other key is the group's first member's (equal values are identical).
  Only the system-tag and key source-info folds read Python values, which are text. A user tag
  whose type has no order (a struct or a map, such as a user class or a `dict[K, V]`, an
  interval, a union, a list view) is refused (`InputValidationError`,
  `_refuse_unorderable_tags`), as a key and as a non-key tag (which orders the members): a
  struct has no decided order (developer, November 19, 2026), so drop it before grouping. A
  key that is a list of any kind (a fixed-size list included) is refused as list-valued. `Batch` and `MergeJoin` build their lists from Arrow
  arrays too (ITL-1281). The stance on `0.0`/`-0.0` and NaN for the whole library (match by value, as
  Polars does; show the smallest bit pattern; rewrite nothing) is ITL-1251.
- The presentation order (`arrow_utils.sort_by_tag_columns`: `as_table(columns={"sort_by_tags": True})`,
  `head().sort_by_tags()`, the preview) is ascending by the tags, then the system tags, nulls
  last at every depth: a null list element or struct field after the values beside it, as
  `GroupBy` orders a list and Arrow a struct (ITL-1295). Arrow sorts when it can; for a list
  tag (or a struct holding one) Polars orders the prepared keys only
  (`arrow_keys.polars_key_frame`, `arrow_keys.sort_key`) and the rows are taken from the
  table, so no value passes through Polars. A tag type with no rule (a map, an interval, a
  union, a list view) raises `TypeError` naming the column.
- `Data` source-info values may be `str`, `None`, or `list[...]`, nested to any depth; the
  Arrow and Python types are derived from the value, with `None` mapping to `large_string`.
  That rule has one definition, `arrow_utils.source_info_arrow_type`, and applies only to
  tokens supplied as Python values: `ArrowTableStream.iter_data` hands each row's source info
  to `Data` as Arrow columns, so a type the stream already has is never re-inferred. A
  many→one operator must emit a list for **every** row of a list-valued column: a token
  has no null list at any level (the token-shape rule, ITL-1491), and a stream that
  holds one is refused when it is built. Rows read from a table keep its column type, so
  they always make one table; only rows built from Python values, where a bare `None` is
  typed `large_string` and a list a list, give per-row `as_table()` schemas that diverge.
- Operators that build lists (`Batch`, `GroupBy`, `MergeJoin`) build every list-valued column
  with `arrow_utils.aggregated_list_array` (member values in member order, lists from offsets),
  never from Python values and never `pa.list_(field.type)`. Its type comes from
  `aggregated_list_type`: `large_list` of the large-normalized element, or, because Arrow
  cannot embed an extension type inside a list value field, the logical list type
  (`list[<element>]` from `ListLogicalType`) for a logical element such as a pod annotated
  `-> Path`; the list is built over the element's storage and wrapped.
- Never build an identity or hash input from a type's raw `__module__`, or from
  `repr`/`str`/`inspect.formatannotation` of a type, without going through
  `utils/canonical_type_names.py` (`canonical_module_name`, `canonical_type_name`,
  `stabilize_type_names`). The standard library moves classes between modules across Python
  versions (`pathlib.Path.__module__` is `pathlib._local` on 3.13), so the raw value makes
  hashes differ by interpreter. Private stdlib submodules that already existed on 3.11/3.12
  are frozen in `_LEGACY_PRIVATE_STDLIB_MODULES`; never add a newer one there.
