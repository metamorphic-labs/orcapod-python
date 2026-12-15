# ITL-2245: an OR of ranges on one column in SpiralDB `where()`

Status: decided; implemented on this branch (PR #781). Revised on 2026-12-14 for the developer's decision:
`|` is accepted in a restriction for an OR of ranges on one column, normalised into the same
node `in_ranges` builds (sections 1.2 and 1.3). Every question is decided (section 7). Read on
`main` at b740f9e. It builds on ITL-998 (ranges in `where()`), ITL-1775 (key ranges from
where clauses), ITL-2242 (key-tuple membership, `cols(...).is_in`), ITL-2254
(`PollingSource.where`) and ITL-2259 (the `max_scan_bytes` guard). It also has to fit the open
PR #780 (ITL-2026, key-planned reads after a budget refusal).

## 0. The problem

`SpiralDBTableSource.where()` takes equalities, memberships, ranges, and tuple memberships. All
of them must hold, and the restriction allows one range per column (`check_restriction` refuses
`|`). Some readers need many short windows on a time key, each for its own key prefix: for
example, several hundred stimulus windows for each recording. Today they read one window that
covers all of them, then filter. That moves every row between the windows, and on a table whose
time key comes before the other tuple columns (ITL-2252) the server scans each prefix's whole key
range.

The example used throughout is a generic keyed table:

```
key: (session: str, t: timestamp[us, UTC], unit: int64)    data: value, ...
```

There are a few dozen sessions, millions of rows per session, and windows of a few seconds each,
with hundreds of windows per session.

## 1. User interface

### 1.1 Candidates

**A. The existing `|` on conditions.** No new API:

```python
w = (col("t") >= a1) & (col("t") < b1) | (col("t") >= a2) & (col("t") < b2)
src.where(w)
# per session
w = ((col("session") == "s1") & (col("t") >= a1) & (col("t") < b1)) | (...)  # one clause per window
```

- For: no new builder, and `Filter` already accepts the same tree.
- Against: the restriction has to recognise one shape (an OR of ANDs, each holding at most one
  equality per `by` column and two bounds on one column) inside a general tree, and refuse every
  other shape with a message about shapes. A thousand windows make a deep Python expression, with
  every window spelled as two or three terms in `text()` and in the saved config. Two spellings of
  one set of windows (split differently) are two conditions. Equality of a restriction is
  syntactic, not by the rows it selects.

**B. A new builder for one column: `col(c).in_ranges(ranges, *, by=(), closed=...)`.**

```python
src.where(col("t").in_ranges([(a1, b1), (a2, b2)], closed="left"))
# per session: each row is (session, low, high)
src.where(col("t").in_ranges({("s1", a1, b1), ("s1", a2, b2), ("s2", a3, b3)},
                             by="session", closed="left"))
# per (session, probe), several by columns: rows are (session, probe, low, high)
src.where(col("t").in_ranges(rows, by=("session", "probe"), closed="left"))
# combined with a tuple membership (ITL-2242)
src.where(cols("session", "unit").is_in(pairs),
          col("t").in_ranges(windows, by="session", closed="left"))
```

- For: one node and one place to check, plan, and filter exactly. It matches `cols(...).is_in`:
  a set of rows, with the leading values naming the prefix. The rows map onto a data frame of
  windows (`session, start, stop`). The node can hold its windows in a canonical form, so equality
  follows the rows the condition selects (section 2.4). `text()` and the config hold each window
  once.
- Against: one more builder and one more node class. `Filter` must refuse it, or learn it later.

**C. A new builder on `cols`: `cols("session", "t").in_ranges(rows)`, where the last column named
is the ranged one.**

- For: it reads like `cols(...).is_in`.
- Against: under `cols` the column order does not count (ITL-2242 sorts the columns by name). Here
  the last column would be special, so the order would count for one builder and not for the
  other. That is an exception to "order never counts" that we would have to document.

### 1.2 Decision: A and B, one node

The developer decided (2026-12-14) that a restriction takes both spellings. B is the bulk form;
A is accepted for an OR of ranges on one column (section 1.3). Both build one node: a restriction
normalises the `|` spelling into the node B builds. So the two spellings give equal conditions,
and the answer to A's objections is the normal form. Equality, the conflict checks, `text()`,
`to_config`/`from_config`, `RunSummary` and saved jobs never see which spelling was used. C is
not taken.

B keeps `Condition` as the one restriction class: a new node, `RangeMembership`, joins
`TupleMembership` in the same tree. The ranged column is the one `col()` names, so no column order
carries any meaning. The `by` columns are a set: they are held sorted by name, and each row's
leading values are permuted to match, exactly as `cols(...).is_in` does. `in_ranges` is spelled
like `is_in`, and its argument is a set of rows.

- `closed` is required: `"left"` (`low <= v < high`), `"both"`, `"right"` or `"none"`. These are
  polars' `is_between` names. One value applies to every window of the node. It is required, with
  no default, because the two natural defaults disagree. `between` and polars default to `"both"`,
  while our docs recommend half-open windows. A silent default would drop or add every row that
  falls exactly on a bound, which is common for integer keys. This follows the governing rule of
  being explicit and predictable even when that is more tedious (CLAUDE.md, Arrow types). The docs
  show `closed="left"`.
- `by` takes a column name or a tuple of names. With `by=()` each row is `(low, high)`. With
  `by=("session", "probe")` each row is `(session, probe, low, high)`, in the order the `by`
  columns were named.
- `PollingSource.where` takes the node too, because it shares `check_restriction`
  (`where_condition`). It filters exactly, in Orcapod, through `filter_mask`, as it does
  `TupleMembership`.
- `Filter` refuses it in this version, as it refuses `TupleMembership`: `check_filter_condition`
  names the node and points to `|` of `between`. Accepting it in `Filter` would put a new form
  into an operator's identity. That is deferred (Q5, decided; follow-up ITL-2317).
- `closed` stays required for `in_ranges` (Q1 stands for it). The `|` spelling needs no
  `closed`: its comparison operators state it (section 1.3).

### 1.3 The `|` spelling

#### What is accepted

```python
# by=(): one column, several windows
src.where(((col("t") >= a1) & (col("t") < b1)) | ((col("t") >= a2) & (col("t") < b2)))
# per prefix: each alternative also fixes the by columns with equalities
src.where(((col("session") == "s1") & col("t").between(a1, b1))
          | ((col("session") == "s2") & col("t").between(a2, b2)))
```

An `AnyOf` (built by `|`, which already flattens `a | b | c`) is accepted in a restriction when
every alternative is an AND (`&`) of these terms, and nothing else:

1. **Exactly one lower bound and one upper bound on one column `c`.** The lower bound is
   `col(c) >= low` or `col(c) > low`, and the upper bound is `col(c) < high` or
   `col(c) <= high`. `col(c).between(low, high)` is the pair `>=` and `<=`. Every alternative
   names the same `c`.
2. **Zero or more equalities `col(p) == v`**, each on a column other than `c`, at most one per
   column. Every alternative names the same set of columns. That set is the node's `by`, held
   sorted by name as `in_ranges` holds it.

Each alternative is one row of `in_ranges`: `(*by values, low, high)`.

#### Where the open and closed ends come from

The operators decide the ends: `>=` closes the low end, `>` opens it, `<=` closes the high end
and `<` opens it. So `(>=, <)` is `"left"`, `(>=, <=)` (and `between`) is `"both"`, `(>, <=)` is
`"right"`, and `(>, <)` is `"none"`. Every alternative must give the same pair, because the node
has one `closed`. A mixture is refused, and the message names the kinds found. Nothing is
converted: an integer `<= b` is not rewritten as `< b + 1`. The caller writes one convention, or
uses `in_ranges`.

#### `&` and `|`

- `&` inside a restriction is `Condition.combined`, as it is today. `src.where(a & b)`,
  `src.where(a, b)` and `src.where(a).where(b)` are one restriction. The docs say so beside the
  `|` form.
- Python binds `&` tighter than `|`, so `a & b | c & d` is `(a & b) | (c & d)`. The docs still
  show the parentheses.
- A `|` beside other requirements is one requirement of the AND. For example,
  `src.where(w1 | w2, unit=3)` is the `in_ranges` node and the equality `unit == 3`, both
  required. An equality outside the `|` is not one of its `by` columns. It is a separate
  requirement, so `(s == "s1") & (w1 | w2)` is not equal to the `in_ranges` node with
  `by="session"`, though both read the same rows. Equality of conditions is by normal form,
  not by the rows selected (section 2.3).

#### Where the normal form is made

Normalisation is done in one function of `types/condition.py`, `restriction_form(condition)`.
`where_condition` calls it, and so does every `where()` (`SpiralDBTableSource`, including its
`where=` argument, and `PollingSource`). It does every check that needs no table:

- It replaces each accepted `AnyOf` among the top-level requirements with the node
  `col(c).in_ranges(rows, by=..., closed=...)` would build.
- It applies the checks of section 2.2 to those rows. An empty alternative is refused as an
  empty window, for example `(t >= a) & (t < a)`. So is `low > high`. Outside a `|`, a range
  that selects no row stays a kept contradiction, as today. `w | w` with `w` empty is not
  refused: `|` keeps one copy of a repeated alternative when it builds the composite (Q7:
  normalisation happens after `|`), so `restriction_form` receives `w` alone, a plain range,
  and keeps it as a contradiction that reads no row (detection is ITL-2315). Tested in
  `test_types_condition_in_ranges.py`.
- It runs `check_float_equality` on each `by` value as given, before alternatives are grouped,
  as for `in_ranges` (section 5).

The check against the table (`check_restriction`) then sees only the node. So every table rule
of section 5 applies to both spellings identically, with one code path.

A `Condition` outside a restriction is not normalised. `A | B` stays an `AnyOf`, unequal to
`col(c).in_ranges(...)` as a bare object, and `Filter` takes it unchanged. Its rows, its
identity and its refusal of `RangeMembership` all stay as they are. Normalising in `__or__`
itself would hand `Filter` a node it refuses. It would also move the identity of every `Filter`
built on such a `|` today. That decision is Q7. What is spelling-independent is every condition
a source holds:

- `source.condition`;
- the one-restriction-per-source check;
- `text()` and `to_config()`;
- `RunSummary.conditions`;
- the saved `where`.

`where_condition(A | B) == where_condition(col(c).in_ranges(...))` is the statement the tests
check.

#### One window is a range

When the merged windows come down to one window (with `by=()`), or one window of one prefix,
the normal form is the plain terms: the `by` equalities, then two bounds on `c`. It is not a
`RangeMembership`. Cases where this applies:

- `in_ranges([(a, b)], closed="left")`;
- `(t >= a) & (t < b)`;
- `w | w`, which `|` already reduces to `w`;
- `[a, b) | [b, c)`, which merges to `[a, c)`.

In every case, one window is one condition. A `RangeMembership` therefore always holds at least
two windows.

#### What stays refused

Every other `|` in a restriction is refused, with the existing `Filter the stream instead`
remedy. The message (`_RESTRICTION_FORMS`) is extended to say which `|` a restriction takes: "an
or (`|`) of ranges on one column, each alternative one lower and one upper bound on that
column, optionally with equalities on the same other columns (`col(c).in_ranges(...)` is the
bulk form)". Each refusal also names what it found:

- alternatives ranging over different columns;
- an alternative with no range, or with only one bound (`(t < a) | (t >= b)`), or with two
  bounds on one side;
- alternatives whose equality columns differ;
- a membership (`is_in`, `cols(...).is_in`, an `in_ranges` node), a second ranged column, `!=`,
  `~`, a null test, a two-column comparison or a field path in an alternative;
- an `|` of equalities only on one column, where the message names `col(c).is_in(...)`;
- an `|` nested inside an alternative (`(s == "s1") & (w1 | w2)` used as an alternative). Such
  an alternative is not distributed into its parts in this version (section 8);
- alternatives that mix `closed` kinds.

## 2. Semantics

### 2.1 What a row must satisfy

A row satisfies `col(c).in_ranges(rows, by=B, closed=k)` when both of these hold:

1. its values of the `by` columns equal the leading values of at least one row of `rows`; and
2. its value of `c` lies in that row's window under `k`.

With `by=()`, only condition 2 applies, to any row. This is a membership: a row whose prefix is
listed by no window is excluded, just as `cols(...).is_in` excludes a tuple it does not list. A
null in `c` or in any `by` column satisfies nothing (as for every restriction).

### 2.2 Checked at construction (no table needed)

- `rows` is a nonempty collection of tuples or lists. Each row has `len(by) + 2` values.
  When the merged windows come down to one window of one prefix, the result is the plain terms
  (section 1.3, "One window is a range").
- The `by` values follow `col(c).is_in`'s rules: exactly of a supported type, never `None`, and
  one type per column (or a mix of `int` and `float`).
- The bounds `low` and `high` are of one type across every row: `int`, `datetime` or `date`
  (floats are refused at the table check, section 5). A NaN bound is refused. Aware datetimes are
  compared as instants (`_checked_value`, as `between` does).
- `low > high` is refused. `low == high` is a point under `"both"`. Under `"left"`, `"right"` or
  `"none"` it is an empty window, and it is refused (`ValueError`: "matches no row"), as
  `between(hi, lo)` is.
- `by` names distinct columns that are not `c`.
- `closed` is one of the four names.

### 2.3 Overlapping and touching windows: merged at construction

Within one prefix, the node holds its windows as the union of the given windows: sorted by
`low`, with every overlapping pair merged. A touching pair is merged when the union has no gap,
which holds when `closed` is `"left"` (`[a, b) ∪ [b, c) = [a, c)`), `"right"`, or `"both"`
(`[a, b] ∪ [b, c] = [a, c]`). Under `"none"`, `(a, b) ∪ (b, c)` leaves out `b`, so that pair is
not merged. Discrete adjacency is never used (`[1, 3] ∪ [4, 5]` is not merged for integers). That
keeps the rule the same for every ordered type, and it only makes equality more conservative.
Merging is exact: the merged node selects exactly the rows the given windows select. It makes the
held form canonical, so:

- equality (`same_node`) compares path, `by` paths, `closed` and the canonical windows. Two
  spellings of the same union are one condition, whatever the order of the rows, however the
  windows were split, and whether they were given to `in_ranges` or as a `|` (section 1.3). A node under another `closed` is another node, even if it selects the same
  integers.
- `text()` shows the merged windows.

### 2.4 Interaction with other requirements

Every requirement must hold (the top level stays "all of"):

- An equality or membership on a `by` column intersects: windows whose prefix it excludes select
  nothing. The planner uses that (section 4).
- A plain range on `c` (`col("t") >= x`) intersects every window.
- Two `in_ranges` nodes on one column both hold (an intersection). They are kept as two nodes.
  `combined` deduplicates only equal nodes, as today.
- A tuple membership (ITL-2242) intersects as well. Its columns may overlap the `by` columns.
- A contradiction is kept, never refused. It reads zero rows. This matches `combined` and the
  existing rule that ranges of one column add up and may select no row. The one existing refusal
  stays as it is: a column required to equal two values. (Q3, decided. Detecting a contradiction
  and warning or refusing by mode is the follow-up ITL-2315.)

### 2.5 Chaining, text, config, saved jobs

- `where()` chains as today. `src.where(a).where(b)` is `a & b`, combined through
  `Condition.combined`, and `check_restriction` runs on each part and on the result.
- `text()`: `t in ranges [a, b), [c, d)` and `t in ranges by session: 's1': [a, b), [c, d);
  's2': [e, f)`, with brackets showing `closed`. Past `_TEXT_TUPLES` (20) windows, the text is
  summarised as for a tuple membership: the first `_TEXT_EXAMPLES` (3) in canonical order, then
  `... (N ranges over M prefixes)`. `canonical_text()` sorts as `canonical_form` does.
- `canonical_form()`: `("in_ranges", <path>, (<by path>, ...), closed, ((<by values>...,
  <low>, <high>), ...))`, with the windows in their canonical (merged, sorted) order and values in
  the existing tagged value forms. It is used for equality and display only. `Filter` refuses the
  node, so the form enters no identity.
- `to_config()`: in the tree form under `":condition"`,
  `{"column": c, "fields": [], "op": "in_ranges", "by": [{"column": ..., "fields": []}, ...],
  "closed": "left", "ranges": [[<by values>..., low, high], ...]}`. Values use the existing
  tagged encodings (`{"datetime": iso}`, `{"date": iso}`), and the rows are in canonical order.
  `from_config` rebuilds it through `col(c).in_ranges(...)`, so a saved condition meets every
  check a built one does. A source's saved config (`where`) and `RunSummary.conditions` carry it
  with no change of their own. Compact saved forms for very large sets are ITL-2243's question,
  not this one's. One window costs about 100 bytes saved.
- `repr` goes through `Condition.from_config(...)`, as for every non-equality condition.
- All of these are of the normal form, so a restriction written with `|` shows, saves and reloads
  as the `in_ranges` node. A saved job never records which spelling was used.

## 3. Identity

A restriction changes nothing but which rows flow (CLAUDE.md, "A restriction is not an
operator"). That holds unchanged: `content_hash`, `pipeline_hash`, `source_id`, the schema, the
system-tag column names and every row's record id equal the unrestricted source's. The condition
is in no hash (`_restriction_identity`). The rules that already apply to any restriction apply to
this one: one restriction per source identity in a pipeline, the refusal of `CachedSource` and of
caching operator nodes over a restricted source, and `RunSummary` per slot.

Tests prove it the way the ITL-998 and ITL-2242 tests do. Against one fake table, build the
unrestricted source and the source restricted by `in_ranges` (with and without `by`, together with
a tuple membership). Assert that the two have equal `content_hash()`, `pipeline_hash()`,
`source_id`, `output_schema()` and system-tag column names. Assert that every restricted row
(record id, system tags, source-info tokens and values included) equals the row of the same record
id in the unrestricted read. Assert that the restricted rows are exactly the unrestricted rows
that an independent pyarrow evaluation of the windows keeps.

## 4. Pushdown and planning

The node is planned with the other conditions in the scan planner (`connector.py`). It becomes a
third input beside `_scan_terms` and `_scan_tuples`: a `_ScanRanges` holding the validated rows,
their SDK literals and their physical key values (`_physical_key_value`, counts for timestamps).

### 4.1 The key ranges

Write `c` for the ranged column. The prefix is decided as today, from the equalities,
memberships and tuple memberships (ITL-1775, ITL-2242). An `in_ranges` node adds its `by` columns
to the prefix: its distinct prefixes act as a tuple membership on the `by` columns.

- **`c` is the key column right after the prefix**, and every `by` column lies in the prefix.
  This is the case the issue is about: key `(session, t, ...)` with `by="session"`, or
  `(session, unit, t)` with a tuple on `(session, unit)`. Each prefix point gets one key range per
  window of its `by` values: `KeyRange((*point, low), (*point, high))`, with inclusivity from
  `closed`. Within a point, the windows are already merged (section 2.3). Each is first clipped by
  the point's other bounds on `c` (plain ranges, the tightest of each side as `_tightest` does
  now). A window that clips to nothing is dropped, and a point with no window left gets no range.
- **`by=()` and `c` is the leading key column**: one key range per window. This also covers a key
  of `(t, ...)`.
- **Anything else**: `c` comes later than the key column after the prefix, a `by` column is not
  in the prefix, or `c` is not a key column. Planning then falls back to what it does today for
  the other conditions. The prefix point ranges come from the equalities, memberships and tuples
  (the `by` prefixes, when they make up a key prefix). The windows are not in the key ranges. Two
  scan-filter comparisons give the covering bounds of `c`, the least `low` and the greatest
  `high`, when the shared budget allows it (as `fallback_bounds` does for memberships). The exact
  check follows the read.

### 4.2 The cost rule and the cap

Windows are merged before planning, so the ranges sent are disjoint. The plan sends every window
as its own range up to a cap, `_MAX_KEY_RANGES = 4_096` (the value of `_MAX_KEY_POINTS`, which
bounds the point ranges of ITL-2242). Past the cap, the cost rule chooses which windows to join.
The cost of joining two consecutive windows of one point is the key span added, that is, the
gap between them, measured in physical key units (microseconds or days or integers). Within each
point, the planner repeatedly joins the pair with the smallest gap until the plan fits the cap. A
greedy pass over the sorted gaps does this in O(n log n). Windows of two different points are
never joined. If the points alone reach the cap, each point keeps one range covering its windows.
The windows then stay in the exact check only. This is the one exception to the cap: the number
of ranges sent is the number of points, and it may exceed `_MAX_KEY_RANGES` (5,000 points send
5,000 ranges). It is exactly ITL-2242's rule of one range per distinct prefix, whatever its size,
and the windows add no range of their own to it. Planning work is charged to `_PlanningWork` by
the number of windows, so a huge set stops narrowing rather than planning for a long time. When
that limit is reached, the planner never falls back to no key range when one is possible. Each
point keeps one range covering its windows. With `by=()` on the leading key column, the one
covering range from the least `low` to the greatest `high` is sent. Rows never change: whatever
the plan reads, the exact check keeps only the rows inside a window.

Why a cap rather than a per-range cost model: the live measurement (section 4.2.1) found no
per-range cost that rises above the run-to-run noise, up to 4,096 ranges. A cost model would have
nothing to weigh. The cap only bounds the size of one request and the planning work.

#### 4.2.1 Live measurement (2026-12-14)

Script: `docs/dev/scripts/itl-2245/probe_key_range_count.py`. Raw output:
`docs/dev/scripts/itl-2245/probe_key_range_count.out`. Setup:

- one throwaway keyed table in the test project, created and dropped by the run;
- spiral-sdk through the checkout's lock;
- key `(session string, t int64)`, 2 sessions of 500,000 rows each, data `value int64` and
  64 random bytes, written in 10 disjoint appends;
- N windows of 50 rows each, half-open, spread evenly over one session;
- every column read; 3 repeats per read, median wall seconds shown, min and max in brackets.

The three reads:

- **ranges**: N key ranges, one per window, with no filter.
- **cover**: one key range from the first window's low to the last window's high, then the exact
  check on the client, included in the time.
- **cover_filter**: the whole session's key range, with the two covering bounds in the filter,
  then the exact check. This is the fallback of 4.1.

| N | rows in windows | ranges | cover | cover_filter | rows transferred: ranges / cover |
|---:|---:|---|---|---|---|
| 10 | 500 | 36.8 s (8.5–57.0) | 29.8 s (26.9–30.5) | 16.2 s (14.0–16.7) | 500 / 450,050 |
| 100 | 5,000 | 12.0 s (11.9–15.1) | 15.3 s (14.6–15.6) | 14.0 s (13.5–18.7) | 5,000 / 495,050 |
| 1,000 | 50,000 | 15.3 s (14.2–15.4) | 15.0 s (14.2–17.7) | 23.5 s (15.7–31.2) | 50,000 / 499,550 |
| 4,000 | 200,000 | 18.1 s (13.7–23.9) | 16.0 s (14.0–18.5) | 17.2 s (16.1–18.5) | 200,000 / 499,925 |

What it shows:

- Every read of this table sits on a floor of about 12 to 15 s, whatever it returns. One read of
  the whole session (500,000 rows), the first read after the writes, took 70.5 s. The noise
  between repeats (8.5 s to 57.0 s for one read) is larger than any difference between the
  plans.
- N key ranges cost no more than one covering range, within that noise, up to N = 4,000:
  - at N = 4,000, the fastest repeats are 13.7 s for `ranges` and 14.0 s for `cover`;
  - at N = 100, the medians are 12.0 s and 15.3 s.
- N key ranges always transfer only the windows' rows: 1 % to 40 % of what one covering range
  transfers here. With 64-byte rows transfer is a small part of the time. With wide rows, as in
  ITL-2026's tables, the transfer saved should dominate.
- So the cost rule stays the simple one: every window is its own range, up to the cap.
  `_MAX_KEY_RANGES = 4_096` is the largest N measured, and it is the bound ITL-2242 already uses
  for point ranges. No live evidence supports a higher cap. Raising it later needs another
  measurement at a larger N.

### 4.3 The scan filter

The windows are not pushed into the scan filter as an OR. Their key ranges already narrow the
read, and an OR of windows costs two comparisons each out of the shared budget of 512
(`_MAX_SCAN_COMPARISONS`). The one exception is the fallback in 4.1, which sends the two covering
bounds. Pushing an OR within the budget when no key range carries the windows is left to
measurement, beside ITL-2252 (Q4, decided: deferred to ITL-2316).

### 4.4 The exact check after the read

A new `_RangeCheck`, the counterpart of `_TupleCheck`, runs on every batch that might hold a row
outside the windows (always, to keep the rule simple). It works in physical key values, so a
timestamp is compared as its stored count, never as a Python value. Per batch:

1. code the `by` values to a prefix index, as `_TupleCheck` codes a tuple;
2. look up the prefix's sorted window bounds;
3. find each row's window with `searchsorted` over the prefix's lows;
4. test the row's value against that window's `closed` bounds.

A null fails. This runs before `limit`, as every local check does (`has_local` makes the scan send
no limit). `PollingSource` gets the same semantics through `filter_mask` (a mask over the
batch's values, the same steps in pyarrow), on the values `Filter` compares.

### 4.5 `max_scan_bytes` (ITL-2259)

The guard's rule is unchanged: it applies only when no condition names the leading key column, so
no key range is planned. `leading_free` must now count the node's columns, the ranged column and
the `by` columns, and an `in_ranges` node counts only when the plan actually carries a key range
on that column. An `in_ranges` on the leading key column, or `by` on it, plans key ranges by
4.1 and 4.2, including after the planning-work limit (one covering range per point, or the one
covering range for `by=()`), so the guard does not apply. If an implementation ever ends with no
key range for such a node, the read counts as leading-free and the guard applies. The decision
rests on what is planned, never only on which columns are named. An `in_ranges` whose columns are all outside the key's leading column leaves
it free: the read is checked against SpiralDB's estimate as today, and the error names the same
remedy.

### 4.6 The key-planned path (PR #780, merged)

PR #780 moves planning into `_plan_read`, which the single scan, the key scan and the pieces
share. The node plugs into `_plan_read`, so both paths plan it identically:

1. **Single scan** (a table that reads fine): the key ranges of 4.1, the filter of 4.3, and the
   exact check of 4.4.
2. **Key-planned read** (a marked table):
   - The key scan reads the key columns under the same key ranges, which carry the windows. When
     `c` and the `by` columns are key columns, the key scan applies the exact check too, so it
     yields only matching keys.
   - Pieces are split at one leading-key value and the piece size, as #780 does, and also where
     the keys cross from one window into the next or into another prefix point (a change of any
     key column ahead of `c`: with key `(session, unit, t)` and `unit` fixed by a membership,
     two `unit` points share their session's windows, and one piece over both would reach the
     first point's gap). Windows here are the node's merged windows,
     not the planned key ranges, which the cap may have joined across a gap (4.2). Where the
     windows are planned as key ranges (4.1, the first two cases), the keys of one window of one
     prefix point are contiguous in key order. So a piece never spans the gap between two windows:
     its range `[first key, last key]` reads no row between windows, even where the single
     scan's plan joined them. In every other layout no such guarantee is made. Take key
     `(session, t, unit)` with the windows on `unit`: the keys of one window are interleaved
     with keys the exact check removes. A piece's range may then read those keys again, as #780's
     pieces already do for any local check. The exact check on the piece keeps the rows exact;
     only the transfer is larger.
   - Each piece applies the whole `where`, including the exact check.
3. **When `c` is not a key column**: the key scan returns every key of the prefix ranges, and the
   pieces read them. The exact check on each piece keeps the result exact. That case moves what
   the single scan moves.

Whichever of #780 and this work merges second adapts to the other. If this lands first, the key
scan and the piece split change in #780's branch. If #780 lands first, this work adds the
window-crossing split. The design is the same either way.

## 5. Refusals

- **Ranged column type.** `is_range_type` holds for it: an integer, timestamp or date column.
  Float ranges are refused for now (ITL-1477), with the same message as a single range and
  `filter` as the remedy. Strings and binary values are refused too (collation).
- **Bounds.** Exactly the column's Python type, held exactly by the column's Arrow type
  (`check_value_for_column(..., require_exact=True)`). Nothing is converted, rounded or clamped:
  `-1` on an unsigned column is refused, and so is a naive datetime on a zoned column.
- **`by` values.** The checks of `cols(...).is_in` apply: exact type, exact fit, and the float
  rule (`check_float_equality`: a `-0.0` or NaN `by` value is refused, ITL-1480). They are
  checked on the arguments as given, before merging (`check_float_equalities` learns the node).
- **Columns.** An unknown column is refused with the list of the table's columns. So is a field
  path (`col("info").field("t")`), as for every restriction, and a column stored as SpiralDB
  entry references.
- **Other node types.** Unchanged: `~` of a comparison, `!=`, null tests and two-column
  comparisons are refused. A `|` is refused unless it has the shape of section 1.3, and the
  refusals listed there apply. The message gains `in_ranges` and the `|` shape it takes.
- **A defining `limit`.** It refuses any added condition, as today.

## 6. Test plan

Fake SDK (`tests/test_databases/fake_spiral_sdk.py`, which honours `key_ranges`). New
`tests/test_core/sources/test_spiraldb_table_source_range_membership.py`, plus condition unit
tests in `tests/test_types_condition_in_ranges.py` (beside the other condition tests), the
`PollingSource` cases in `tests/test_core/sources/test_polling_source_where.py` and the order
case in `tests/test_core/test_order_invariance.py`.

- **Condition unit tests:** construction checks (every refusal in 2.2); merging (overlapping,
  touching under each `closed`, `"none"` not merged, integers not merged by adjacency); equality
  and hash (order of rows, split versus merged spellings, `by` named in either order with the rows
  permuted, different `closed`); `text()` and `canonical_text()` (short and summarised);
  `to_config`/`from_config` round trip (datetime, date and int bounds, several `by` columns), and
  `from_config` refusing a malformed saved node.
- **Several items (CLAUDE.md, ITL-1236):**
  - two or more windows, two or more prefixes, two `by` columns, given in more than one order
    (rows shuffled, `by` named in both orders), asserting identical rows, condition and saved
    config;
  - a table with two or more tag (key) columns and two or more data columns, in more than one
    key layout: `(session, t, unit)`, `(session, unit, t)`, `(t, session)`;
  - the ranged column as a key column and as a data column.
- **Semantics on the fake:**
  - several windows; overlapping and touching windows; windows per prefix;
  - a prefix with no window, and an equality on a `by` column that excludes some windows;
  - a plain range on `c` that clips windows; two `in_ranges` nodes on one column;
  - combined with `cols(...).is_in` (ITL-2242), in every key layout above;
  - `where().where()` chaining; `limit` after the exact check; nulls.
- **Plans (calls recorded by the fake):**
  - one key range per (prefix, window); clipped and dropped windows;
  - the cap: a set past `_MAX_KEY_RANGES` joins the smallest gaps first and never joins two
    prefixes; points at the cap give one range per point, and more points than the cap send
    one range per point, more ranges than `_MAX_KEY_RANGES`, with rows unchanged;
  - the fallback: covering bounds in the filter;
  - `_PlanningWork` reached: one covering range per point (or the one covering range for
    `by=()` on the leading key column), the `max_scan_bytes` guard not applied, rows unchanged;
- **Exactness on a large synthetic keyed table:** about 200k rows over 20 sessions, 500 windows
  per session, random gaps, some touching. The restricted read must equal an independent pyarrow
  evaluation of the windows, for each key layout and with the cap forced low (rows unchanged by
  the plan).
- **Sync and async:** `as_table()`, `iter_data()`, `async_iter_data()`, `snapshot_batch_streams()`
  and a job run (sync and async orchestrators) give the same rows.
- **Identity** (section 3), and the saved job round trip: save, load, the same condition, the same
  rows.
- **`max_scan_bytes`:** an `in_ranges` on the leading key column is never checked, and one that
  leaves the leading key column free is.
- **PR #780** (whichever lands second): a marked table reads the same rows; where the windows are
  planned as key ranges, no piece's key range spans the gap between two windows, also where the
  cap joined them in the single scan's plan (the cap forced low); with windows on a later key
  column (`(session, t, unit)`, windows on `unit`) the rows are still exact; the key scan applies the exact check when the columns are
  key columns.
- **`PollingSource.where`** with `in_ranges`: exact, every polled key still recorded.
- **`Filter`** refuses the node, naming the alternative. `Filter` still accepts a general `|`,
  including an OR of ranges, unchanged: same rows and same identity as on `main`. Its content and
  pipeline hashes for a `|` of ranges are compared against values computed before the change.
- **The `|` spelling (section 1.3):**
  - `where_condition(w1 | w2 | ...)` equals `where_condition(col(c).in_ranges(rows, ...))`,
    with `by=()` and with one and two `by` columns, under each of the four `closed` kinds. Equal
    means the same condition, `text()`, `to_config()` and rows. The same holds for
    `src.where(...).condition` and for a saved job round trip.
  - Different spellings give one condition:
    - alternatives in more than one order;
    - equalities and bounds within an alternative in more than one order;
    - `between` against `>=` with `<=`;
    - overlapping alternatives, and alternatives that touch (merged under `"left"`, `"right"`
      and `"both"`, and not merged under `"none"`);
    - a repeated alternative.
  - One window is a range: `w | w`, `[a, b) | [b, c)` and `in_ranges` with one row each equal
    the plain terms.
  - Each refused shape listed in 1.3 is refused with its message: different columns, one bound,
    two bounds on a side, different equality columns, mixed `closed`, a membership in an
    alternative, an `|` of equalities, a nested `|`, and an empty or reversed alternative.
  - `&` against separate arguments against chained `where()` give one condition.
  - A `|` beside another requirement (`where(w1 | w2, unit=3)`) gives the node and the
    equality.
  - `PollingSource.where` normalises the same way.
  - A bare `A | B` outside a restriction stays an `AnyOf`.
- **Order invariance** (`tests/test_core/test_order_invariance.py`): a restricted source case
  with the rows and the `by` columns permuted.

**Live check** (run on a throwaway keyed table in the test project, dropped afterwards):
`docs/dev/scripts/itl-2245/live_check_in_ranges.py`, output
`docs/dev/scripts/itl-2245/live_check_in_ranges.out`. Against the plain read filtered
locally, the rows are equal for several windows on one prefix (3 key ranges), for windows
per prefix written with `|` and with `in_ranges` (equal conditions, 6 key ranges each), and
with the cap forced to 3 (3 key ranges).

## 7. Questions, all decided

- **Q1. Spelling and `closed`.** DECIDED (2026-12-14):
  - Both spellings are accepted and normalised into one node (1.2, 1.3).
  - `closed=` is required on `in_ranges`.
  - The docs and examples lead with half-open windows (`closed="left"`). Such windows place
    non-overlapping windows one after another cleanly.
  - The `|` form takes `closed` from its operators (1.3).
- **Q2. The cap on key ranges sent.** Measured (4.2.1): no per-range cost is visible above the
  noise up to 4,000 ranges, while the transfer falls to the windows' rows. DECIDED (2026-12-14):
  `_MAX_KEY_RANGES = 4_096`, with the smallest-gap join within a prefix past it (4.2).
- **Q3. Contradictions.** DECIDED (2026-12-14): allowed. They read zero rows and are not
  refused, consistent with `combined` and with ranges today. Detecting a contradiction, then
  warning or refusing by mode, is the follow-up ITL-2315.
- **Q4. An OR of windows in the scan filter when no key range carries them.** DECIDED
  (2026-12-14): deferred. Only the covering bounds are sent for now. Follow-up: ITL-2316.
- **Q5. `Filter` accepting `in_ranges`.** DECIDED (2026-12-14): deferred. `Filter` refuses the
  node in this version, as it refuses `TupleMembership`. Accepting it later puts the canonical
  form into `Filter`'s identity, which is a hash decision of its own. Follow-up: ITL-2317.
- **Q6. Merging at construction.** DECIDED (2026-12-14): windows are merged at construction
  (2.3). This gives equality by the rows selected and a smaller saved form. The cost is that
  `text()` shows the merged windows, not the ones given.
- **Q7. Where `|` is normalised.** DECIDED (2026-12-14): outside the OR operator. `|` only
  builds the composite (the existing `AnyOf` of alternatives). The restriction normalises it
  into the `in_ranges` form (`restriction_form`, through `where_condition`). `Filter`, and
  `A | B` anywhere else, are unchanged. The recommendation, as written before the decision: I recommend normalising in the restriction only
  (`restriction_form`, called by `where_condition`; 1.3). Then `Filter` and a bare `A | B` are
  untouched, and every condition a source holds is spelling-independent. The alternative is to
  normalise in `Condition.__or__`. That makes `A | B == in_ranges(...)` as bare objects. But
  `Filter` would then have to accept `RangeMembership`, which is Q5, and the identity of a
  `Filter` built on such a `|` would move, which needs a list of moved provisional golden values.
- **Q8. Which columns the equalities may name.** DECIDED (2026-12-14), as recommended: the
  equalities may name any columns. The windows are planned as key ranges only when the `by`
  columns form the key prefix; otherwise the read sends covering bounds, and the exact check
  follows. The reasoning, as written before the decision: the decision speaks of equalities "on the
  key-prefix columns". I read that as naming what the form is for, not as a new refusal. The
  `by` columns may be any columns of a supported type, for both spellings. When they make up a
  key prefix with `c` next, the windows are planned as key ranges (4.1). Otherwise the read
  falls back to covering bounds, followed by the exact check (4.1, "anything else"). Rows are
  exact either way. The alternative is to refuse, in `check_restriction`, `by` columns that are
  not key columns before `c`. That rule would apply to `in_ranges` too, since the two spellings
  share one node.

## 8. Not in this version

- compact saved forms and large-set text beyond the existing summary (ITL-2243);
- a range folded into a tuple plan in general (ITL-2243), beyond what `by` gives here;
- string or float ranges;
- `Filter` support (ITL-2317);
- an OR of windows in the scan filter (ITL-2316);
- detecting a contradiction and warning or refusing (ITL-2315);
- any per-range cost model beyond the cap;
- in the `|` form: an `|` nested inside an alternative (distributing
  `(s == "s1") & (w1 | w2)`), alternatives with mixed `closed` kinds, one-sided alternatives
  (`(t < a) | (t >= b)`), and an `|` of `in_ranges` nodes. All of them are refused, not
  rewritten.
