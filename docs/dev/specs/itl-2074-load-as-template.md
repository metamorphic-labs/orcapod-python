# Add a pipeline job template (ITL-2074)

## API

```python
job = PipelineJob(name="reader-daily", database=reader_db)
labels = job.add_from_template(repo, ("examples", "daily"), ver=1)
job.run()
```

`PipelineJob.add_from_template(repo, template_name, *, ver=None)` mutates the
receiving job. The publication selector names a saved job in the repository.
Omitting `ver` selects the latest committed version. `add_from_template(path)`
accepts a file written by `PipelineJob.save` and uses the same restoration path.
The destination must have a database and may already have steps. The returned
dictionary maps every template node's label to its label in the destination job.

A pipeline job template contains a pipeline and its source assignments. A
standalone `Pipeline` declares source slots. Use `PipelineJob.from_pipeline` to
create a job from a standalone blueprint with explicit source bindings.

## Definition, bindings and output storage

- Reuse the saved-job loader from ITL-2073 to reconstruct the graph, function
  pods, view steps and sources, including any `CachedSource` configuration.
  Preserve the source assignments, including `as_source()` inputs over another
  job's stored function results. Their reconstruction uses ITL-2072. A source
  that cannot yet be restored stays unbound with its saved configuration and
  the usual loading report. `job.unbound_sources` identifies affected slots.
- Keep labels, slots and schemas, ordered inputs, function and operator
  configurations, and definition-level settings. Reuse a step when its node
  hash and saved definition match, accounting for declared input symmetry.
  Storage paths and run metadata do not enter that comparison. Refuse distinct
  definitions with one node hash. A new step with an occupied label takes the first available numeric
  suffix starting at `_2`, accounting for the labels the incoming steps keep.
  The restored nodes can serve as inputs when adding steps in `with job:`.
  Save and publish use the destination job's name. Unchanged steps retain their
  node and pipeline hashes.
- Reuse a same-named slot when the source content hash and saved configuration
  match. Under a different name, the imported slot remains separate and uses
  the existing object for the same source hash and configuration. Compare saved
  assignments even when their inputs are unavailable and keep unresolved recipes
  on save. Report source slot conflicts and mismatched known key columns for a
  shared source ID before adding nodes. Serialize only sources that need an
  assignment comparison. Preserve the ITL-1559 rules
  about mixing direct capture with named slots and extending a job after a slot
  was compiled unbound and then bound.
- Start with fresh run state. The template job's saved database bindings and
  result records play no part in restoration. Functions compute into the
  destination job's result storage. Operators such as `Explode` and `Join`
  carry their definitions and run as views over the new job's inputs. The
  caller chooses output scopes separate from the original job's output scopes.
- As with ITL-2073, loading uses the installed callable and makes no function
  identity check. ITL-2076 tracks function drift. Unavailable code retains its
  saved descriptor with the read-only behavior of the saved-job loader.

## Verification

Use separate writer and reader processes with Delta storage. Publish a job with
two sources, two function nodes, and explode and join steps. Verify the new job
computes the same results, keeps its structural hashes, and makes zero accesses
to the publisher's pipeline and function-result stores. Extend it, save and
reload it, and republish it under the new name. Cover latest, pinned and file
selectors, adding alongside existing steps, repeated addition, source slot
conflicts, the ITL-1559 refusal, and the stored-result source input in ITL-2072.
