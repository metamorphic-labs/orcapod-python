# Add a pipeline job template (ITL-2074)

## API

```python
job = PipelineJob(name="reader-daily", database=reader_db)
job.add_from_template(repo, ("examples", "daily"), ver=1)
job.run()
```

`PipelineJob.add_from_template(repo, template_name, *, ver=None)` mutates the
receiving job. The publication selector names a saved job in the repository.
Omitting `ver` selects the latest committed version. `add_from_template(path)`
accepts a file written by `PipelineJob.save` and uses the same restoration path.
The destination must have a database and be empty. An error identifies any
existing compiled or recorded steps and directs the caller to use a fresh job.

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
  configurations, and definition-level settings. The restored nodes can serve as
  inputs when adding steps in `with job:`. Save and publish use the destination
  job's name. The unchanged steps retain their node and pipeline hashes.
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
selectors, existing steps, and the stored-result source input in ITL-2072.
