# Pipeline job template implementation plan (ITL-2074)

1. Add the repository and saved-file forms of `PipelineJob.add_from_template`.
   Share publication lookup and saved-job reconstruction with the regular loader.
2. Restore the graph and all source bindings using the destination job's name and
   database. Join it to recorded or compiled steps after checking source slot
   conflicts. Reuse matching sources and steps and assign distinct labels when
   needed. Keep restored nodes available for subsequent `with job:` capture.
3. Verify a fresh-process Delta round trip, including storage isolation, extension,
   save, reload and republication. Check the external stored-result input against
   the availability of the ITL-2072 saved fields.
4. Update the spec, publishing guide and changelog. Run the pipeline, documentation
   and golden tests, plus the repository lint and type checks.
