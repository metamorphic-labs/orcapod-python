# Pipeline
<!--
Input of the API reference generator (scripts/docs_site_api.py), not a page written by
hand: this file chooses the objects (one `::: <object path>` line each) and gives the
introduction. Every signature and docstring on the published page comes from the source
code. See site/README.md.
-->

Top-level objects for composing and executing Orcapod data pipelines. `Pipeline` is a pure
blueprint; `PipelineJob` binds a pipeline to sources and a database and runs it. A step
recorded with `ephemeral=True` keeps its results in the job's ephemeral database for the
session (`PipelineJob.ephemeral_database`, `PipelineJob.set_ephemeral_database`); see
[Ephemeral Results](../concepts/ephemeral-results.md). A job's `database` and
`result_database` say where it stores what it writes, and its `publication` is the record
of the repository publication it was loaded from or last published as
(`PipelineRepository.publication` reads one such record); see
[Pipelines and Jobs](../concepts/pipeline-job.md#reading-a-jobs-databases).

::: orcapod.pipeline.Pipeline

::: orcapod.pipeline.PipelineJob

::: orcapod.pipeline.SourceOnlyPipelineJob

::: orcapod.pipeline.PipelineRepository

::: orcapod.pipeline.PipelinePublication

::: orcapod.pipeline.PipelinePublicationConflictError

::: orcapod.pipeline.PipelineDiagram

::: orcapod.pipeline.LoadStatus

::: orcapod.pipeline.RunSummary

::: orcapod.pipeline.NodeRunSummary

::: orcapod.pipeline.LostObserverEvents

::: orcapod.pipeline.SyncPipelineOrchestrator

::: orcapod.pipeline.AsyncPipelineOrchestrator

::: orcapod.pipeline.CompositeObserver

::: orcapod.pipeline.LoggingObserver

::: orcapod.pipeline.StatusObserver

::: orcapod.pipeline.DataLogger
