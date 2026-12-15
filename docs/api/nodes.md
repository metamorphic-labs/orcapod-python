# Nodes
<!--
Input of the API reference generator (scripts/docs_site_api.py), not a page written by
hand: this file chooses the objects (one `::: <object path>` line each) and gives the
introduction. Every signature and docstring on the published page comes from the source
code. See site/README.md.
-->

Nodes are the elements of a compiled pipeline graph. The plain node classes describe the
graph of a `Pipeline` blueprint; the job node classes below add database-backed execution.

::: orcapod.core.nodes.FunctionNode

::: orcapod.core.nodes.OperatorNode

::: orcapod.core.nodes.SourceNode

## Job nodes

Access the database-backed nodes a `PipelineJob` builds by label, for example `job.bmi`
or `job.nodes[label]`.

::: orcapod.core.nodes.FunctionJobNode

::: orcapod.core.nodes.OperatorJobNode

::: orcapod.core.nodes.SourceJobNode

A side-effect pod applied in a job gives a `SideEffectJobNode`. It is provisional in
0.4.0, as `SideEffectPod` is: its identity, firing rule and invocation log layout may
change in a later release.

::: orcapod.side_effects.SideEffectJobNode

## Provenance of a job's rows

Every job node above (function, operator and source) has these two methods: they trace a
cell to its source cells, and say why a source record does not reach a node. Both are
provisional in 0.4.0: their answers may be refined in a later release; a case they cannot
prove is reported unavailable or refused, never guessed. The known limits are listed on
the [provenance concept page](../concepts/provenance.md#known-limits).

::: orcapod.core.nodes.provenance_methods.ProvenanceMethods
