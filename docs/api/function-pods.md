# Function Pods
<!--
Input of the API reference generator (scripts/docs_site_api.py), not a page written by
hand: this file chooses the objects (one `::: <object path>` line each) and gives the
introduction. Every signature and docstring on the published page comes from the source
code. See site/README.md.
-->

Function pods wrap Python functions to transform individual data in a stream.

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

::: orcapod.core.function_pod.FunctionPod

::: orcapod.core.function_pod.function_pod

::: orcapod.side_effects.SideEffectPod

::: orcapod.SideEffectPodConfig

::: orcapod.side_effects.side_effect_pod

::: orcapod.side_effects.sink_pod

::: orcapod.side_effects.tap_pod

::: orcapod.side_effect_function_pod

::: orcapod.InvocationContext

::: orcapod.InvocationHashConfig

::: orcapod.core.data_function.PythonDataFunction

::: orcapod.core.data_function.CachedDataFunction

::: orcapod.core.data_function.DataFunctionBase

## Post-run hooks

::: orcapod.HookConfig

::: orcapod.InvocationStatus

::: orcapod.PodContext

::: orcapod.PostRunHook

::: orcapod.PostRunHookFn

::: orcapod.PostRunPayload

::: orcapod.RunStats
