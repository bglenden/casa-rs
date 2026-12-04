# API Reference

Named CASA tasks return the CASA-shaped value. Use `casars.tasks.run`
for the completion, which includes the value, logs, and declared products.
A task parameter refusal raises `TaskParameterError`. Execution
failures raise `TaskExecutionError`. Both expose `.completion`. A
`TaskResultError` means the successful result could not be decoded or rendered.

See [Task Parameter Profiles](../task-parameters.md) for saved parameters and
[MeasurementSet formats](measurement-sets.md) for format-specific behavior.

## `casars.data`

::: casars.data

## `casars.measures`

::: casars.measures

## `casars.tasks`

::: casars.tasks

## `casars.tools`

::: casars.tools

## `casars.simutil`

::: casars.simutil
