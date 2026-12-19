# Errors

Exceptions and warnings defined in `orcapod.errors`, and the SpiralDB read refusals,
defined beside `SpiralDBTableSource` and imported from `orcapod.sources`.

SpiralDB entry references are provisional as a whole in 0.4.0, so `orcapod.SpiralDBEntry`
and its fields, `read()`, `scan()`, `prefetch`, the trusted-service rule for automatic
sign-in, `SpiralDBUntrustedServiceError`, `SpiralDBEntryMissingError`,
the entry cache and its limits, and the `orcapod.spiraldb.entry` value hash and stored
identity may change in a later release.

## Input, schema, and value validation

These exceptions and warnings report invalid inputs, schemas, or values.

::: orcapod.errors.InputValidationError

::: orcapod.errors.DuplicateTagError

::: orcapod.errors.SchemaInconsistencyError

::: orcapod.errors.TypeIdentityError

::: orcapod.errors.RecursiveTypeError

::: orcapod.errors.CanonicalOrderError

::: orcapod.errors.UnsupportedValueError

::: orcapod.errors.ValueConversionWarning

::: orcapod.errors.UnstorableDatetimeError

::: orcapod.errors.NaiveDatetimeError

::: orcapod.errors.SubMicrosecondDatetimeError

::: orcapod.errors.InstantOutOfRangeError

::: orcapod.errors.NotADatetimeError

::: orcapod.errors.NullInNonNullableColumnError

## Sources

These exceptions and warnings report problems identifying, binding, or reading sources.

::: orcapod.errors.RowIdentifierError

::: orcapod.errors.RepeatedDictKeyError

::: orcapod.sources.SpiralDBReadTooLargeError

::: orcapod.sources.SpiralDBTooManyRowsError

::: orcapod.sources.SpiralDBScanTooLargeError

::: orcapod.errors.SpiralDBScanEstimateWarning

::: orcapod.errors.SpiralDBKeyPlannedReadError

::: orcapod.errors.UnboundSourceError

::: orcapod.errors.SourceSpecMismatchError

::: orcapod.errors.InconsistentSourceError

::: orcapod.errors.CursorInvalidatedError

::: orcapod.errors.SourceCheckFailedWarning

::: orcapod.errors.SourceNameWarning

::: orcapod.errors.SourceVersionWarning

::: orcapod.errors.CachedSourceIdMismatchError

::: orcapod.errors.CachedSourceChangedRowError

::: orcapod.errors.SourceSlotNameCollisionError

## Pipeline execution

These exceptions and warnings report problems running pipelines, processing rows, or tracing results.

::: orcapod.errors.PipelineJobRequiredError

::: orcapod.errors.UndefinedGraphMembershipError

::: orcapod.errors.DataFunctionUnavailableError

::: orcapod.errors.OutputTypeError

::: orcapod.errors.OutputContainerTypeError

::: orcapod.errors.NoOutputsDeclaredError

::: orcapod.errors.RowFailuresWarning

::: orcapod.errors.ObserverEventsLostWarning

::: orcapod.errors.RestrictedAggregationWarning

::: orcapod.errors.SemiJoinIgnoredColumnWarning

::: orcapod.errors.RejoinDifferingColumnWarning

::: orcapod.errors.ExplodeRepeatedTagWarning

::: orcapod.errors.PolarsFilterWarning

::: orcapod.errors.UpstreamFailedError

::: orcapod.errors.StaleOutputError

::: orcapod.errors.EmptyDataAccessError

::: orcapod.errors.EmptyDataHashMissingError

::: orcapod.errors.EphemeralResultMissingError

::: orcapod.errors.ProvenanceInconsistencyError

## Databases and connectors

These exceptions and warnings report storage, schema, and connector problems.

::: orcapod.errors.OrcapodDatabaseError

::: orcapod.errors.OrcapodDatabaseReadError

::: orcapod.errors.OrcapodDatabaseWriteError

::: orcapod.errors.StoredTableSchemaError

::: orcapod.errors.SideEffectLogDataContextError

::: orcapod.errors.OrcapodDatabaseContentWarning

::: orcapod.errors.UnstorableColumnError

::: orcapod.errors.UnstorableTableNameError

::: orcapod.errors.TableSchemaError

::: orcapod.errors.TableListingNotSupportedError

::: orcapod.errors.UnrecordedTableSchemaWarning

::: orcapod.errors.NullabilityRecordMismatchError

::: orcapod.errors.SavedCredentialError

::: orcapod.errors.SpiralDBWritePermissionError

::: orcapod.errors.SpiralDBWriteNotSupportedError

::: orcapod.errors.SpiralDBObserverNotSupportedError

::: orcapod.errors.SpiralDBScopeOpenError

::: orcapod.errors.SpiralDBSignInError

::: orcapod.errors.SpiralDBEntryMissingError

::: orcapod.errors.SpiralDBUntrustedServiceError

## Feature availability and stability

These exceptions and warnings report optional dependencies and features still in development.

::: orcapod.errors.MissingOptionalDependencyError

::: orcapod.errors.FunctionRestorationWarning

::: orcapod.errors.ProvisionalHashWarning

::: orcapod.errors.InDevelopmentWarning
