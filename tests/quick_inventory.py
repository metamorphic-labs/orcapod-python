"""Reviewed quick behavior inventory, relative to the repository root.

Keep the separate locked hash contract whole. Keep service-specific tests in
their own jobs and use local connector and persisted-readback smoke cases here.
"""

QUICK_FILES = frozenset(
    """
    tests/test_changelog_fragments.py
    tests/test_design_issues.py
    tests/test_docs/test_api_reference.py
    tests/test_docs/test_doc_samples.py
    tests/test_docs/test_polars_filter_mentions.py
    tests/test_docs/test_provenance_diagrams.py
    tests/test_docs/test_rerun_computes_nothing.py
    tests/test_docs/test_workshop_data.py
    tests/test_dev_scripts/test_quick_profile.py
    tests/test_package_exports.py
    tests/test_orcapod_config.py
    tests/test_arrays/test_array_round_trip.py
    tests/test_core/test_order_invariance.py
    tests/test_core/test_regression_fixes.py
    tests/test_core/test_empty_data.py
    tests/test_core/alignment/test_nodes.py
    tests/test_core/data_function/test_ray_native_threads.py
    tests/test_core/data_tags/test_several_items.py
    tests/test_core/function_pod/test_several_items.py
    tests/test_core/sources/test_several_items.py
    tests/test_core/streams/test_several_items_methods.py
    tests/test_core/operators/test_several_items.py
    tests/test_core/operators/test_large_normalization.py
    tests/test_core/operators/test_async_sync_equivalence.py
    tests/test_core/operators/test_record_batch_execution.py
    tests/test_core/operators/test_empty_inputs.py
    tests/test_core/operators/test_filter_review_findings.py
    tests/test_core/operators/test_group_by_arrow_values.py
    tests/test_core/operators/test_join_argument_symmetry.py
    tests/test_core/operators/test_join_key_nullability.py
    tests/test_core/operators/test_merge_join_values.py
    tests/test_core/operators/test_operator_config.py
    tests/test_core/operators/test_mappers_strict.py
    tests/test_core/operators/test_semijoin_tag_keys.py
    tests/test_core/sources/test_source_config.py
    tests/test_core/sources/test_source_protocol_conformance.py
    tests/test_core/sources/test_record_ids_in_arrow.py
    tests/test_core/sources/test_cached_source_changed_rows.py
    tests/test_core/sources/test_derived_source_saved_cache.py
    tests/test_core/sources/test_spiraldb_table_source_fake.py
    tests/test_core/sources/test_spiraldb_table_source_ranges.py
    tests/test_core/sources/test_csv_source_declared_read.py
    tests/test_core/sources/test_sqlite_table_source.py
    tests/test_core/streams/test_token_shape.py
    tests/test_core/streams/test_identity_order_regression.py
    tests/test_databases/test_database_config.py
    tests/test_databases/test_delta_absent_tables.py
    tests/test_databases/test_delta_commit_failures.py
    tests/test_databases/test_delta_committed_snapshot.py
    tests/test_databases/test_delta_native_fs_filtered_reads.py
    tests/test_databases/test_delta_refused_before_queueing.py
    tests/test_databases/test_in_memory_database.py
    tests/test_databases/test_noop_database.py
    tests/test_databases/test_spiral_database_codec.py
    tests/test_databases/test_spiraldb_reading.py
    tests/test_databases/test_spiraldb_round_trips.py
    tests/test_databases/test_sqlite_connector_integration.py
    tests/test_hashing/test_hash_grammar.py
    tests/test_hashing/test_file_hash_cache_algorithm.py
    tests/test_pipeline/test_async_batch_region.py
    tests/test_pipeline/test_async_failure_does_not_hang.py
    tests/test_pipeline/test_async_fan_out_does_not_hang.py
    tests/test_pipeline/test_bind_several_items.py
    tests/test_pipeline/test_compiled_dag.py
    tests/test_pipeline/test_current_run_review_fixes.py
    tests/test_pipeline/test_deep_capture.py
    tests/test_pipeline/test_ephemeral_switch.py
    tests/test_pipeline/test_error_policy_continue.py
    tests/test_pipeline/test_integration_smoke.py
    tests/test_pipeline/test_job_crash_recovery.py
    tests/test_pipeline/test_job_run_state_rule.py
    tests/test_pipeline/test_observer_event_losses.py
    tests/test_pipeline/test_operator_node_async_readback.py
    tests/test_pipeline/test_pipeline_record_metadata.py
    tests/test_pipeline/test_result_reuse_itl_1503.py
    tests/test_pipeline/test_serialization_helpers.py
    tests/test_pipeline/test_zero_row_column_order.py
    tests/test_pipeline/loaded_job/test_loaded_job_readback.py
    tests/test_pipeline/loaded_job/test_loaded_load_only.py
    tests/test_pipeline/loaded_job/test_loaded_logical_schemas.py
    tests/test_pipeline/loaded_job/test_saved_credentials.py
    """.split()
)


# Per-file selections where importing the file is cheap but the whole matrix is large.
QUICK_FUNCTIONS = {
    "tests/test_core/sources/test_spiraldb_table_source_encoded.py": frozenset(
        {"test_a_fetching_fall_through_column_is_prefetched_before_recording"}
    ),
    "tests/test_databases/test_delta_table_database_s3.py": frozenset(
        {
            "test_s3_flush_and_read",
        }
    ),
    "tests/test_pipeline/test_row_ids_stored.py": frozenset(
        {"test_a_fall_through_placeholder_finds_the_stored_downstream_result"}
    ),
}

# Only these high-cardinality functions are sampled after collection. Each tuple
# names the existing parameter axes in declaration-independent order.
SHARED_GRIDS = {
    "tests/test_pipeline/test_zero_row_column_order.py": (
        "step",
        "pairs",
        "orchestrator",
        "groups",
        "config",
        "tag_only",
    ),
}


# The output configuration toggles the same groups of columns for each step.
# Run the whole configuration axis on these paths and two boundary
# configurations per other step. Both retain empty and populated readbacks.
SCHEMA_CONFIGURATION_STEPS = frozenset({"join", "batch", "group_by", "function_pod"})


# Keep the distinct operator routes and explicit null, tied and exact-value
# sentinels. The full matrix retains alternate layouts and case combinations.
QUICK_OPERATOR_CASES = frozenset(
    """
    rejoin_differing_tag rejoin_equal_floats_of_different_bits rejoin_3_data_tags
    join_2 join_3_rotated join_nullable_key ref_join_3_tied join_3_exact_values_data_tags
    merge_join merge_join_nullable_key merge_join_exact_values_data_tags
    semijoin semijoin_nested semijoin_left_nullable_key semijoin_right_nullable_key
    batch_2 ref_batch_2_drop_partial batch_all group_by ref_group_by_after_demoted
    explode_index explode_tag
    polars_filter map_tags ref_map_tags_drop_unmapped map_data map_columns
    select_tag_columns select_data_columns drop_tag_columns drop_data_columns
    drop_columns select_columns index pick drop_nulls_many drop_nulls_all
    filter_many filter_data_tags tag_by add_tags
    """.split()
)

# Keep the compact graph in quick mode and the two stress tests in full.
DEEP_CAPTURE = "tests/test_pipeline/test_deep_capture.py"
FULL_ONLY_FUNCTIONS = frozenset(
    {
        f"{DEEP_CAPTURE}::test_capture_and_hash_2000_node_unary_chain",
        f"{DEEP_CAPTURE}::test_capture_and_hash_deep_diamond_ladder",
    }
)

# Retain the mixed-source, rebinding and compile/load-only representatives.
LOADED_READBACK = "tests/test_pipeline/loaded_job/test_loaded_job_readback.py"
FULL_ONLY_NODE_IDS = frozenset(
    f"{LOADED_READBACK}::{function}[{case}]"
    for function, cases in {
        "test_a_loaded_job_saved_again_keeps_the_record_of_a_source_it_could_not_rebuild": (
            "in-memory",
            "rebuildable",
            "two-in-memory",
        ),
        "test_resaving_a_loaded_job_respects_binding_changes": (
            "bind-with-different-keys",
            "compile",
            "compile-twice",
        ),
    }.items()
    for case in cases
)
