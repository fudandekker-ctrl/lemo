# Included from the project root; source paths remain root-relative.
lemo_module(lemo_native_fragment
  modules/query/native_fragment/src/value_window.cpp
  modules/query/native_fragment/src/metrics.cpp
  modules/query/native_fragment/src/fragment.cpp
  modules/query/native_fragment/src/fragment_sources.cpp
  modules/query/native_fragment/src/fragment_admission.cpp
  modules/query/native_fragment/src/fragment_plan_copy.cpp
  modules/query/native_fragment/src/fragment_shape.cpp
  modules/query/native_fragment/src/fragment_expand.cpp
  modules/query/native_fragment/src/fragment_replicate_rows.cpp
  modules/query/native_fragment/src/fragment_full_outer_join.cpp
  modules/query/native_fragment/src/fragment_window_limit.cpp
  modules/query/native_fragment/src/fragment_offset.cpp
  modules/query/native_fragment/src/fragment_rank.cpp
  modules/query/native_fragment/src/fragment_lineage.cpp
  modules/query/native_fragment/src/fragment_partition.cpp
  modules/query/native_fragment/src/fragment_range.cpp
  modules/query/native_fragment/src/fragment_serialization.cpp
  modules/query/native_fragment/src/fragment_restore.cpp
  modules/query/native_fragment/src/task.cpp
  modules/query/native_fragment/src/task_file_inputs.cpp
  modules/query/native_fragment/src/task_compilation.cpp
  modules/query/native_fragment/src/task_scan_filters.cpp
  modules/query/native_fragment/src/task_region_restore.cpp
  modules/query/native_fragment/src/distribution.cpp
  modules/query/native_fragment/src/state.cpp
  modules/query/native_fragment/src/optimizer.cpp
  modules/query/native_fragment/src/runtime.cpp
  modules/query/native_fragment/src/range.cpp
  modules/query/native_fragment/src/offset.cpp
  modules/query/native_fragment/src/rank.cpp
  modules/query/native_fragment/src/range_sample.cpp
  modules/query/native_fragment/src/scan_preparation.cpp
  modules/query/native_fragment/src/hash_contract.cpp
  modules/query/native_fragment/src/runtime_functions.cpp)
target_link_libraries(lemo_native_fragment PUBLIC lemo_plan lemo_duckdb_semantics "${DUCKDB_LIBRARY}" Threads::Threads PRIVATE lemo_rdd)
target_link_libraries(lemo_native_fragment PUBLIC lemo_native_fragment_headers)
