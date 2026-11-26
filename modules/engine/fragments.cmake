# Included from the project root; source paths remain root-relative.
lemo_module(lemo_native_fragment
  modules/query/native_planning/src/fragment/metrics.cpp
  modules/query/native_planning/src/fragment/fragment.cpp
  modules/query/native_planning/src/fragment/fragment_sources.cpp
  modules/query/native_planning/src/fragment/fragment_admission.cpp
  modules/query/native_planning/src/fragment/fragment_plan_copy.cpp
  modules/query/native_planning/src/fragment/fragment_shape.cpp
  modules/query/native_planning/src/fragment/fragment_expand.cpp
  modules/query/native_planning/src/fragment/fragment_replicate_rows.cpp
  modules/query/native_planning/src/fragment/fragment_full_outer_join.cpp
  modules/query/native_planning/src/fragment/fragment_window_limit.cpp
  modules/query/native_planning/src/fragment/fragment_offset.cpp
  modules/query/native_planning/src/fragment/fragment_rank.cpp
  modules/query/native_planning/src/fragment/fragment_lineage.cpp
  modules/query/native_planning/src/fragment/fragment_partition.cpp
  modules/query/native_planning/src/fragment/fragment_range.cpp
  modules/query/native_planning/src/fragment/fragment_serialization.cpp
  modules/query/native_planning/src/fragment/fragment_restore.cpp
  modules/query/native_planning/src/fragment/task.cpp
  modules/query/native_planning/src/fragment/task_file_inputs.cpp
  modules/query/native_planning/src/fragment/task_compilation.cpp
  modules/query/native_planning/src/fragment/task_scan_filters.cpp
  modules/query/native_planning/src/fragment/task_region_restore.cpp
  modules/query/native_planning/src/fragment/distribution.cpp
  modules/query/native_planning/src/fragment/state.cpp
  modules/query/native_planning/src/fragment/optimizer.cpp
  modules/query/native_planning/src/fragment/runtime.cpp
  modules/query/native_planning/src/fragment/range.cpp
  modules/query/native_planning/src/fragment/offset.cpp
  modules/query/native_planning/src/fragment/rank.cpp
  modules/query/native_planning/src/fragment/range_sample.cpp
  modules/query/native_planning/src/fragment/scan_preparation.cpp
  modules/query/native_planning/src/fragment/hash_contract.cpp
  modules/query/native_planning/src/fragment/runtime_functions.cpp)
target_link_libraries(lemo_native_fragment PUBLIC lemo_plan lemo_duckdb_semantics "${DUCKDB_LIBRARY}" Threads::Threads PRIVATE lemo_rdd)
target_include_directories(lemo_native_fragment PUBLIC modules/query/native_planning/include)
