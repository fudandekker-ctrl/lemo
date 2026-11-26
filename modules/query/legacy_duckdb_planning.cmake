# Included from the project root; source paths remain root-relative.
lemo_module(lemo_duckdb_planning
  modules/query/native_planning/src/query/query.cpp
  modules/query/native_planning/src/query/query_sources.cpp
  modules/query/native_planning/src/query/query_partition_values.cpp
  modules/query/native_planning/src/query/analysis.cpp
  modules/query/native_planning/src/query/filter_proof.cpp
  modules/query/native_planning/src/query/physical.cpp
  modules/query/native_planning/src/query/physical_partition_validation.cpp
  modules/query/native_planning/src/query/physical_session_regions.cpp
  modules/query/native_planning/src/query/physical_session_normalization.cpp
  modules/query/native_planning/src/query/physical_session_keys.cpp
  modules/query/native_planning/src/query/physical_session_build.cpp
  modules/query/native_planning/src/query/physical_session_rewrite.cpp
  modules/query/native_planning/src/query/physical_session_offset.cpp
  modules/query/native_planning/src/query/physical_session_generator.cpp
  modules/query/native_planning/src/query/physical_session_window_coordinates.cpp
  modules/query/native_planning/src/query/physical_session_window_aggregate.cpp
  modules/query/native_planning/src/query/physical_session_window_rank.cpp
  modules/query/native_planning/src/query/physical_session_window_bounded.cpp
  modules/query/native_planning/src/query/physical_session_window_state.cpp
  modules/query/native_planning/src/query/physical_session_window_frames.cpp
  modules/query/native_planning/src/query/physical_session_encode.cpp
  modules/query/native_planning/src/query/physical_session_fragment_checks.cpp
  modules/query/native_planning/src/query/physical_session_validation.cpp
  modules/query/native_planning/src/query/physical_builder_common.cpp
  modules/query/native_planning/src/query/physical_range.cpp
  modules/query/native_planning/src/query/physical_aggregate.cpp
  modules/query/native_planning/src/query/physical_closed.cpp
  modules/query/native_planning/src/query/physical_closed_scalar.cpp
  modules/query/native_planning/src/query/physical_closed_aggregate.cpp
  modules/query/native_planning/src/query/physical_shared.cpp
  modules/query/native_planning/src/query/physical_window.cpp
  modules/query/native_planning/src/query/exchange_reuse.cpp
  modules/query/native_planning/src/query/adaptive.cpp
  modules/query/native_planning/src/query/query_binding.cpp)
target_include_directories(lemo_duckdb_planning SYSTEM PUBLIC "${DUCKDB_INCLUDE_DIR}" "${DUCKDB_ROOT}/source/src/include")
target_link_libraries(lemo_duckdb_planning PUBLIC lemo_native_source lemo_native_fragment lemo_native_state_binding lemo_catalyst_duckdb)
