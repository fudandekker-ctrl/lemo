# Native EP candidate generation; the Spark source rules keep their existing owner.
add_library(lemo_native_adaptive_headers INTERFACE)
target_include_directories(lemo_native_adaptive_headers INTERFACE modules/query/adaptive/native/include)
target_link_libraries(lemo_native_adaptive_headers INTERFACE lemo_compilation_contracts lemo_stage_statistics_headers)
lemo_module(lemo_native_adaptive_planning
  modules/query/adaptive/native/src/coalesce_sizing.cpp
  modules/query/adaptive/native/src/shuffle_reads.cpp
  modules/query/adaptive/native/src/selection.cpp
  modules/query/adaptive/native/src/physical_candidates.cpp)
target_link_libraries(lemo_native_adaptive_planning PUBLIC lemo_native_adaptive_headers lemo_stage_statistics)
# Compatibility Master includes export declarations, never candidate implementations.
target_link_libraries(lemo_master_headers INTERFACE lemo_native_adaptive_headers)
