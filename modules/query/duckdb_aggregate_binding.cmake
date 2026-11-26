# Included from the project root; source paths remain root-relative.
lemo_module(lemo_native_state_binding modules/query/native_planning/src/state_binding/aggregate_state_binding.cpp)
target_link_libraries(lemo_native_state_binding PUBLIC lemo_catalyst_duckdb lemo_native_fragment)
