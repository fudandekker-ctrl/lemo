# Included from the project root; source paths remain root-relative.
lemo_module(lemo_native_source modules/query/native_planning/src/fixed_source.cpp)
target_link_libraries(lemo_native_source PUBLIC lemo_plan lemo_query_plan)
