# Included from the project root; source paths remain root-relative.
lemo_module(lemo_runtime_filter modules/query/runtime_filter/src/program.cpp modules/query/runtime_filter/src/compilation.cpp)
target_link_libraries(lemo_runtime_filter PUBLIC lemo_plan lemo_query_execution_contracts)
target_include_directories(lemo_runtime_filter PUBLIC modules/query/runtime_filter/include)
