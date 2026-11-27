# Shared in-process compilation descriptions and mandatory policy checks.
lemo_module(lemo_compilation_contracts modules/query/compilation/src/adaptive_read_policy.cpp)
target_link_libraries(lemo_compilation_contracts PUBLIC lemo_plan)
target_include_directories(lemo_compilation_contracts PUBLIC modules/query/compilation/include)
# Runtime role headers consume the same contracts, not compiler implementation.
target_link_libraries(lemo_master_headers INTERFACE lemo_compilation_contracts)
