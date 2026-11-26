# Included from the project root; source paths remain root-relative.
lemo_module(lemo_planning_owner modules/query/execution/src/planning_owner_executor.cpp)
target_link_libraries(lemo_planning_owner PUBLIC Threads::Threads)
target_include_directories(lemo_planning_owner PUBLIC modules/query/execution/include)
