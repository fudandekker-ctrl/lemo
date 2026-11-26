# Included from the project root; source paths remain root-relative.
lemo_module(lemo_planning_heap modules/foundation/planning_memory/heap/src/planning_heap.cpp)
target_link_libraries(lemo_planning_heap PUBLIC lemo_planning_owner cspark_cppgc)

target_include_directories(lemo_planning_heap PUBLIC modules/foundation/planning_memory/heap/include)
