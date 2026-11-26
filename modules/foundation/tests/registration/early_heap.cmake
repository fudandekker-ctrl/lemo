  add_executable(planning_heap_test modules/foundation/planning_memory/heap/tests/planning_heap_test.cpp)
  target_link_libraries(planning_heap_test PRIVATE lemo_planning_heap)
  add_test(NAME planning_heap COMMAND planning_heap_test)
  set_tests_properties(planning_heap PROPERTIES TIMEOUT 30)
