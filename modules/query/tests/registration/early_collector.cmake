  add_executable(planning_collector_test modules/query/catalyst/tests/planning_collector_test.cpp)
  target_link_libraries(planning_collector_test PRIVATE cspark_cppgc Threads::Threads)
  add_test(NAME planning_collector COMMAND planning_collector_test)
  set_tests_properties(planning_collector PROPERTIES TIMEOUT 30)
