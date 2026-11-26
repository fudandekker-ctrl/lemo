  add_executable(catalyst_trees_test modules/query/catalyst/tests/trees_test.cpp)
  target_link_libraries(catalyst_trees_test PRIVATE lemo_catalyst)
  add_test(NAME catalyst_trees COMMAND catalyst_trees_test)
  set_tests_properties(catalyst_trees PROPERTIES TIMEOUT 30)
