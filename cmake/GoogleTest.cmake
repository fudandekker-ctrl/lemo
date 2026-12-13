function(lemo_prepare_googletest)
  include(FetchContent)

  # Use the same verified upstream source as the HDFS test dependency.
  set(INSTALL_GTEST OFF CACHE BOOL "Install GoogleTest with Lemo" FORCE)
  set(BUILD_GMOCK OFF CACHE BOOL "Build GoogleMock with Lemo" FORCE)
  if(POLICY CMP0135)
    cmake_policy(SET CMP0135 NEW)
  endif()
  FetchContent_Declare(lemo_googletest
    URL https://codeload.github.com/google/googletest/zip/703bd9caab50b139428cea1aaff9974ebee5742e
    URL_HASH SHA256=2db427be8b258ad401177c411c2a7c2f6bc78548a04f1a23576cc62616d9cd38
  )
  FetchContent_MakeAvailable(lemo_googletest)

  if(APPLE)
    # The SDK POSIX regex declarations are incompatible with strict C++.
    target_compile_definitions(gtest PUBLIC GTEST_HAS_POSIX_RE=0)
  endif()
endfunction()

function(lemo_use_googletest target)
  if(NOT TARGET gtest)
    lemo_prepare_googletest()
  endif()
  target_link_libraries(${target} PRIVATE gtest)
  target_include_directories(${target} PRIVATE "${CMAKE_CURRENT_FUNCTION_LIST_DIR}/../tests/support")
  lemo_label_googletest(${ARGN})
endfunction()

function(lemo_label_googletest)
  foreach(name IN LISTS ARGN)
    set_property(TEST ${name} APPEND PROPERTY LABELS googletest)
    set_property(TEST ${name} APPEND PROPERTY ENVIRONMENT "LEMO_GTEST_ENTRY=${name}")
  endforeach()
endfunction()


function(lemo_enable_it_scenarios)
  if(NOT TARGET lemo_it_scenario_test)
    add_executable(lemo_it_scenario_test "${CMAKE_CURRENT_FUNCTION_LIST_DIR}/../tests/support/it_scenario.cpp")
    lemo_use_googletest(lemo_it_scenario_test)
  endif()
endfunction()
