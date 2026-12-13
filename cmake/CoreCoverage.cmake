# Managed-runner coverage of selected control-plane owners.
option(LEMO_CORE_COVERAGE "Instrument core control-plane sources for LLVM coverage" OFF)
if(LEMO_CORE_COVERAGE)
  if(NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    message(FATAL_ERROR "Core coverage requires Clang source-based instrumentation")
  endif()
  # Instrumentation selection is metadata, not another compile owner.
  file(STRINGS "${CMAKE_CURRENT_SOURCE_DIR}/cmake/core_coverage_sources.txt" lemo_core_coverage_sources)
  set_property(SOURCE ${lemo_core_coverage_sources} APPEND PROPERTY COMPILE_OPTIONS
    -fprofile-instr-generate -fcoverage-mapping)
  add_link_options(-fprofile-instr-generate)
endif()
