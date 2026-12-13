# Managed-runner coverage of selected control-plane owners.
option(LEMO_CORE_COVERAGE "Instrument core control-plane sources for LLVM coverage" OFF)
option(LEMO_PG_COVERAGE "Instrument PostgreSQL frontend sources for LLVM coverage" OFF)
if(LEMO_CORE_COVERAGE OR LEMO_PG_COVERAGE)
  if(NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    message(FATAL_ERROR "Core coverage requires Clang source-based instrumentation")
  endif()
  # Instrumentation selection is metadata, not another compile owner.
  if(LEMO_PG_COVERAGE)
    set(lemo_coverage_manifest pg_coverage_sources.txt)
  else()
    set(lemo_coverage_manifest core_coverage_sources.txt)
  endif()
  file(STRINGS "${CMAKE_CURRENT_SOURCE_DIR}/cmake/${lemo_coverage_manifest}" lemo_core_coverage_sources)
  set_property(SOURCE ${lemo_core_coverage_sources} APPEND PROPERTY COMPILE_OPTIONS
    -fprofile-instr-generate -fcoverage-mapping)
  add_link_options(-fprofile-instr-generate)
endif()

# Private inline/template policies execute in the direct UT translation units.
# Their test source is instrumented, but only production owners are exported.
function(lemo_instrument_pg_contract_test target)
  if(LEMO_PG_COVERAGE)
    target_compile_options(${target} PRIVATE -fprofile-instr-generate -fcoverage-mapping)
  endif()
endfunction()
