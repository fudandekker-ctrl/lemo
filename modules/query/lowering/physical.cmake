# Static physical preparation and lowering, independent of Master runtime.
lemo_module(lemo_physical_compilation
  modules/query/lowering/physical/src/physical.cpp
  modules/query/lowering/physical/src/physical_rdd.cpp
  modules/query/lowering/physical/src/physical_stages.cpp
  modules/query/lowering/physical/src/physical_fragment.cpp
  modules/query/lowering/physical/src/physical_regions.cpp
  modules/query/lowering/physical/src/output.cpp
  modules/query/lowering/physical/src/adaptive_compilation.cpp)
target_link_libraries(lemo_physical_compilation PUBLIC lemo_compilation_contracts PRIVATE lemo_common)
