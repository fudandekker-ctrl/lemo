# Limit JVM-heavy integration fixtures to one per CTest invocation. Their
# private warehouses/processes remain isolated; lightweight tests may overlap.
# PROCESSORS in TestLabels.cmake independently limits CPU/memory concurrency.
foreach(name IN ITEMS external_catalog hudi_cow hudi_distributed)
  if(TEST ${name})
    set_property(TEST ${name} APPEND PROPERTY RESOURCE_LOCK cspark_hudi_oracle)
  endif()
endforeach()
