# Included from the project root; source paths remain root-relative.
lemo_module(lemo_executor modules/engine/executor/src/executor.cpp modules/engine/executor/src/native_plan.cpp modules/engine/executor/src/result_stream.cpp modules/engine/executor/src/output_writer.cpp
  modules/engine/executor/src/shuffle_experiment.cpp)
target_include_directories(lemo_executor SYSTEM PUBLIC "${DUCKDB_INCLUDE_DIR}" "${DUCKDB_ROOT}/source/src/include")
target_link_libraries(lemo_executor PUBLIC lemo_duckdb_types "${DUCKDB_LIBRARY}" Threads::Threads)
target_link_libraries(lemo_executor PRIVATE lemo_storage_base)
target_include_directories(lemo_executor PUBLIC modules/engine/executor/include)
