# Public headers retain their lemo/... spelling in both build projects.
# Shared by both toolchains and by targets that only use common header contracts.
add_library(lemo_common_headers INTERFACE)
target_include_directories(lemo_common_headers INTERFACE
  "${CMAKE_CURRENT_LIST_DIR}/../modules/foundation/common/include")

add_library(lemo_application_headers INTERFACE)
target_include_directories(lemo_application_headers INTERFACE
  "${CMAKE_CURRENT_LIST_DIR}/../modules/application/include")

add_library(lemo_master_headers INTERFACE)
target_include_directories(lemo_master_headers INTERFACE
  "${CMAKE_CURRENT_LIST_DIR}/../modules/distributed/master/include")

add_library(lemo_native_planning_headers INTERFACE)
target_include_directories(lemo_native_planning_headers INTERFACE
  "${CMAKE_CURRENT_LIST_DIR}/../modules/query/native_planning/include")
