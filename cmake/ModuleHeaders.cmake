# Public headers retain their lemo/... spelling in both build projects.
# Shared by both toolchains and by targets that only use common header contracts.
add_library(lemo_common_headers INTERFACE)
target_include_directories(lemo_common_headers INTERFACE
  "${CMAKE_CURRENT_LIST_DIR}/../modules/foundation/common/include")

add_library(lemo_storage_headers INTERFACE)
target_include_directories(lemo_storage_headers INTERFACE
  "${CMAKE_CURRENT_LIST_DIR}/../modules/storage/formats/include")

add_library(lemo_query_integration_headers INTERFACE)
target_include_directories(lemo_query_integration_headers INTERFACE
  "${CMAKE_CURRENT_LIST_DIR}/../modules/query/integration/include")

add_library(lemo_cluster_contracts INTERFACE)
target_include_directories(lemo_cluster_contracts INTERFACE
  "${CMAKE_CURRENT_LIST_DIR}/../modules/cluster/membership/include")

add_library(lemo_master_headers INTERFACE)
target_include_directories(lemo_master_headers INTERFACE
  "${CMAKE_CURRENT_LIST_DIR}/../modules/query/runtime/master/include")

target_link_libraries(lemo_master_headers INTERFACE lemo_cluster_contracts)

add_library(lemo_native_fragment_headers INTERFACE)
target_include_directories(lemo_native_fragment_headers INTERFACE
  "${CMAKE_CURRENT_LIST_DIR}/../modules/query/native_fragment/include")

add_library(lemo_native_planning_headers INTERFACE)
target_include_directories(lemo_native_planning_headers INTERFACE
  "${CMAKE_CURRENT_LIST_DIR}/../modules/query/native_planning/include")

target_link_libraries(lemo_native_planning_headers INTERFACE lemo_native_fragment_headers)

add_library(lemo_metadata_model_headers INTERFACE)
target_include_directories(lemo_metadata_model_headers INTERFACE
  "${CMAKE_CURRENT_LIST_DIR}/../modules/catalog/model/include")
