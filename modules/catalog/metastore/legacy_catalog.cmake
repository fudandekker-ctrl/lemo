# Legacy catalog values, store, RPC client and service have distinct owners.
add_library(lemo_catalog_model INTERFACE)
target_include_directories(lemo_catalog_model INTERFACE modules/catalog/model/include)
target_link_libraries(lemo_catalog_model INTERFACE lemo_common)

lemo_module(lemo_catalog modules/catalog/metastore/src/catalog.cpp)
target_link_libraries(lemo_catalog PUBLIC lemo_catalog_model PRIVATE lemo_storage_base SQLite::SQLite3)
target_include_directories(lemo_catalog PUBLIC modules/catalog/metastore/include)

# One private conversion implementation shared by client and service.
lemo_module(lemo_catalog_wire modules/catalog/metastore/src/catalog_wire.cpp)
target_link_libraries(lemo_catalog_wire PRIVATE lemo_catalog_model lemo_transport)

lemo_module(lemo_catalog_client modules/catalog/metastore/src/catalog_client.cpp)
target_link_libraries(lemo_catalog_client PUBLIC lemo_catalog_model lemo_endpoint
  PRIVATE lemo_catalog_wire lemo_transport)
target_include_directories(lemo_catalog_client PUBLIC modules/catalog/metastore/include)

lemo_module(lemo_catalog_rpc modules/catalog/metastore/src/catalog_rpc.cpp)
target_link_libraries(lemo_catalog_rpc PUBLIC lemo_catalog_model
  PRIVATE lemo_catalog lemo_catalog_wire lemo_transport)
target_include_directories(lemo_catalog_rpc PUBLIC modules/catalog/metastore/include)
