# Included from the project root; source paths remain root-relative.
lemo_module(lemo_catalog modules/catalog/metastore/src/catalog.cpp modules/catalog/metastore/src/catalog_rpc.cpp)
target_link_libraries(lemo_catalog PUBLIC lemo_common lemo_transport PRIVATE lemo_storage_base SQLite::SQLite3)
target_include_directories(lemo_catalog PUBLIC modules/catalog/metastore/include)
