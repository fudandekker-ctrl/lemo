# Included from the project root; source paths remain root-relative.
lemo_module(lemo_metadata_client modules/catalog/metastore/src/metadata_rpc_client.cpp modules/catalog/metastore/src/metadata_wire.cpp)
target_link_libraries(lemo_metadata_client PUBLIC lemo_metadata_model lemo_endpoint PRIVATE lemo_transport)
target_include_directories(lemo_metadata_client PUBLIC modules/catalog/metastore/include)
