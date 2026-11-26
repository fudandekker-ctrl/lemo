# Included from the project root; source paths remain root-relative.
lemo_module(lemo_metadata_client modules/data/metadata/src/metadata_client.cpp modules/data/metadata/src/metadata_rpc_client.cpp modules/data/metadata/src/metadata_wire.cpp)
target_link_libraries(lemo_metadata_client PUBLIC lemo_common lemo_transport)
target_include_directories(lemo_metadata_client PUBLIC modules/data/metadata/include)
