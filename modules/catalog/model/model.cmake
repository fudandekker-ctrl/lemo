# Owned metadata values and existing text codecs, without an RPC client.
lemo_module(lemo_metadata_model modules/catalog/model/src/metadata_model.cpp)
target_link_libraries(lemo_metadata_model PUBLIC lemo_metadata_model_headers lemo_common)
