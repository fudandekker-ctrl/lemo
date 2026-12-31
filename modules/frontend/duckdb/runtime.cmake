# Keep client-to-frontend SQL out of the internal Master/Worker service descriptor.
set(duckdb_schema_dir "${CMAKE_SOURCE_DIR}/modules/frontend/duckdb/protocol")
set(duckdb_wire "${transport_generated}/duckdb_frontend")
add_custom_command(OUTPUT "${duckdb_wire}_pb2.py" "${duckdb_wire}.pb.cc" "${duckdb_wire}.pb.h"
    "${duckdb_wire}.grpc.pb.cc" "${duckdb_wire}.grpc.pb.h"
  COMMAND $<TARGET_FILE:protobuf::protoc> --proto_path=${duckdb_schema_dir} --proto_path=${protocol_schema_dir}
    --python_out=${transport_generated} --cpp_out=${transport_generated} --grpc_out=${transport_generated}
    --plugin=protoc-gen-grpc=$<TARGET_FILE:grpc_cpp_plugin> "${duckdb_schema_dir}/duckdb_frontend.proto"
  DEPENDS "${duckdb_schema_dir}/duckdb_frontend.proto" "${protocol_schema_dir}/transport.proto"
    "${protocol_schema_dir}/values.proto" protobuf::protoc grpc_cpp_plugin VERBATIM)
add_library(lemo_duckdb_frontend_wire STATIC "${duckdb_wire}.pb.cc" "${duckdb_wire}.grpc.pb.cc")
target_link_libraries(lemo_duckdb_frontend_wire PUBLIC lemo_grpc_wire)

lemo_module(lemo_frontend_duckdb
  modules/frontend/duckdb/src/adapter.cpp
  modules/frontend/duckdb/src/cli.cpp
  modules/frontend/duckdb/src/service.cpp)
target_include_directories(lemo_frontend_duckdb PUBLIC modules/frontend/duckdb/include)
target_link_libraries(lemo_frontend_duckdb PRIVATE lemo_duckdb_types lemo_cluster_client
  lemo_duckdb_frontend_wire lemo_fingerprint)
