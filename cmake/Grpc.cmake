set(LEMO_GRPC_PREFIX "" CACHE PATH "Verified gRPC install prepared by the test runner")
get_filename_component(LEMO_ROOT "${CMAKE_CURRENT_LIST_DIR}/.." ABSOLUTE)
if(LEMO_GRPC_PREFIX)
  list(PREPEND CMAKE_PREFIX_PATH "${LEMO_GRPC_PREFIX}")
  # find_package otherwise prefers a still-existing *_DIR cached for an older
  # prefix, even with PATHS/NO_DEFAULT_PATH. Keep one verified ABI per build.
  foreach(package IN ITEMS Protobuf gRPC absl c-ares re2 utf8_range)
    string(TOLOWER "${package}" package_directory)
    set(${package}_DIR "${LEMO_GRPC_PREFIX}/lib/cmake/${package_directory}"
        CACHE PATH "Verified dependency package" FORCE)
  endforeach()
  find_package(Protobuf CONFIG REQUIRED PATHS "${LEMO_GRPC_PREFIX}/lib/cmake/protobuf" NO_DEFAULT_PATH)
  find_package(gRPC CONFIG REQUIRED PATHS "${LEMO_GRPC_PREFIX}/lib/cmake/grpc" NO_DEFAULT_PATH)
  add_library(grpc++ ALIAS gRPC::grpc++)
  add_executable(grpc_cpp_plugin ALIAS gRPC::grpc_cpp_plugin)
else()
  include("${CMAKE_CURRENT_LIST_DIR}/GrpcSource.cmake")
endif()
# Sources belong to their modules; preserve the existing two descriptor/file
# identities by concatenating unchanged source fragments before protoc.
find_package(Python3 REQUIRED COMPONENTS Interpreter)
set(protocol_schema_dir "${CMAKE_BINARY_DIR}/wire-schema")
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS
  "${LEMO_ROOT}/cmake/protocol_sources.json")
file(READ "${LEMO_ROOT}/cmake/protocol_sources.json" protocol_specification)
set(protocol_fragments)
foreach(schema IN ITEMS values.proto transport.proto)
  string(JSON fragment_count LENGTH "${protocol_specification}" schemas "${schema}")
  math(EXPR fragment_last "${fragment_count} - 1")
  foreach(index RANGE 0 ${fragment_last})
    string(JSON fragment GET "${protocol_specification}" schemas "${schema}" ${index})
    list(APPEND protocol_fragments "${LEMO_ROOT}/${fragment}")
  endforeach()
endforeach()
add_custom_command(OUTPUT "${protocol_schema_dir}/values.proto" "${protocol_schema_dir}/transport.proto"
  COMMAND "${Python3_EXECUTABLE}" "${LEMO_ROOT}/scripts/assemble_protocols.py"
    --root "${LEMO_ROOT}" --output "${protocol_schema_dir}"
  DEPENDS ${protocol_fragments} "${LEMO_ROOT}/cmake/protocol_sources.json"
    "${LEMO_ROOT}/scripts/assemble_protocols.py" VERBATIM)
set(transport_generated "${CMAKE_BINARY_DIR}/generated")
file(MAKE_DIRECTORY "${transport_generated}")
set(grpc_generated_sources)
foreach(proto IN ITEMS values transport)
  add_custom_command(OUTPUT
    "${transport_generated}/${proto}.pb.cc" "${transport_generated}/${proto}.pb.h"
    "${transport_generated}/${proto}.grpc.pb.cc" "${transport_generated}/${proto}.grpc.pb.h"
    "${transport_generated}/${proto}_pb2.py"
    COMMAND $<TARGET_FILE:protobuf::protoc> --proto_path=${protocol_schema_dir}
      --python_out=${transport_generated} --cpp_out=${transport_generated} --grpc_out=${transport_generated}
      --plugin=protoc-gen-grpc=$<TARGET_FILE:grpc_cpp_plugin> "${protocol_schema_dir}/${proto}.proto"
    DEPENDS "${protocol_schema_dir}/${proto}.proto" "${protocol_schema_dir}/values.proto" protobuf::protoc grpc_cpp_plugin VERBATIM)
  list(APPEND grpc_generated_sources "${transport_generated}/${proto}.pb.cc" "${transport_generated}/${proto}.grpc.pb.cc")
endforeach()
add_library(lemo_grpc_wire STATIC ${grpc_generated_sources})
set_target_properties(lemo_grpc_wire PROPERTIES POSITION_INDEPENDENT_CODE ON)
target_include_directories(lemo_grpc_wire SYSTEM PUBLIC "${transport_generated}")
target_link_libraries(lemo_grpc_wire PUBLIC grpc++ protobuf::libprotobuf)
