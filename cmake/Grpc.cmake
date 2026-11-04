set(CSPARK_GRPC_PREFIX "" CACHE PATH "Verified gRPC install prepared by the test runner")
get_filename_component(CSPARK_ROOT "${CMAKE_CURRENT_LIST_DIR}/.." ABSOLUTE)
if(CSPARK_GRPC_PREFIX)
  list(PREPEND CMAKE_PREFIX_PATH "${CSPARK_GRPC_PREFIX}")
  # find_package otherwise prefers a still-existing *_DIR cached for an older
  # prefix, even with PATHS/NO_DEFAULT_PATH. Keep one verified ABI per build.
  foreach(package IN ITEMS Protobuf gRPC absl c-ares re2 utf8_range)
    string(TOLOWER "${package}" package_directory)
    set(${package}_DIR "${CSPARK_GRPC_PREFIX}/lib/cmake/${package_directory}"
        CACHE PATH "Verified dependency package" FORCE)
  endforeach()
  find_package(Protobuf CONFIG REQUIRED PATHS "${CSPARK_GRPC_PREFIX}/lib/cmake/protobuf" NO_DEFAULT_PATH)
  find_package(gRPC CONFIG REQUIRED PATHS "${CSPARK_GRPC_PREFIX}/lib/cmake/grpc" NO_DEFAULT_PATH)
  add_library(grpc++ ALIAS gRPC::grpc++)
  add_executable(grpc_cpp_plugin ALIAS gRPC::grpc_cpp_plugin)
else()
  include("${CMAKE_CURRENT_LIST_DIR}/GrpcSource.cmake")
endif()
set(transport_generated "${CMAKE_BINARY_DIR}/generated")
file(MAKE_DIRECTORY "${transport_generated}")
set(grpc_generated_sources)
foreach(proto IN ITEMS values transport)
  add_custom_command(OUTPUT
    "${transport_generated}/${proto}.pb.cc" "${transport_generated}/${proto}.pb.h"
    "${transport_generated}/${proto}.grpc.pb.cc" "${transport_generated}/${proto}.grpc.pb.h"
    "${transport_generated}/${proto}_pb2.py"
    COMMAND $<TARGET_FILE:protobuf::protoc> --proto_path=${CSPARK_ROOT}/proto
      --python_out=${transport_generated} --cpp_out=${transport_generated} --grpc_out=${transport_generated}
      --plugin=protoc-gen-grpc=$<TARGET_FILE:grpc_cpp_plugin> "${CSPARK_ROOT}/proto/${proto}.proto"
    DEPENDS "${CSPARK_ROOT}/proto/${proto}.proto" "${CSPARK_ROOT}/proto/values.proto" protobuf::protoc grpc_cpp_plugin VERBATIM)
  list(APPEND grpc_generated_sources "${transport_generated}/${proto}.pb.cc" "${transport_generated}/${proto}.grpc.pb.cc")
endforeach()
add_library(cspark_grpc_wire STATIC ${grpc_generated_sources})
set_target_properties(cspark_grpc_wire PROPERTIES POSITION_INDEPENDENT_CODE ON)
target_include_directories(cspark_grpc_wire SYSTEM PUBLIC "${transport_generated}")
target_link_libraries(cspark_grpc_wire PUBLIC grpc++ protobuf::libprotobuf)
