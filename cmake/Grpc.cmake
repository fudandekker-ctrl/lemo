# Build each process/toolchain's dependencies from the same immutable git tree.
get_filename_component(CSPARK_ROOT "${CMAKE_CURRENT_LIST_DIR}/.." ABSOLUTE)
set(CSPARK_GRPC_SOURCE "${CSPARK_ROOT}/.deps/test-runner/grpc-1.76.0" CACHE PATH "Pinned gRPC source")
find_package(Python3 REQUIRED COMPONENTS Interpreter)
execute_process(COMMAND "${Python3_EXECUTABLE}" "${CSPARK_ROOT}/scripts/bootstrap_grpc.py"
  --destination "${CSPARK_GRPC_SOURCE}" --check-only RESULT_VARIABLE grpc_result)
if(NOT grpc_result EQUAL 0)
  message(FATAL_ERROR "Pinned gRPC source missing or modified; prepare through scripts/run_tests.py")
endif()
foreach(provider IN ITEMS ABSL CARES PROTOBUF RE2 SSL ZLIB)
  set(gRPC_${provider}_PROVIDER module CACHE STRING "Use checksum-pinned sources" FORCE)
endforeach()
set(ABSL_ROOT_DIR "${CSPARK_GRPC_SOURCE}/third_party/abseil-cpp" CACHE PATH "" FORCE)
set(CARES_ROOT_DIR "${CSPARK_GRPC_SOURCE}/third_party/cares/cares" CACHE PATH "" FORCE)
set(PROTOBUF_ROOT_DIR "${CSPARK_GRPC_SOURCE}/third_party/protobuf" CACHE PATH "" FORCE)
set(RE2_ROOT_DIR "${CSPARK_GRPC_SOURCE}/third_party/re2" CACHE PATH "" FORCE)
set(BORINGSSL_ROOT_DIR "${CSPARK_GRPC_SOURCE}/third_party/boringssl-with-bazel" CACHE PATH "" FORCE)
set(ZLIB_ROOT_DIR "${CSPARK_GRPC_SOURCE}/third_party/zlib" CACHE PATH "" FORCE)
set(gRPC_BUILD_CODEGEN ON CACHE BOOL "" FORCE)
set(gRPC_BUILD_GRPC_CPP_PLUGIN ON CACHE BOOL "" FORCE)
set(RENAME_ZCONF OFF CACHE BOOL "Keep dependency sources immutable" FORCE)
set(gRPC_BUILD_TESTS OFF CACHE BOOL "" FORCE)
set(RE2_BUILD_TESTING OFF CACHE BOOL "Embedded dependency; not project tests" FORCE)
set(ZLIB_BUILD_EXAMPLES OFF CACHE BOOL "Embedded dependency; not project tests" FORCE)
set(gRPC_INSTALL OFF CACHE BOOL "" FORCE)
set(gRPC_BUILD_GRPC_CSHARP_PLUGIN OFF CACHE BOOL "" FORCE)
set(gRPC_BUILD_GRPC_NODE_PLUGIN OFF CACHE BOOL "" FORCE)
set(gRPC_BUILD_GRPC_OBJECTIVE_C_PLUGIN OFF CACHE BOOL "" FORCE)
set(gRPC_BUILD_GRPC_PHP_PLUGIN OFF CACHE BOOL "" FORCE)
set(gRPC_BUILD_GRPC_PYTHON_PLUGIN OFF CACHE BOOL "" FORCE)
set(gRPC_BUILD_GRPC_RUBY_PLUGIN OFF CACHE BOOL "" FORCE)
set(protobuf_BUILD_TESTS OFF CACHE BOOL "" FORCE)
set(protobuf_INSTALL OFF CACHE BOOL "" FORCE)
set(utf8_range_ENABLE_INSTALL OFF CACHE BOOL "" FORCE)
set(ABSL_PROPAGATE_CXX_STD ON CACHE BOOL "" FORCE)
add_subdirectory("${CSPARK_GRPC_SOURCE}" "${CMAKE_BINARY_DIR}/grpc" EXCLUDE_FROM_ALL)
# Keeping the checked-in zconf.h avoids zlib's source-tree rename. Propagate
# the same detected feature that its generated zconf.h would otherwise define.
if(Z_HAVE_UNISTD_H)
  target_compile_definitions(zlibstatic PRIVATE Z_HAVE_UNISTD_H)
  target_compile_definitions(zlib PRIVATE Z_HAVE_UNISTD_H)
endif()
set(transport_generated "${CMAKE_BINARY_DIR}/generated")
file(MAKE_DIRECTORY "${transport_generated}")
add_custom_command(OUTPUT
  "${transport_generated}/transport.pb.cc" "${transport_generated}/transport.pb.h"
  "${transport_generated}/transport.grpc.pb.cc" "${transport_generated}/transport.grpc.pb.h"
  "${transport_generated}/transport_pb2.py"
  COMMAND $<TARGET_FILE:protobuf::protoc> --proto_path=${CSPARK_ROOT}/proto
    --python_out=${transport_generated} --cpp_out=${transport_generated} --grpc_out=${transport_generated}
    --plugin=protoc-gen-grpc=$<TARGET_FILE:grpc_cpp_plugin> "${CSPARK_ROOT}/proto/transport.proto"
  DEPENDS "${CSPARK_ROOT}/proto/transport.proto" protobuf::protoc grpc_cpp_plugin VERBATIM)
add_library(cspark_grpc_wire STATIC "${transport_generated}/transport.pb.cc" "${transport_generated}/transport.grpc.pb.cc")
set_target_properties(cspark_grpc_wire PROPERTIES POSITION_INDEPENDENT_CODE ON)
target_include_directories(cspark_grpc_wire SYSTEM PUBLIC "${transport_generated}")
target_link_libraries(cspark_grpc_wire PUBLIC grpc++ protobuf::libprotobuf)
