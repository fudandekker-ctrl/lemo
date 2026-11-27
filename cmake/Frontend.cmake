include(${CMAKE_CURRENT_LIST_DIR}/Grpc.cmake)
# Shared source ownership for full and frontend-only builds (root source directory).
include(modules/foundation/common.cmake)
# Stable file hashing is shared by transport and storage, including frontend-only builds.
include(modules/foundation/fingerprint.cmake)
include(modules/foundation/transport.cmake)
include(modules/query/api/protocol.cmake)
include(modules/query/api/bound_query.cmake)

include(modules/cluster/client.cmake)
include(modules/frontend/postgres/runtime.cmake)

# Apply the same public ABI boundaries in full and frontend-only builds.
lemo_forbid_public_dependencies(lemo_query_protocol lemo_transport lemo_grpc_wire)
lemo_forbid_public_dependencies(lemo_query_plan lemo_transport lemo_grpc_wire)
lemo_forbid_public_dependencies(lemo_frontend_runtime lemo_cluster_client lemo_query_plan lemo_transport lemo_grpc_wire)

include(modules/frontend/postgres/server.cmake)
# Enforce the production dependency closure in both build entry points.
set(frontend_allowed lemo_pg lemo_frontend_runtime lemo_cluster_client lemo_query_plan
  lemo_query_plan_wire lemo_query_result_wire
  lemo_query_protocol lemo_transport lemo_endpoint lemo_common lemo_common_headers lemo_storage_headers lemo_fingerprint Threads::Threads lemo_grpc_wire OpenSSL::Crypto)
set(frontend_pending lemo_pg)
set(frontend_seen "")
while(frontend_pending)
  list(POP_FRONT frontend_pending current)
  if(current IN_LIST frontend_seen)
    continue()
  endif()
  list(APPEND frontend_seen "${current}")
  if(current STREQUAL "lemo_grpc_wire")
    continue() # Audited external transport dependency closure.
  endif()
  if(NOT current IN_LIST frontend_allowed)
    message(FATAL_ERROR "Production frontend has unexpected dependency: ${current}")
  endif()
  get_target_property(dependencies ${current} LINK_LIBRARIES)
  if(dependencies)
    list(APPEND frontend_pending ${dependencies})
  endif()
endwhile()
