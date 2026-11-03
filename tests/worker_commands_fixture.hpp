#pragma once
#include <cstdint>

namespace cspark::worker_rpc {
// Test-local notation for legacy fixtures; never sent over the network.
inline constexpr uint8_t submit_command = 2, status_command = 3, capacity_command = 7,
    cancel_command = 8, close_query_command = 9,
    inventory_command = 16,  output_metadata_command = 20, resources_command = 19,
    result_lease_command = 21;
} // namespace cspark::worker_rpc
