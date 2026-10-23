#pragma once
#include <cstdint>

namespace cspark::worker_rpc {
// Existing command IDs; framing and generic file/service commands belong to transport.
inline constexpr uint8_t submit_command = 2, status_command = 3, capacity_command = 7,
    cancel_command = 8, close_query_command = 9, release_publication_command = 10,
    release_previous_command = 11, reconcile_publication_command = 12,
    reconcile_previous_command = 13, timings_command = 14, profile_command = 15,
    inventory_command = 16, attempt_timings_command = 17, output_metadata_command = 20, resources_command = 19,
    result_lease_command = 21;
} // namespace cspark::worker_rpc
