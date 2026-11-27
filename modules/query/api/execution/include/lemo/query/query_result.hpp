#pragma once
#include "lemo/protocol/remote_task.hpp"
#include <filesystem>
#include <vector>

namespace lemo {
struct RemoteResultFile {
    TaskIdentity identity;
    uint32_t output = 0;
    Endpoint owner;
    std::string incarnation, key;
    uint64_t bytes = 0;
    std::string sha256;
    std::string archive_worker; // Stable owner for retained results across process incarnations.
};
enum class QueryResultDelivery { LocalFile, RemotePartitions };
// Published query output. Remote references retain their Worker leases; local
// delivery owns the published file. Remote consumers renew/release Worker leases.
// Neither form authorizes table commit.
struct DeliveredQueryResult {
    std::filesystem::path artifact; // Local delivery only.
    std::vector<RemoteResultFile> remote_files;
    // Local payload fingerprint, or deterministic in-memory remote metadata fingerprint.
    uint64_t bytes = 0;
    std::string sha256;
    bool sealed_empty = false; // Validated zero-task result, not a missing payload.
};
} // namespace lemo
