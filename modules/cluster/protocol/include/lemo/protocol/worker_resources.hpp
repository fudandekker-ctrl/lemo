#pragma once
#include <cstdint>
#include <optional>
#include <string>

namespace lemo {
// Shared Worker totals. Slots control admission without dividing instance budgets.
struct WorkerResourceConfig {
    std::string mode = "shared";
    uint32_t slots = 2;
    uint64_t threads = 4, memory_bytes = 512000000;
    std::optional<uint64_t> max_temp_bytes;
    bool process_partial = false;
};
bool operator==(const WorkerResourceConfig &, const WorkerResourceConfig &);
bool operator!=(const WorkerResourceConfig &, const WorkerResourceConfig &);
void validate_worker_resources(const WorkerResourceConfig &);
std::string encode_worker_resources(const WorkerResourceConfig &);
WorkerResourceConfig decode_worker_resources(const std::string &);
struct WorkerResourceStatus {
    uint64_t revision = 1, target_revision = 1, confirmed_revision = 0;
    std::string state = "applied", request_id, error;
    WorkerResourceConfig effective, target;
};
void validate_worker_resource_status(const WorkerResourceStatus &);
std::string encode_worker_resource_status(const WorkerResourceStatus &);
WorkerResourceStatus decode_worker_resource_status(const std::string &);
} // namespace lemo
