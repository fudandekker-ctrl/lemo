#pragma once
#include "lemo/protocol/task.hpp"

namespace lemo {
enum class CacheControlAction { Register, Publish, Invalidate, Release };
struct CacheControlRequest {
    CacheControlAction action;
    std::string registration;
    uint64_t cache_id = 0;
    uint64_t registration_epoch = 0; // Returned by Register, required for subsequent operations.
    uint64_t partition_version = 0;
    uint32_t partition = 0;
    uint32_t partition_count = 0;
    uint64_t bytes = 0; // Registration budget or published file size.
    TaskIdentity attempt;
    uint32_t output_port = 0, output_partition = 0;
    std::string sha256;
    bool terminal_rejection = false;
};
struct CacheControlReply {
    std::string state;
    std::string artifact_key;
    uint64_t registration_epoch = 0;
};
} // namespace lemo
