#pragma once
#include <cstdint>
#include <stdexcept>
#include <string>
#include <utility>

namespace lemo {
struct CachePartitionUnavailable final : std::runtime_error {
    uint64_t generation;
    uint32_t partition;
    bool dispatched;
    CachePartitionUnavailable(uint64_t generation, uint32_t partition, bool dispatched = false)
        : std::runtime_error("cache partition unavailable"), generation(generation), partition(partition),
          dispatched(dispatched) {}
};
struct ClusterQueryError : std::runtime_error {
    std::string sqlstate;
    ClusterQueryError(std::string state, const std::string &message)
        : std::runtime_error(message), sqlstate(std::move(state)) {}
};
} // namespace lemo
