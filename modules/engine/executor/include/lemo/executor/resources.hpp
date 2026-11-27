#pragma once
#include <cstdint>
#include <optional>

namespace lemo {
struct ExecutorResources {
    uint64_t threads = 2;
    uint64_t memory_bytes = 256000000; // DuckDB decimal MB, preserving the original 256MB.
    // Unset preserves DuckDB's default; zero disables disk spill. Shared by all connections.
    std::optional<uint64_t> max_temp_bytes = std::nullopt;
    bool process_partial = false;
    void validate() const;
};
} // namespace lemo
