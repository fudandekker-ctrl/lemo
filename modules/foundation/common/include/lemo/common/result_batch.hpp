#pragma once
#include "lemo/common/schema.hpp"
#include <optional>
#include <stdexcept>

namespace lemo {
// Values have canonical textual scalar form under an explicit Schema. Strings
// retain their bytes (including NUL); PG-specific representability is separate.
using ResultCell = std::optional<std::string>;
using ResultRow = std::vector<ResultCell>;
struct ResultBatch {
    uint64_t sequence = 0;
    uint32_t columns = 0;
    bool end = false;
    std::vector<ResultRow> rows;
};
// Bound reassembly independently of the negotiated per-RPC budget.
inline constexpr size_t max_result_row_bytes = 64 * 1024 * 1024;
struct ResultLimits {
    uint32_t rows = 1024;
    uint32_t bytes = 1024 * 1024;
    void validate() const {
        if (!rows || rows>1024 || bytes<256 || bytes>1024*1024)
            throw std::invalid_argument("result batch: invalid negotiated limits");
    }
};
} // namespace lemo
