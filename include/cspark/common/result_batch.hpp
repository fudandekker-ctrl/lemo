#pragma once
#include "cspark/common/schema.hpp"
#include <optional>
#include <stdexcept>

namespace cspark {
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
struct ResultLimits {
    uint32_t rows = 1024;
    uint32_t bytes = 1024 * 1024;
    void validate() const {
        if (!rows || rows>1024 || bytes<256 || bytes>1024*1024)
            throw std::invalid_argument("result batch: invalid negotiated limits");
    }
};
} // namespace cspark
