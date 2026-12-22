#pragma once

#include "lemo/common/schema.hpp"
#include <optional>

namespace lemo::partial_group_detail {
// DuckDB 2.0.0 ParquetWriter physical widths, before levels and page encoding.
// Use the actual state carrier, never sizeof(state) or the final SQL result.
inline std::optional<uint64_t> plain_width(const DataType &type) {
    switch (type.kind) {
    case TypeKind::TinyInt:
    case TypeKind::SmallInt:
    case TypeKind::Integer:
    case TypeKind::UTinyInt:
    case TypeKind::USmallInt:
    case TypeKind::UInteger:
    case TypeKind::Float:
    case TypeKind::Date:
        return 4;
    case TypeKind::BigInt:
    case TypeKind::UBigInt:
    case TypeKind::Double:
    case TypeKind::Time:
    case TypeKind::Timestamp:
    case TypeKind::TimestampTz:
        return 8;
    case TypeKind::Uuid:
        return 16;
    case TypeKind::Decimal:
        if (!type.precision || type.precision > 38 || type.scale > type.precision) return {};
        return type.precision <= 9 ? 4 : type.precision <= 18 ? 8 : 16;
    default:
        return {}; // Includes packed BOOLEAN, variable-size and nested carriers.
    }
}

struct PlainLayout {
    uint64_t key;
    uint64_t states;
    std::optional<uint64_t> state_values(uint64_t rows) const {
        if (!states || rows > UINT64_MAX / states) return {};
        return states * rows;
    }
    std::optional<uint64_t> values(uint64_t rows) const {
        if (states > UINT64_MAX - key) return {};
        const auto width = key + states;
        if (!width || rows > UINT64_MAX / width) return {};
        return width * rows;
    }
};

// A validated single-key Partial has a grouping prefix followed by state columns.
inline std::optional<PlainLayout> plain_layout(const Schema &schema) {
    if (schema.size() < 2) return {};
    const auto key = plain_width(schema.front().type);
    if (!key) return {};
    uint64_t states = 0;
    for (size_t i = 1; i < schema.size(); ++i) {
        const auto width = plain_width(schema[i].type);
        if (!width || *width > UINT64_MAX - states) return {};
        states += *width;
    }
    return PlainLayout{*key, states};
}
} // namespace lemo::partial_group_detail
