#pragma once
#include "lemo/catalyst/plans/logical/statistics.hpp"
#include <unordered_map>

namespace lemo::native_aqe_detail {
// Retain only native values within one authenticated Exchange publication.
// Rebuild AttributeMap in the requesting planning frame. A reused view with a
// new ExprId never inherits a column by name or ordinal.
struct RuntimeStatistics {
    catalyst::BigInt bytes, rows;
    struct Column {
        catalyst::QualifiedNative<duckdb::LogicalType> type;
        catalyst::QualifiedNative<catalyst::ColumnStat> stats;
    };
    std::unordered_map<catalyst::ExprId, Column, catalyst::ExprIdHash> columns = {};

    catalyst::Statistics project(const std::vector<catalyst::AttributePtr> &output) const {
        catalyst::AttributeMap<catalyst::ColumnStat>::Entries entries;
        for (const auto &attribute : output) {
            const auto it = columns.find(attribute->expr_id());
            if (it != columns.end() && attribute->data_type().EqualsIncludingCollation(it->second.type.get()))
                entries.emplace_back(attribute, it->second.stats.get());
        }
        return catalyst::Statistics(bytes, rows, catalyst::AttributeMap<catalyst::ColumnStat>(std::move(entries)), true);
    }
    template<class Exchange> catalyst::Statistics for_exchange(const Exchange &exchange) const {
        if (columns.empty()) return catalyst::Statistics(bytes, rows, {}, true);
        return project(exchange->output());
    }
};
} // namespace lemo::native_aqe_detail
