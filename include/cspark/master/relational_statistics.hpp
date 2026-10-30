#pragma once
#include "cspark/plan/logical.hpp"
#include "cspark/protocol/local_plan.hpp"

namespace cspark {
enum class StatisticsKind { Unknown, Exact, UpperBound, Estimated };
struct CountEstimate {
    std::optional<uint64_t> value;
    StatisticsKind kind = StatisticsKind::Unknown;
    StatisticsEvidence evidence = {};
};
struct WidthEstimate {
    std::optional<double> value;
    StatisticsKind kind = StatisticsKind::Unknown;
    StatisticsEvidence evidence = {};
};
struct ColumnEstimate {
    CountEstimate distinct_count, null_count;
    WidthEstimate average_width;
    std::optional<int64_t> minimum = {}, maximum = {};
    StatisticsKind range_kind = StatisticsKind::Unknown;
    StatisticsEvidence range_evidence = {};
    std::optional<std::vector<CommonValueFrequency>> common_values = {};
    StatisticsEvidence frequency_evidence = {};
};
struct RelationalStatistics {
    CountEstimate rows, logical_bytes;
    std::optional<uint64_t> rows_upper_bound;
    std::optional<uint64_t> stored_bytes;
    std::map<uint32_t, ColumnEstimate> columns;
    std::string reason;
};
} // namespace cspark
