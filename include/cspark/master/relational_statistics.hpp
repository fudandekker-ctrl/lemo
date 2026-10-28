#pragma once
#include "cspark/plan/bound_graph.hpp"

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
// Pure estimates over the existing owned graph. No scan, source refresh, plan
// rewriting or strategy selection; unsupported operators retain unknown rows.
// Same cardinality/column model used by bounded join-order enumeration.
RelationalStatistics estimate_relational_join(const LocalPlanNode &, const RelationalStatistics &, const RelationalStatistics &);
std::map<uint32_t, RelationalStatistics> estimate_bound_graph(const BoundPlan &, const TableCatalog &);
std::string describe_relational_statistics(const RelationalStatistics &, size_t max_columns = 4);
} // namespace cspark
