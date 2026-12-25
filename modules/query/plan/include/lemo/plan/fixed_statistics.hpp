#pragma once
#include "lemo/common/statistics_summary.hpp"
#include "lemo/plan/fixed_column_costs.hpp"

namespace lemo {
// Borrowed from the immutable scan binding. Keep exact source columns and
// planning-only estimates in their original, separately validated domains.
struct FixedStatisticsView {
    StatisticsSummary summary;
    const TableStatistics *facts = nullptr;
    const FixedColumnCosts *costs = nullptr;
};

inline FixedStatisticsView fixed_source_facts(const TableStatistics &facts) {
    FixedStatisticsView view;
    view.facts = &facts;
    if (facts.rows_known) view.summary.rows = facts.rows;
    if (facts.data_bytes_known) view.summary.stored_bytes = facts.data_bytes;
    return view;
}

inline FixedStatisticsView fixed_statistics(const TableDefinition &input, const FixedColumnCosts *costs = nullptr) {
    if (input.statistics) return fixed_source_facts(*input.statistics);
    FixedStatisticsView view;
    if (!input.snapshot || !input.selected_file_rows || (input.empty_source && *input.selected_file_rows != 0))
        return view;
    view.summary.estimated_rows = input.selected_file_rows;
    if (costs && matches_cost_input(input, *costs)) view.costs = costs;
    return view;
}

// Use the occurrence index, never a caller-supplied path that may have been
// pruned. Repeated paths retain their multiplicity. No whole-input fallback.
inline FixedStatisticsView fixed_file_statistics(const TableDefinition &input, size_t occurrence) {
    if (input.empty_source || (!input.files.empty() && !input.object_uris.empty())) return {};
    const auto local = !input.files.empty();
    if (occurrence >= (local ? input.files.size() : input.object_uris.size())) return {};
    const auto &location = local ? input.files[occurrence].native() : input.object_uris[occurrence];
    const auto found = input.file_statistics.find(location);
    return found == input.file_statistics.end() ? FixedStatisticsView{} : fixed_source_facts(found->second);
}

FixedStatisticsView fixed_source_facts(const TableStatistics &&) = delete;
FixedStatisticsView fixed_statistics(const TableDefinition &&, const FixedColumnCosts * = nullptr) = delete;
FixedStatisticsView fixed_file_statistics(const TableDefinition &&, size_t) = delete;

inline StatisticsSummary rollup_fixed_files(const TableDefinition &input) {
    StatisticsRollup total;
    for (size_t i = 0; i < input.files.size() + input.object_uris.size(); ++i)
        total.add(fixed_file_statistics(input, i).summary);
    return total.result();
}
} // namespace lemo
