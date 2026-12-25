#pragma once
#include "lemo/adaptive/stage_statistics_model.hpp"
#include "lemo/common/statistics_summary.hpp"

namespace lemo {
// A projection of an already authenticated, complete selection. This routine
// never admits a receipt, proves freshness, or constructs missing buckets.
template<class Count> struct PortStatistics {
    BasicStatisticsSummary<Count> summary;
    size_t partitions;
    std::vector<uint64_t> bucket_bytes;
};

struct ExchangeStatisticsDomain {
    size_t maps;
    uint32_t buckets;
};

// Pass counts only from the bound Exchange, never inferred from the
// last bucket. Single-partition lookups always require actual bucket evidence.
template<class Count>
std::optional<PortStatistics<Count>> read_output_port(const StageStatistics &stats, uint32_t port,
        std::optional<uint32_t> partition, std::optional<ExchangeStatisticsDomain> domain, bool collect_bytes = false) {
    if (domain && stats.selected.size() != domain->maps) return {};
    if (stats.selected.empty()) {
        if (partition || !domain || !stats.port_partitions.empty()) return {};
        // A materialized zero-map Exchange has totals but no MapStats.
        return PortStatistics<Count>{{0, 0, {}}, 0, {}};
    }
    BasicStatisticsRollup<Count> total;
    size_t count = 0;
    std::vector<uint64_t> bytes;
    const auto &parts = stats.port_partitions;
    if (domain && domain->buckets > parts.size()) return {};
    if (collect_bytes && domain && !partition) bytes.reserve(domain->buckets);
    auto it = parts.lower_bound({port, partition.value_or(0)});
    for (; it != parts.end() && it->first.first == port; ++it) {
        const auto bucket = it->first.second;
        if (partition && bucket != *partition) break;
        if (domain && (bucket >= domain->buckets || (!partition && bucket != count))) return {};
        total.add({it->second.rows, it->second.stored_bytes, {}});
        ++count;
        if (collect_bytes) bytes.push_back(it->second.stored_bytes);
    }
    if (!count || (domain && !partition && count != domain->buckets)) return {};
    return PortStatistics<Count>{total.result(), count, std::move(bytes)};
}
} // namespace lemo
