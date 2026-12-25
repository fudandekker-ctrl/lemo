#pragma once
#include "native_runtime_statistics.hpp"
#include "lemo/adaptive/output_statistics.hpp"
#include "lemo/execution/adaptive/materialization_native.hpp"

namespace lemo::native_aqe_detail {
struct SelectedExchangeStatistics {
    RuntimeStatistics runtime;
    execution::adaptive::NativeMaterializationMapStats map_stats;
};

// Call only after the owner has checked the selected generation and binding.
// Broadcast has no MapStats. A Shuffle with maps, even all empty, has a vector.
inline SelectedExchangeStatistics exchange_statistics(const StageStatistics &stats, uint32_t port,
        ExchangeStatisticsDomain domain, std::optional<int32_t> shuffle) {
    using MapStats = execution::adaptive::NativeMaterializationMapStats;
    auto result = read_output_port<catalyst::BigInt>(stats, port, {}, domain, shuffle.has_value());
    if (!result) throw std::invalid_argument("native AQE incomplete Exchange statistics");
    auto &summary = result->summary;
    return {{std::move(summary.stored_bytes.value()), std::move(summary.rows.value())},
        shuffle && domain.maps ? MapStats::create(*shuffle, std::move(result->bucket_bytes)) : MapStats::null()};
}
} // namespace lemo::native_aqe_detail
