#pragma once
#include "lemo/plan/native_query.hpp"
#include "lemo/plan/plan.hpp"
#include <stdexcept>
#include <functional>
#include <memory>
#include "lemo/plan/native_optimizer.hpp"

namespace duckdb { class Connection; class LogicalType; }
namespace lemo {
class NativePlanningRuntime;
namespace native_query_detail {
// A synchronous borrow of one immutable request. This checks the wire
// structure only. Pins, policy and the actual bound LP are still checked
// by their respective owners. Never retain this across a planning attempt.
class CheckedRead {
public:
    explicit CheckedRead(const NativeQuery &query);
    CheckedRead(const NativeQuery &&) = delete;
    const NativeQuery &query() const { return query_; }
private:
    const NativeQuery &query_;
};
} // namespace native_query_detail
// Only on a fresh query connection, before the planning environment is frozen.
void configure_native_query_dialect(duckdb::Connection &, const NativeQuery &);
// Bind explicit partition literals with the same kernel as table writes, then
// encode metadata values using Iceberg binary single-value serialization.
std::vector<std::optional<std::string>> bind_partition_values(
    const NativeQuery &, const duckdb::LogicalType &, NativePlanningRuntime &);
// Planning diagnostics only. These codes do not authorize fallback or retries.
// Unknown DuckDB/system failures retain their original exception type.
class NativeQueryPlanningError : public std::invalid_argument {
public:
    NativeQueryPlanningError(std::string phase, std::string code, const std::string &reason);
    const std::string phase, code, reason;
};
// Compile-only connector mapping. SQL continues to see the fixed logical Schema.
struct NativeSourceLayout {
    StorageSchema physical_schema;
    std::vector<uint32_t> logical_to_physical; // Zero-based physical positions.
};
struct NativePlanningOptions {
    std::shared_ptr<NativePlanningRuntime> runtime;
    JoinStrategy join_strategy = JoinStrategy::Auto;
    NativeOptimizerOptions optimizer;
    bool auto_broadcast = true;
    bool reuse_hash_partitioning = true;
    bool exchange_reuse = true;
    bool adaptive_coalesce = true; // Emit optional physical read contracts only when enabled.
    bool adaptive_broadcast = true;
    bool adaptive_skew = true;
    int64_t auto_broadcast_threshold_bytes = 10 * 1024 * 1024;
    uint64_t non_equi_broadcast_max_rows = 10000;
    bool source_row_group_splitting = true; // Fixed footer hints only; false retains whole files.
    bool single_source_partition = false; // Bounded explicit file rewrite.
    bool source_small_file_packing = true; // Independently group known-size whole occurrences.
    uint64_t source_file_open_cost_bytes = 4ULL * 1024 * 1024;
    uint64_t source_partition_bytes = 128ULL * 1024 * 1024;
    bool range_sort = true; // Distributed terminal ORDER BY when the native proof is available.
    bool global_windows = true; // Proven aggregate/ranking decomposition; otherwise retain the native complete domain.
    bool state_aggregates = true; // Select proven Partial/Merge/Final; otherwise retain Complete.
    PartitionFileSelectors partition_files;
    std::function<std::optional<NativeSourceLayout>(const std::string &, const TableDefinition &)> source_layout;
    // Explicit opt-in for the isolated fragment Job only.
    bool coalesce_fragment_result = false;

    bool allows_shared_join() const {
        return join_strategy != JoinStrategy::BroadcastRight && !optimizer.disabled(NativeOptimizerRule::JoinOrder);
    }
};
} // namespace lemo
