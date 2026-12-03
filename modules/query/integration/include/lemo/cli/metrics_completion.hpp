#pragma once
#include "lemo/execution/aggregating_accumulator.hpp"
#include "lemo/execution/metric/sql_metrics.hpp"
#include "lemo/protocol/task.hpp"
#include <functional>
namespace lemo::execution {
// One query owns this observability ledger. It never chooses an Attempt or
// modifies output availability. Native engine work runs in prepare on the
// existing result pool; commit is nonblocking under the original success fence.
class MetricsCompletion final {
public:
    explicit MetricsCompletion(std::vector<AggregatingAccumulator::NativePtr> originals = {},
        std::vector<metric::SQLMetric::Ptr> row_counts = {});
    ~MetricsCompletion();
    MetricsCompletion(const MetricsCompletion &) = delete;
    std::function<bool()> prepare(const TaskSpec &, const ResultManifest &, bool source_result_task);
private:
    struct Impl;
    std::shared_ptr<Impl> impl_;
};
} // namespace lemo::execution
