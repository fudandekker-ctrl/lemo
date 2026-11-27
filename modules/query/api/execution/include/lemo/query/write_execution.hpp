#pragma once
#include "lemo/query/compiled_query.hpp"
#include "lemo/cluster/resources.hpp"
#include "lemo/protocol/write_result.hpp"

namespace lemo {
using TableAttemptObserver = std::function<void(const TaskSpec &, const SchedulingWorker &, const ResultManifest *,
                                                const std::optional<SchedulingWorker> &, int, const CancellationContext &)>;
struct PreparedClusterWrite {
    CompiledQuery plan;
    // Called only after effective Attempt selection and cancellation/publication arbitration.
    std::function<WriteResult(const std::vector<ResultManifest> &, const std::string &)> publish;
    std::function<void(const std::string &)> prepare; // Durable begin before any Task dispatch.
    TableAttemptObserver table_attempt;
    std::function<void(const std::string &)> abort_unpublished;
};
} // namespace lemo
