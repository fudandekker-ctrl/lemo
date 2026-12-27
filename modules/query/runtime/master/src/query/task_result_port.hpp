#pragma once
#include "lemo/query/native_job.hpp"

namespace lemo::master_detail {
// A prepared Broadcast reuses the plan's result stage as its Exchange writer.
// The port still describes the schema, but the payload belongs to Shuffle.
inline std::optional<uint32_t> task_result_port(const ExecutionPlan &plan, uint32_t stage,
                                                const NativeJobCompilation *job) {
    if (stage != plan.result_stage ||
        (job && job->action != NativeJobCompilation::Action::Result)) return std::nullopt;
    return plan.result_port;
}
} // namespace lemo::master_detail
