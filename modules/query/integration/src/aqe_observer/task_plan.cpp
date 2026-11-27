#include "lemo/cli/native_aqe_task_plan.hpp"
#include "lemo/execution/adaptive/query_stage_exec.hpp"
#include "lemo/execution/adaptive/aqe_shuffle_read_exec.hpp"
#include "lemo/execution/exchange/exchange.hpp"
#include "lemo/execution/query_execution_errors.hpp"
#include <algorithm>

namespace lemo {
namespace e = execution;
namespace aq = execution::adaptive;
e::SparkPlan::Ptr native_adaptive_task_plan(e::PlanningOwnerAccess &access, e::SparkPlan::Ptr plan) {
    if (!plan) throw e::UnsupportedQueryExecutionPath("native AQE Task validation requires a physical plan");
    if (auto read = access.cast<const aq::AQEShuffleReadExec>(plan)) {
        auto stage = access.cast<const aq::ShuffleQueryStageExec>(read->child());
        if (!stage) throw e::UnsupportedQueryExecutionPath("native AQE reader must reference its actual Shuffle Stage");
        return native_adaptive_task_plan(access,stage->plan());
    }
    if (auto stage = access.cast<const aq::ShuffleQueryStageExec>(plan))
        return native_adaptive_task_plan(access,stage->plan());
    if (auto reused = access.cast<const e::exchange::ReusedExchangeExec>(plan)) {
        const auto output = reused->output(), original = reused->child()->output();
        if (output.size() == original.size() && std::equal(output.begin(), output.end(), original.begin(),
                [](const auto &left, const auto &right) { return left->fast_equals(*right); }))
            return native_adaptive_task_plan(access,reused->child());
    }
    e::SparkPlan::Children children;
    bool changed = false;
    for (auto child : plan->children()) {
        auto native = native_adaptive_task_plan(access,child);
        changed |= native != child; children.push_back(native);
    }
    // Do not copy Stage tags back into their original Exchange, or let
    // structural equality discard the exact child replacement.
    return changed ? plan->make_copy(std::move(children)) : plan;
}
} // namespace lemo
