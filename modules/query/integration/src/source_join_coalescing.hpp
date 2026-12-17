#pragma once
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/spark_task/scalar_eval.hpp"
#include "lemo/execution/aggregate/hash_aggregate_exec.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/catalyst/expressions/aggregate/native_aggregate.hpp"

namespace lemo {
// The source rule chooses the common intervals. This adapter only certifies
// that the existing computation may consume complete aligned bucket unions.
inline bool coalescible_source_join(execution::PlanningOwnerAccess &access,
        execution::SparkPlan::Ptr plan, bool intermediate) {
    namespace e = execution;
    namespace c = catalyst;
    for (;;) {
        for (const auto &expression : plan->expressions())
            if (!expression || !expression->deterministic()) return false;
        if (auto join = access.cast<const e::joins::ShuffledHashJoinExec>(plan))
            return !join->is_skew_join();
        if (plan->children().size() != 1) return false;
        if (auto aggregate = access.cast<const e::aggregate::HashAggregateExec>(plan)) {
            if (!intermediate || aggregate->is_streaming() || aggregate->grouping_expressions().empty()) return false;
            const auto calls = aggregate->aggregate_expressions();
            if (calls.empty()) return false;
            for (const auto &call : calls) {
                const auto function = call ? access.cast<const c::NativeAggregateFunction>(call->aggregate_function()) :
                    e::PlanningBorrow<const c::NativeAggregateFunction>{};
                if (!call || call->mode() != c::AggregateMode::Partial || call->is_distinct() ||
                        !call->deterministic() || !function || function->order_dependent()) return false;
            }
        } else if (!::lemo::is_native_projection(plan) && !access.cast<const e::FilterExec>(plan)) return false;
        plan = plan->children().front();
    }
}
} // namespace lemo
