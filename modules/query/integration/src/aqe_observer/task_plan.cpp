#include "lemo/cli/native_aqe_task_plan.hpp"
#include "lemo/execution/adaptive/query_stage_exec.hpp"
#include "lemo/execution/adaptive/broadcast_query_stage_exec.hpp"
#include "lemo/execution/adaptive/aqe_shuffle_read_exec.hpp"
#include "lemo/execution/adaptive/optimize_shuffle_with_local_read.hpp"
#include "lemo/execution/exchange/exchange.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/execution/query_execution_errors.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"
#include "lemo/protocol/native_fragment.hpp"
#include <algorithm>

namespace lemo {
namespace e = execution;
namespace aq = execution::adaptive;
bool is_source_round_robin_rebalance(e::PlanningOwnerAccess &access, e::SparkPlan::Ptr plan) {
    const auto exchange=access.cast<const e::exchange::ShuffleExchangeExec>(plan);
    return exchange && exchange->shuffle_origin()==e::exchange::ShuffleOrigin::REBALANCE_PARTITIONS_BY_NONE &&
        access.cast<const catalyst::RoundRobinPartitioning>(exchange->output_partitioning());
}

e::SparkPlan::Ptr terminal_row_local_input(e::PlanningOwnerAccess &access,e::SparkPlan::Ptr plan) {
    while (access.cast<const e::ProjectExec>(plan) || access.cast<const e::FilterExec>(plan)) {
        const auto expressions=plan->expressions();
        if (std::any_of(expressions.begin(),expressions.end(),[](const auto &expr) {
                return !expr || !expr->deterministic();
            })) return {};
        plan=plan->children().front();
    }
    return plan;
}

e::PlanningBorrow<const e::joins::ShuffledJoin> terminal_source_skew_join(
        e::PlanningOwnerAccess &access,e::SparkPlan::Ptr plan) {
    const auto join=access.cast<const e::joins::ShuffledJoin>(terminal_row_local_input(access,plan));
    return join && join->is_skew_join() ? join : e::PlanningBorrow<const e::joins::ShuffledJoin>{};
}

e::SparkPlan::Ptr terminal_skew_join_read(e::PlanningOwnerAccess &access,
        e::PlanningBorrow<const e::joins::ShuffledJoin> join,e::SparkPlan::Ptr child) {
    if (!access.cast<const e::joins::SortMergeJoinExec>(join)) {
        const bool projected=access.cast<const e::joins::ShuffledHashJoinExec>(join) &&
            (access.cast<const catalyst::InnerLike>(join->join_type()) ||
                access.cast<const catalyst::LeftOuter>(join->join_type()) ||
                access.cast<const catalyst::RightOuter>(join->join_type())) &&
            join->left_keys().size()==1 && join->right_keys().size()==1;
        return projected ? aq::OptimizeShuffleWithLocalRead::probe_shuffle_input(child) : child;
    }
    const auto sort=access.cast<const e::SortExec>(child);
    if (!sort || sort->global()) return {};
    const bool projected = access.cast<const catalyst::Inner>(join->join_type()) &&
        join->left_keys().size()==1 && join->right_keys().size()==1;
    return projected ? aq::OptimizeShuffleWithLocalRead::probe_shuffle_input(sort->child()) : sort->child();
}

uint32_t terminal_skew_join_format(e::PlanningOwnerAccess &access,e::PlanningBorrow<const e::joins::ShuffledJoin> join) {
    if (access.cast<const e::joins::SortMergeJoinExec>(join)) return ordered_inner_skew_join_format;
    const auto type=join->join_type();
    if (access.cast<const catalyst::LeftOuter>(type)) return left_outer_skew_join_format;
    if (access.cast<const catalyst::RightOuter>(type)) return right_outer_skew_join_format;
    return 27;
}

e::SparkPlan::Ptr native_adaptive_task_plan(e::PlanningOwnerAccess &access, e::SparkPlan::Ptr plan) {
    if (!plan) throw e::UnsupportedQueryExecutionPath("native AQE Task validation requires a physical plan");
    if (auto read = access.cast<const aq::AQEShuffleReadExec>(plan)) {
        auto stage = access.cast<const aq::ShuffleQueryStageExec>(read->child());
        if (!stage) throw e::UnsupportedQueryExecutionPath("native AQE reader must reference its actual Shuffle Stage");
        return native_adaptive_task_plan(access,stage->plan());
    }
    if (auto stage = access.cast<const aq::ShuffleQueryStageExec>(plan))
        return native_adaptive_task_plan(access,stage->plan());
    if (auto stage = access.cast<const aq::BroadcastQueryStageExec>(plan))
        return native_adaptive_task_plan(access,stage->plan());
    if (auto stage = access.cast<const aq::TableCacheQueryStageExec>(plan))
        return native_adaptive_task_plan(access,stage->plan());
    if (auto reused = access.cast<const e::exchange::ReusedExchangeExec>(plan)) {
        const auto output = reused->output(), original = reused->child()->output();
        if (output.size() == original.size() && std::equal(output.begin(), output.end(), original.begin(),
                [](const auto &left, const auto &right) { return left->fast_equals(*right); }))
            return native_adaptive_task_plan(access,reused->child());
        if (output.size() != original.size()) throw e::UnsupportedQueryExecutionPath("native reuse changed positional width");
        e::ProjectExec::NamedList aliases;
        for (size_t i = 0; i < output.size(); ++i) {
            if (!original[i]->data_type().EqualsIncludingCollation(output[i]->data_type()) ||
                    !catalyst::same_type_annotations(original[i]->type_annotations(),output[i]->type_annotations()) ||
                    (original[i]->nullable() && !output[i]->nullable()))
                throw e::UnsupportedQueryExecutionPath("native reuse changed positional type/nullability");
            aliases.push_back(catalyst::NodeFactory<catalyst::Alias>::make(access,original[i]->with_nullability(output[i]->nullable()),output[i]->name(),
                output[i]->expr_id(),output[i]->qualifier(),std::optional<catalyst::Metadata>(output[i]->metadata())));
        }
        return catalyst::NodeFactory<e::ProjectExec>::make(access,std::move(aliases),native_adaptive_task_plan(access,reused->child()));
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
