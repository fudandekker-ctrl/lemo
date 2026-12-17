#pragma once

#include <filesystem>
#include "lemo/transport/endpoint.hpp"

#include "lemo/catalyst/plans/physical/partitioning.hpp"
#include "lemo/execution/adaptive/query_stage_exec.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"

namespace lemo::test {

// Change only downstream Hash cuts after source AQE has materialized a Stage.
// The original plan remains untouched until the fixture observes adoption.
inline execution::SparkPlan::Ptr rewrite_aqe_hash_cuts(
        execution::SparkPlan::Ptr plan, size_t &rewrites) {
    namespace e = execution;
    namespace c = catalyst;
    auto access = e::CurrentAccess::get();
    return plan->transform_down([&](const e::SparkPlan::Ptr &node) -> std::optional<e::SparkPlan::Ptr> {
        const auto shuffle = access.cast<const e::exchange::ShuffleExchangeExec>(node);
        const auto hash = shuffle ? access.cast<const c::HashPartitioning>(shuffle->output_partitioning()) :
            e::PlanningBorrow<const c::HashPartitioning>{};
        if (!hash || hash->num_partitions() == 2 || !shuffle->child()->exists([&](const auto &child) {
                return bool(access.cast<const e::adaptive::ShuffleQueryStageExec>(child));
            })) return {};
        ++rewrites;
        const auto partitioning = c::NodeFactory<c::HashPartitioning>::make(access, hash->expressions(), 2);
        auto replacement = c::NodeFactory<e::exchange::ShuffleExchangeExec>::make(access, partitioning,
            shuffle->child(), shuffle->shuffle_origin(), shuffle->advisory_partition_size());
        if (auto logical = shuffle->logical_link()) replacement->set_logical_link(logical);
        return replacement;
    });
}

enum class PgAqeScenario { ShuffleLoss, AdmissionRejection, InstallAbort, InstallCancel, SourceAdoptionFailure, PostInstallCancel, ResultRetentionLoss, ResultReadLoss, SiblingOrder, DirectJoin, DualJoinLossFirst, DualJoinLossSecond, ReusedJoinLoss };
void run_pg_aqe_recovery_master(const std::filesystem::path &, const Endpoint &, PgAqeScenario);

} // namespace lemo::test
