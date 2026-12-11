#pragma once
#include "lemo/spark_task/region.hpp"
#include "lemo/execution/exchange/broadcast_exchange_exec.hpp"

namespace lemo::test::native_rdd {

// Close a two-source fixture around the actual prepared build-side boundary.
inline duckdb::unique_ptr<duckdb::LogicalOperator> compile_join_fixture(
    duckdb::Connection &connection, const execution::SparkPlan::Ptr &prepared,
    const NativeTaskInputBinding &left, const NativeTaskInputBinding &right, NativeTaskRegionOptions options) {
    using Broadcast = execution::exchange::BroadcastExchangeExec;
    const auto node = prepared->find([](const execution::SparkPlan::Ptr &candidate) {
        return bool(execution::CurrentAccess::get().cast<const Broadcast>(candidate));
    });
    if (!node) return compile_native_task_region(connection, prepared, {left, right}, options);
    const auto build = execution::CurrentAccess::get().cast<const Broadcast>(node)->children()[0];
    const bool builds_left = build->exists([&](const execution::SparkPlan::Ptr &candidate) { return candidate == left.boundary; });
    const bool builds_right = build->exists([&](const execution::SparkPlan::Ptr &candidate) { return candidate == right.boundary; });
    if (builds_left == builds_right) throw std::logic_error("broadcast build must have one actual fixture source");
    const auto source = builds_left ? left : right;
    const NativeTaskInputBinding bound_build{node, [build, source, options](auto &owner, const auto &) {
        return compile_native_task_region(owner, build, {source}, options);
    }};
    return compile_native_task_region(connection, prepared, {builds_left ? right : left, bound_build}, options);
}
} // namespace lemo::test::native_rdd
