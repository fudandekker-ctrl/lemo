// Licensed under the Apache License, Version 2.0.
// SparkStrategies.scala:695-704, Spark 4.0.1,
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/columnar/in_memory_scans.hpp"
#include "lemo/execution/columnar/in_memory_table_scan_exec.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/query_execution.hpp"

namespace lemo::execution::columnar {
InMemoryScans::Candidates InMemoryScans::apply(const catalyst::LogicalPlan::Ptr &plan) const {
    if (!plan) throw std::invalid_argument("InMemoryScans requires an actual logical plan");
    auto access = catalyst::CurrentAccess::get();
    const auto matched = operation()->unapply(plan);
    if (!matched) return {};
    const auto relation = access.cast<const InMemoryRelation>(matched->child);
    if (!relation) return {};
    const auto session = QueryExecutionSession::active_session();
    if (!session) throw UnsupportedQueryExecutionPath("InMemoryScans requires its actual active query Session");
    const auto planner = session->planner();
    if (!planner) throw UnsupportedQueryExecutionPath("InMemoryScans requires its actual Session planner");
    return {planner->prune_filter_project(matched->projects, matched->filters,
        // Source identity[Seq[Expression]]: batch statistics may skip batches,
        // but every original row predicate remains in the physical Filter.
        [](const catalyst::Expression::Children &filters) { return filters; },
        [&](const SparkPlan::Attributes &attributes) -> SparkPlan::Ptr {
            return catalyst::NodeFactory<InMemoryTableScanExec>::make(access,
                attributes, matched->filters, relation, session);
        })};
}
} // namespace lemo::execution::columnar
