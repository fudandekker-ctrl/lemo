#pragma once
#include "cspark/master/planning.hpp"
#include "cspark/master/relational_optimizer.hpp"
namespace cspark {
// Physical planning belongs to compute-master; plan/ contains shared values and validation.
// Source resolution belongs to the caller. Exact snapshot/schema checks precede lowering.
RDDGraph build_bound_rdds(const BoundPlan &plan, const TableCatalog &pinned_sources, uint32_t partitions = 2, JoinStrategy strategy = JoinStrategy::Auto, ScanPlanningOptions scan = {});

ExecutionPlan lower_bound_plan(const BoundPlan &plan, const TableCatalog &pinned_sources, uint32_t partitions = 2, JoinStrategy strategy = JoinStrategy::Auto, ScanPlanningOptions scan = {}, RelationalOptimizerOptions optimizer = {});

ExecutionPlan lower_logical_plan(const LogicalPlan &plan, uint32_t partitions = 2, JoinStrategy strategy = JoinStrategy::Auto, ScanPlanningOptions scan = {});
RDDGraph build_logical_rdds(const LogicalPlan &plan, uint32_t partitions = 2, JoinStrategy strategy = JoinStrategy::Auto, ScanPlanningOptions scan = {});

ExecutionPlan scan_plan(const std::vector<std::filesystem::path> &inputs, uint32_t partitions = 2);
// A nonempty map_sql explicitly requests the legacy custom-SQL contract.
ExecutionPlan aggregate_plan(const std::vector<std::filesystem::path> &inputs,
                             uint32_t partitions = 2, const std::string &map_sql = {});
ExecutionPlan inner_join_plan(const std::vector<std::filesystem::path> &left,
                              const std::vector<std::filesystem::path> &right, uint32_t partitions = 2);

// Explicit old-format constructors for saved SQL contracts and compatibility
// fixtures. Ordinary entry points above construct typed graphs.
namespace legacy {
ExecutionPlan scan_plan(const std::vector<std::filesystem::path> &inputs, uint32_t partitions = 2);
ExecutionPlan aggregate_plan(const std::vector<std::filesystem::path> &inputs,
    uint32_t partitions = 2, const std::string &map_sql = {});
ExecutionPlan inner_join_plan(const std::vector<std::filesystem::path> &left,
    const std::vector<std::filesystem::path> &right, uint32_t partitions = 2);
}


DatasetGraph build_bound_dataset(const BoundPlan &plan, const TableCatalog &pinned_sources,
    uint32_t partitions = 2, JoinStrategy strategy = JoinStrategy::Auto, ScanPlanningOptions scan = {});
DatasetGraph build_logical_dataset(const LogicalPlan &plan, uint32_t partitions = 2,
    JoinStrategy strategy = JoinStrategy::Auto, ScanPlanningOptions scan = {});
// Pure estimates over the existing owned graph. No scan, source refresh, plan
// rewriting or strategy selection; unsupported operators retain unknown rows.
// Same cardinality/column model used by bounded join-order enumeration.
RelationalStatistics estimate_relational_join(const LocalPlanNode &, const RelationalStatistics &, const RelationalStatistics &);
std::map<uint32_t, RelationalStatistics> estimate_bound_graph(const BoundPlan &, const TableCatalog &);
std::string describe_relational_statistics(const RelationalStatistics &, size_t max_columns = 4);
}
