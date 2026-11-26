#pragma once
#include "physical_builder.hpp"
#include "evaluation_demand_types.hpp"

namespace lemo::native_physical {
namespace d = duckdb;
namespace p = physical;
using ClosedLeafProofs = std::map<const d::LogicalOperator *, p::Columns>;
struct ScalarBoundarySelection {
    std::set<const d::LogicalOperator *> ordinary;
    std::set<const d::LogicalOperator *> complete_input_guards;
    std::vector<std::pair<const d::LogicalOperator *, const d::LogicalOperator *>> inline_dependencies;
};
enum class ClosedRegionKind { Subquery, GroupingSets, GroupingInput, PrivateGroupingState, Evaluation, Compression, GlobalAggregateFinalize, GroupedAggregateFinalize, AggregateDemand, IndependentOrdered, PrivateAggregate };
struct ClosedBuildContext {
    duckdb::Connection &connection;
    uint32_t buckets;
    bool closed_input_pushdown;
    const native_query_detail::EvaluationDemands &evaluation;
    const duckdb::vector<duckdb::ColumnBinding> &grouping_outputs;
    const duckdb::shared_ptr<const duckdb::ScalarFunction> &count_finalizer;
    RegionBuildServices services;
    std::function<bool(uint64_t)> has_shared;
    std::function<physical::OutputRef(duckdb::LogicalOperator &, physical::DraftPhysicalPlan &, const std::vector<uint32_t> &)> source;
    std::function<std::optional<physical::OutputRef>(duckdb::LogicalOperator &, physical::DraftPhysicalPlan &, const std::vector<uint32_t> &)> shared;
    std::function<NativeFragmentSource(duckdb::LogicalOperator &)> proxy;
    std::function<void(physical::RegionRef, physical::GroupingSetsSpec)> set_grouping;
    std::function<std::optional<uint64_t>(d::LogicalOperator &)> source_rows;
};
class ClosedRegionBuilder {
    ClosedBuildContext ctx_;
public:
    explicit ClosedRegionBuilder(ClosedBuildContext context) : ctx_(std::move(context)) {}
    bool owns_subquery_expression(d::LogicalOperator &op);
    bool simplify_single_row_scalar_reads(d::LogicalOperator &root);
    ScalarBoundarySelection separable_scalar_ancestors(duckdb::LogicalOperator &root);
    bool closed_input(d::LogicalOperator &root, bool full_input, bool private_intermediates = false,
                      bool preserve_scalar_guards = false, bool retain_evaluation = false);
    bool evaluation_closure(d::LogicalOperator &op);
    bool independent_ordered(d::LogicalOperator &root);
    bool private_aggregate_family(d::LogicalOperator &op);
    bool compressed_aggregate_family(d::LogicalOperator &op);
    bool global_aggregate_finalize_family(d::LogicalOperator &op);
    bool grouped_aggregate_finalize_family(d::LogicalOperator &op);
    bool needs_aggregate_demand_closure(d::LogicalOperator &op);
    bool normalize_aggregate_demand_scope(d::unique_ptr<d::LogicalOperator> &root);
    bool aggregate_demand_closure(d::LogicalOperator &op);
    p::OutputRef closed_subquery(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                                 const std::vector<uint32_t> &path,
                                 const NativeQueryBlock *grouping = nullptr,
                                 ClosedRegionKind kind = ClosedRegionKind::Subquery,
                                 bool complete_scalar_input = false);
    p::OutputRef build_closed_grouping(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                                        const std::vector<uint32_t> &path, const NativeQueryBlock &block);
    bool private_grouping_state_family(d::LogicalOperator &root);
private:
    bool scalar_cardinality_guard(d::LogicalOperator &node);
    static bool has_order(d::LogicalOperator &op);
    bool closed_grouping_nonnull(const Expression &expression, const NativeQueryBlock &block);
    bool closed_output_nonnull(d::LogicalOperator &op, size_t ordinal, const ClosedLeafProofs &leaves);
    static bool consumes_all_rows(d::LogicalOperatorType kind);
    bool shared_global_aggregate_finalize(d::LogicalOperator &root);
    bool aggregate_finalize_family(d::LogicalOperator &op, bool grouped);
    bool sensitive_finalize_projection(d::LogicalOperator &op);
    std::optional<uint64_t> input_rows_upper(d::LogicalOperator &op);
    bool contains_sensitive_aggregate_finalize(d::LogicalOperator &op);
    bool contains_private_aggregate_state(d::LogicalOperator &root);
};
}
