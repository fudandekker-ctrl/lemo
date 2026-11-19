#pragma once
#include "cspark/native_planning/physical.hpp"
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/column_binding_map.hpp>

namespace cspark::native_physical {
void require(bool, const std::string &);
void bind_region_inputs(NativeRegionInfo &info, const physical::NodeDescription &description,
    duckdb::LogicalOperator &root);
// Translate one Join input namespace simultaneously; targets are not further
// replacement sources, and already-bound child plans are not visited.
void remap_join_bindings_once(duckdb::LogicalOperator &,
    const duckdb::column_binding_map_t<duckdb::ColumnBinding> &);
[[noreturn]] void unavailable(const std::string &);
bool intrinsic_nonnull(const duckdb::Expression &);
bool aggregate_nonnull(const duckdb::BoundAggregateExpression &);
duckdb::shared_ptr<const duckdb::ScalarFunction> count_finalizer_definition(duckdb::ClientContext &);
bool builtin_count_state_finalize(const duckdb::Expression &,
    const duckdb::shared_ptr<const duckdb::ScalarFunction> &);
bool builtin_integer_narrowing(const duckdb::Expression &);
bool proven_integral_compression_cast(const duckdb::Expression &);
bool window_nonnull(const duckdb::BoundWindowExpression &);
uint64_t compilation_identity();
NativePlanningOptions binding_options(const PhysicalBuildOptions &);
void check_materialized_types(const duckdb::vector<duckdb::LogicalType> &);
duckdb::vector<duckdb::LogicalType> boundary_types(duckdb::LogicalOperator &);
physical::ValueRole boundary_role(const duckdb::LogicalType &);
physical::ComparisonSemantics comparison(const duckdb::LogicalType &);
const physical::PhysicalColumn &bound_column(const duckdb::vector<duckdb::ColumnBinding> &,
    duckdb::ColumnBinding, const physical::Columns &);
NativeLogicalPlan native_plan(duckdb::unique_ptr<duckdb::LogicalOperator>, const physical::Columns &);
// Query identity and frozen Region mutation are available only through these
// operations. Builders cannot inspect the Session or mutate its maps/counters.
struct RegionBuildServices {
    // Construct the final relational consumer without selecting partial phases again.
    std::function<physical::NodeId()> node_id;
    std::function<physical::ValueId()> value_id;
    std::function<physical::RegionRef()> region_id;
    std::function<physical::PhysicalOutput(physical::Columns)> output;
    std::function<void(NativeRegionInfo, NativeLogicalPlan, const duckdb::vector<duckdb::ColumnBinding> &)> remember;
    std::function<void(const physical::PhysicalNode &)> freeze;
    std::function<physical::OutputRef(duckdb::LogicalOperator &, physical::DraftPhysicalPlan &, std::vector<uint32_t>)> build;
    std::function<physical::PhysicalValueRef(const duckdb::Expression &, duckdb::LogicalOperator &,
        physical::OutputRef, const physical::DraftPhysicalPlan &)> value_ref;
    std::function<physical::OutputRef(duckdb::LogicalOperator &, const std::vector<physical::OutputRef> &, physical::DraftPhysicalPlan &, const std::vector<uint32_t> &)> relational;
};
struct RangeBuildContext {
    duckdb::Connection &connection;
    uint32_t buckets;
    RegionBuildServices services;
    std::function<NativeRegionInput(uint32_t, physical::OutputRef, const physical::DraftPhysicalPlan &)> input;
    std::function<physical::Columns(duckdb::LogicalOperator &, const std::vector<physical::OutputRef> &,
        const physical::DraftPhysicalPlan &)> inherited_columns;
    std::function<void(physical::OutputRef, physical::SortKeys, const physical::Columns &)> record_order;
    std::function<void(NativeRegionInfo, NativeLogicalPlan)> remember_route;
};
struct AggregateBuildContext {
    duckdb::Connection &connection;
    uint32_t buckets;
    RegionBuildServices services;
    std::function<NativeRegionInput(physical::OutputRef, const physical::DraftPhysicalPlan &)> input;
};
bool state_aggregate_eligible(const duckdb::LogicalAggregate &);
bool local_groups_eligible(const duckdb::LogicalAggregate &);
bool state_aggregate_subtree_eligible(const duckdb::LogicalOperator &);
std::optional<physical::OutputRef> build_range_sort(RangeBuildContext &, duckdb::LogicalOperator &,
    physical::DraftPhysicalPlan &, const std::vector<uint32_t> &, std::optional<physical::OutputRef> existing_data = {});
physical::OutputRef build_local_group_candidates(AggregateBuildContext &,
    duckdb::LogicalAggregate &, physical::OutputRef, physical::DraftPhysicalPlan &,
    const std::vector<uint32_t> &);
physical::OutputRef build_local_group_phases(AggregateBuildContext &, duckdb::LogicalAggregate &,
    physical::DraftPhysicalPlan &, const std::vector<uint32_t> &);
std::optional<physical::OutputRef> build_state_aggregate(AggregateBuildContext &, duckdb::LogicalOperator &,
    physical::DraftPhysicalPlan &, const std::vector<uint32_t> &, std::optional<physical::OutputRef> existing_data = {}, bool preserve_state = false);
// The planner has already checked state_aggregate_eligible.
physical::OutputRef build_aggregate_state_phases(AggregateBuildContext &, duckdb::LogicalAggregate &,
    physical::DraftPhysicalPlan &, const std::vector<uint32_t> &, std::optional<physical::OutputRef> existing_data = {});
struct SharedBuildContext {
    RegionBuildServices services;
    std::function<void(physical::ValueId, const duckdb::LogicalType &)> register_type;
};
class SharedRegionBuilder {
public:
    explicit SharedRegionBuilder(SharedBuildContext context) : ctx_(std::move(context)) {}
    SharedRegionBuilder(const SharedRegionBuilder &) = delete;
    SharedRegionBuilder &operator=(const SharedRegionBuilder &) = delete;
    bool contains(uint64_t index) const { return bindings_.count(index) != 0; }
    std::optional<physical::OutputRef> build(duckdb::LogicalOperator &, physical::DraftPhysicalPlan &,
                                           const std::vector<uint32_t> &);
private:
    struct SharedCTEBinding {
        physical::SharedId shared;
        physical::OutputRef producer;
        uint64_t next_occurrence = 1;
    };
    physical::NodeDescription shared_description(physical::OutputRef, physical::Columns,
        physical::DraftPhysicalPlan &, physical::InputKind, const std::string &);
    SharedBuildContext ctx_;
    uint64_t next_shared_ = 1;
    std::map<uint64_t, SharedCTEBinding> bindings_;
};

}
