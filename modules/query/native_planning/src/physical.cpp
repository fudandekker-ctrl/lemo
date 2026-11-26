#include <duckdb/main/connection.hpp>
#include "lemo/common/startup_trace.hpp"
#include "lemo/native_planning/physical.hpp"
#include "lemo/native_planning/query_binding.hpp"
#include "lemo/native_planning/optimizer.hpp"
#include "lemo/native_planning/runtime.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/native_planning/distribution.hpp"
#include "query_internal.hpp"
#include "fixed_source.hpp"
#include "row_domains.hpp"
#include "cte_scopes.hpp"
#include "evaluation_demand.hpp"
#include "region_copy.hpp"
#include "window_limit.hpp"
#include "physical_builder.hpp"
#include "physical_closed.hpp"
#include "physical_window.hpp"
#include <duckdb/storage/statistics/numeric_stats.hpp>
#include <duckdb/planner/operator/logical_filter.hpp>
#include "lemo/native_planning/range.hpp"
#include "lemo/native_planning/offset.hpp"
#include "lemo/native_planning/rank.hpp"
#include <duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/function/scalar/compressed_materialization_utils.hpp>
#include <duckdb/planner/operator/logical_cross_product.hpp>
#include <lemo/native_planning/state.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/function/scalar/generic_common.hpp>
#include <duckdb/parser/expression/constant_expression.hpp>
#include <duckdb/parser/expression/function_expression.hpp>

#include <duckdb/main/client_context.hpp>
#include <duckdb/main/config.hpp>
#include <duckdb/optimizer/optimizer.hpp>
#include <duckdb/optimizer/aggregate_rewrite_helper.hpp>
#include <duckdb/optimizer/multi_stage_aggregate_rewriter.hpp>
#include <duckdb/main/relation.hpp>
#include <duckdb/main/relation/table_function_relation.hpp>
#include <duckdb/optimizer/column_binding_replacer.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include <duckdb/parser/query_node/select_node.hpp>
#include <duckdb/parser/result_modifier.hpp>
#include <duckdb/parser/parser.hpp>
#include <duckdb/parser/expression/columnref_expression.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/planner/operator/logical_filter.hpp>
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <duckdb/planner/operator/logical_column_data_get.hpp>
#include <duckdb/planner/operator/logical_distinct.hpp>
#include <duckdb/planner/operator/logical_set_operation.hpp>
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/planner/operator/logical_materialized_cte.hpp>
#include <duckdb/planner/operator/logical_cteref.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/function/window_function.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/operator/logical_any_join.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/operator/logical_limit.hpp>
#include <duckdb/planner/operator/logical_top_n.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/function/cast/cast_function_set.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/logical_operator_visitor.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <algorithm>
#include <atomic>
#include <limits>
#include <mutex>
#include <set>

#include "physical_session_internal.hpp"
namespace lemo {
namespace {
namespace d = duckdb;

namespace p = physical;
#include "independent_grouping.inc"
using namespace native_physical;

} // namespace



using namespace native_session_detail;

bool native_session_detail::native_scalar_input(const d::LogicalOperator &op) {
    using K = d::LogicalOperatorType;
    switch (op.type) {
    case K::LOGICAL_DUMMY_SCAN:
    case K::LOGICAL_EMPTY_RESULT:
        return true;
    case K::LOGICAL_AGGREGATE_AND_GROUP_BY: {
        const auto &aggregate = op.Cast<d::LogicalAggregate>();
        return aggregate.groups.empty() && aggregate.grouping_sets.size() <= 1;
    }
    case K::LOGICAL_LIMIT: {
        const auto &limit = op.Cast<d::LogicalLimit>();
        if (limit.limit_val.Type() == d::LimitNodeType::CONSTANT_VALUE &&
            limit.limit_val.GetConstantValue() <= 1) return true;
        break;
    }
    default:
        break;
    }
    return (op.type == K::LOGICAL_PROJECTION || op.type == K::LOGICAL_FILTER || op.type == K::LOGICAL_LIMIT) &&
        op.children.size() == 1 && native_scalar_input(*op.children.front());
}

NativePlanningSession::Impl::~Impl() = default;

d::LogicalType NativePlanningSession::Impl::computational_type(const p::PhysicalColumn &column) const {
    if (column.role != p::ValueRole::AggregateState && column.role != p::ValueRole::NativeValue && !column.comparison.decoded_type)
        return column.type;
    const auto cached = computational_types.find(column.value);
    const auto prove = [&](const d::LogicalType &type) {
        if (column.role == p::ValueRole::AggregateState) return type;
        require(column.comparison.domain == comparison(type).domain &&
            (!column.comparison.decoded_type || column.comparison.decoded_type->EqualsIncludingCollation(type)) &&
            (column.role == boundary_role(type) || column.role == p::ValueRole::BoundsMetadata),
            "private value computational type proof differs for " + column.name + ": " + type.ToString());
        return type;
    };
    if (cached != computational_types.end()) return prove(cached->second);
    std::optional<d::LogicalType> result;
    for (const auto &entry : regions) {
        const auto &region = entry.second;
        for (const auto &binding : region.info.bindings) {
            if (binding.direction != NativeBindingDirection::Output || binding.value.value != column.value) continue;
            const auto &type = region.plan.types.at(binding.ordinal);
            require(native_value_codec_type(type), "private value lost its computational type");
            require(!result || result->EqualsIncludingCollation(type), "ValueId has conflicting computational types");
            result = type;
        }
    }
    require(bool(result), "private value has no frozen computational type");
    return prove(*result);
}

bool NativePlanningSession::Impl::builtin_bigint_add(const d::Expression &expression) const {
    if (expression.GetExpressionClass() != d::ExpressionClass::BOUND_FUNCTION ||
        expression.GetReturnType() != d::LogicalType::BIGINT) return false;
    const auto &call = expression.Cast<d::BoundFunctionExpression>();
    // DuckDB can replace the execution callback during statistics propagation.
    if (!bigint_add_definition || call.Function().GetDefinition() != bigint_add_definition ||
        call.GetChildren().size() != 2)
        return false;
    for (const auto &child : call.GetChildren())
        if (child->GetReturnType() != d::LogicalType::BIGINT) return false;
    return true;
}

NativePlanningSession::Impl::Impl(const PhysicalBuildOptions &options, const NativeJoinConstruction &joins) : buckets(options.buckets), range_sort(options.range_sort), state_aggregates(options.state_aggregates), global_windows(options.global_windows) {
    scalar_boundary_separation = options.scalar_boundary_separation;
    window_group_limit_selector = options.window_group_limit_selector;
    join_construction = joins;
    require(buckets > 0 && buckets <= 4096, "invalid physical build bucket count");
    const auto closed_input = options.optimizer.rules.find(NativeOptimizerRule::ClosedInputPushdown);
    closed_input_pushdown = closed_input == options.optimizer.rules.end() || closed_input->second;
    const auto topn = options.optimizer.rules.find(NativeOptimizerRule::DistributedTopN);
    distributed_topn = topn == options.optimizer.rules.end() || topn->second;
    const auto grouping = options.optimizer.rules.find(NativeOptimizerRule::DistributedGroupingSets);
    independent_grouping_sets = grouping == options.optimizer.rules.end() || grouping->second;
    runtime = options.runtime ? options.runtime : std::make_shared<NativePlanningRuntime>(options.optimizer);
    runtime->require_options(options.optimizer);
    database = &runtime->database();
    connection = std::make_unique<d::Connection>(*database);
}

void NativePlanningSession::Impl::import_source(const NativeTaskSource &source, const TableDefinition &fixed) {
    require(source.port && proxies.emplace(source.port, source).second, "duplicate native source port");
    fixed_sources.emplace(source.port, fixed);
    require(source.port < std::numeric_limits<uint32_t>::max(), "native source port exhausted");
    next_proxy = std::max(next_proxy, source.port + 1);
}

p::RegionRef NativePlanningSession::Impl::region_id() { return {session, allocate_id<p::RegionId>(next_region)}; }

p::PhysicalOutput NativePlanningSession::Impl::output(p::Columns columns) {
    return {0, allocate_id<p::DatasetId>(next_dataset), std::move(columns)};
}

NativeLogicalPlan NativePlanningSession::Impl::copy(const NativeLogicalPlan &plan) const {
    require(bool(plan.root), "missing native logical plan");
    NativeLogicalPlan result;
    connection->context->RunFunctionInTransaction([&] {
        result.root = plan.root->Copy(*connection->context);
        result.root->ResolveOperatorTypes();
    });
    result.names = plan.names;
    result.types = plan.types;
    return result;
}

const NativePlanningSession::Impl::Region &NativePlanningSession::Impl::get(p::RegionRef ref) const {
    require(ref.session == session && bool(ref.region), "RegionRef belongs to a different native session");
    const auto found = regions.find(ref.region);
    require(found != regions.end(), "unknown native RegionId");
    return found->second;
}

void NativePlanningSession::Impl::remember(NativeRegionInfo info, NativeLogicalPlan plan,
              const d::vector<d::ColumnBinding> &logical_bindings) {
    const auto &columns = info.outputs.front().columns;
    const auto bindings = plan.root->GetColumnBindings();
    require(bindings.size() == columns.size() && logical_bindings.size() == columns.size(),
        "native region output binding dimensions");
    for (size_t i = 0; i < columns.size(); ++i) {
        const p::PhysicalValueRef value{{info.node, info.outputs.front().port},
            static_cast<uint32_t>(i), columns[i].value};
        info.bindings.push_back({info.ref, value, bindings[i],
            NativeBindingDirection::Output, info.outputs.front().port, static_cast<uint32_t>(i)});
    }
    const auto id = info.ref.region;
    require(regions.emplace(id, Region{std::move(info), std::move(plan)}).second, "duplicate native region");
}

void NativePlanningSession::Impl::freeze_computation(const p::PhysicalNode &node) {
    if (node.kind() == p::PhysicalNodeKind::SharedBoundary || node.kind() == p::PhysicalNodeKind::SharedRead) {
        require(shared_snapshots.emplace(node.id(),node.with_inputs(node.inputs())).second, "duplicate shared computation snapshot");
        return;
    }
    if (node.kind() != p::PhysicalNodeKind::Sort && node.kind() != p::PhysicalNodeKind::Limit && node.kind() != p::PhysicalNodeKind::TopN &&
        node.kind() != p::PhysicalNodeKind::WindowGroupLimit && node.kind() != p::PhysicalNodeKind::Window && node.kind() != p::PhysicalNodeKind::Distinct &&
        node.kind() != p::PhysicalNodeKind::OrderedDistinct && node.kind() != p::PhysicalNodeKind::SetOperation &&
        node.kind() != p::PhysicalNodeKind::PartitionLocal && node.kind() != p::PhysicalNodeKind::HashPartitionedJoin &&
        node.kind() != p::PhysicalNodeKind::BroadcastJoin && node.kind() != p::PhysicalNodeKind::PartitionedNestedLoopJoin && node.kind() != p::PhysicalNodeKind::SingleJoin &&
        node.kind() != p::PhysicalNodeKind::CompleteAggregate && node.kind() != p::PhysicalNodeKind::Values &&
        node.kind() != p::PhysicalNodeKind::Empty &&
        node.kind() != p::PhysicalNodeKind::Generator && node.kind() != p::PhysicalNodeKind::SingleRegion &&
        node.kind() != p::PhysicalNodeKind::PartialAggregate && node.kind() != p::PhysicalNodeKind::MergeAggregate &&
        node.kind() != p::PhysicalNodeKind::FinalAggregate && node.kind() != p::PhysicalNodeKind::ClosedSubquery &&
        node.kind() != p::PhysicalNodeKind::GlobalRank && node.kind() != p::PhysicalNodeKind::Offset && node.kind() != p::PhysicalNodeKind::RangeBounds && node.kind() != p::PhysicalNodeKind::RangeSummary && node.kind() != p::PhysicalNodeKind::RangeRoute) return;
    require(node.description().regions.size() == 1, "computation snapshot requires one region");
    regions.at(node.description().regions.front().region).frozen_node = node.with_inputs(node.inputs());
}

NativePlanningSession::NativePlanningSession(const PhysicalBuildOptions &options, const NativeJoinConstruction &joins)
    : impl_(std::make_unique<Impl>(options, joins)) {}
NativePlanningSession::~NativePlanningSession() = default;
NativePlanningSession::NativePlanningSession(NativePlanningSession &&) noexcept = default;
NativePlanningSession &NativePlanningSession::operator=(NativePlanningSession &&) noexcept = default;
NativePlanningSession::Impl &NativePlanningSession::state() const {
    require(bool(impl_), "native session has been moved from");
    return *impl_;
}
physical::PlanIdentity NativePlanningSession::identity() const { return state().identity; }
physical::SessionId NativePlanningSession::id() const { return state().session; }
const NativeRegionInfo &NativePlanningSession::region(p::RegionRef ref) const { return state().get(ref).info; }
const std::vector<NativePhysicalSource> &NativePlanningSession::source_bindings() const { return state().source_bindings; }

struct NativeLogicalBuild::Impl {
    // The logical tree must be destroyed before its binding session.
    std::unique_ptr<NativePlanningSession> session;
    NativeLogicalPlan plan;
    Schema public_schema;
    std::optional<NativeQueryBlock> grouping;
    PhysicalBuildOptions options;
};
NativeLogicalBuild::NativeLogicalBuild(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}
NativeLogicalBuild::~NativeLogicalBuild() = default;
NativeLogicalBuild::NativeLogicalBuild(NativeLogicalBuild &&) noexcept = default;
NativeLogicalBuild &NativeLogicalBuild::operator=(NativeLogicalBuild &&) noexcept = default;
const NativeLogicalBuild::Impl &NativeLogicalBuild::state() const {
    require(impl_ && impl_->session && impl_->plan.root, "native logical build has been consumed");
    return *impl_;
}
p::PlanIdentity NativeLogicalBuild::identity() const { return state().session->identity(); }
p::SessionId NativeLogicalBuild::session_id() const { return state().session->id(); }
const PhysicalBuildOptions &NativeLogicalBuild::options() const { return state().options; }
NativeLogicalPlan NativeLogicalBuild::copy_plan() const {
    const auto &logical = state();
    auto &session = logical.session->state();
    std::lock_guard<std::mutex> guard(session.copy_mutex);
    return session.copy(logical.plan);
}

NativeLogicalPlan NativePlanningSession::copy_region(p::RegionRef ref) const {
    auto &session = state();
    std::lock_guard<std::mutex> guard(session.copy_mutex);
    return session.copy(session.get(ref).plan);
}
NativeLogicalPlan NativePlanningSession::copy_logical_plan() const {
    auto &session = state();
    std::lock_guard<std::mutex> guard(session.copy_mutex);
    return session.copy(session.logical);
}


void NativePlanningSession::validate_partitioned_execution(
    const p::PreparedPhysicalPlan &prepared, const p::PartitionedPhysicalPlan &partitioned) const {
    using K = d::LogicalOperatorType;
    using P = p::PhysicalNodeKind;
    const auto &plan = prepared.plan();
    const auto is_gather = [](const p::PhysicalNode &node) {
        return node.kind() == P::Exchange &&
            static_cast<const p::ExchangeNode &>(node).parameters().mode == p::ExchangeMode::Gather;
    };
    const auto is_state = [](const auto &column) { return column.role == p::ValueRole::AggregateState; };
    // A capped lower bound in the selected partition domain. An aligned
    // Union can overlay branches, while concatenated Union allocates disjoint
    // partition IDs. Window and aggregate fallbacks can also recognize
    // unaggregated Join output domains.
    enum class JoinRows { None, Hash, Partitioned };
    const auto is_partitioned_join = [](P kind) {
        return kind == P::HashPartitionedJoin || kind == P::BroadcastJoin ||
            kind == P::PartitionedNestedLoopJoin;
    };
    const auto forwards_source_partitions = [](P kind) {
        return kind == P::PartitionLocal || kind == P::SharedRead || kind == P::SharedBoundary;
    };
    std::map<std::pair<p::OutputRef, JoinRows>, size_t> source_partition_bounds;
    const auto source_partitions = [&](const auto &self, p::OutputRef ref, JoinRows join_rows) -> size_t {
        const auto key = std::make_pair(ref, join_rows);
        const auto cached = source_partition_bounds.find(key);
        if (cached != source_partition_bounds.end()) return cached->second;
        const auto &node = plan.node(ref.node);
        size_t count = 0;
        if (node.kind() == P::Source) {
            const auto source = static_cast<const p::SourceNode &>(node).parameters().source;
            const auto estimate = plan.estimates().find(ref);
            // A zero-row Parquet occurrence can still have one read partition.
            const bool known_empty = estimate != plan.estimates().end() && estimate->second.rows == 0;
            if (!plan.sources().at(source).empty && !known_empty)
                count = partitioned.output(ref).partitions.size();
        } else if ((join_rows == JoinRows::Hash && node.kind() == P::HashPartitionedJoin) ||
                   (join_rows == JoinRows::Partitioned && is_partitioned_join(node.kind()))) {
            count = partitioned.output(ref).partitions.size();
        } else if (forwards_source_partitions(node.kind())) {
            count = self(self, node.inputs().front().producer, join_rows);
        } else if (node.kind() == P::UnionAll) {
            const bool concatenated = partitioned.output(ref).concatenated_inputs;
            for (const auto &branch : node.inputs()) {
                const auto child = self(self, branch.producer, join_rows);
                count = concatenated ? count + child : std::max(count, child);
                if (count >= 2) break;
            }
        }
        return source_partition_bounds.emplace(key, std::min<size_t>(2, count)).first->second;
    };
    const auto concentrates_source_rows = [&](const p::PhysicalNode &consumer,
                                              JoinRows join_rows,
                                              const std::set<uint32_t> *window_ports = nullptr) {
        std::set<p::OutputRef> producers;
        size_t partitions = 0;
        for (const auto &edge : consumer.inputs()) {
            if (window_ports && !window_ports->count(edge.port)) continue;
            auto ref = edge.producer;
            const auto *input = &plan.node(ref.node);
            if (input->kind() == P::Sort &&
                static_cast<const p::SortNode &>(*input).parameters().scope == p::OrderScope::PartitionLocal) {
                ref = input->inputs().front().producer;
                input = &plan.node(ref.node);
            }
            if (is_gather(*input)) ref = input->inputs().front().producer;
            const auto &columns = plan.output(ref).columns;
            auto producer = ref;
            if (window_ports) {
                // Two ports can read the same materialized occurrence. Its
                // forwarding nodes do not create another producer partition.
                for (;;) {
                    const auto &forward = plan.node(producer.node);
                    if (!forwards_source_partitions(forward.kind())) break;
                    producer = forward.inputs().front().producer;
                }
            }
            if (std::none_of(columns.begin(), columns.end(), is_state) && producers.insert(producer).second)
                partitions += source_partitions(source_partitions, producer, join_rows);
            if (partitions > 1) return true;
        }
        return false;
    };
    // A materialized CTE outputs its continuation. A bound read enters
    // that owner's producer in its outer scope, where the owner is not visible.
    using CteScope = std::vector<d::LogicalOperator *>;
    const auto cte_input = [](d::LogicalOperator &op, CteScope &scope) -> d::LogicalOperator * {
        if (op.type == K::LOGICAL_MATERIALIZED_CTE) {
            if (op.children.size() != 2 ||
                !op.Cast<d::LogicalMaterializedCTE>().correlated_columns.empty()) return nullptr;
            scope.push_back(&op);
            return op.children[1].get();
        }
        const auto &ref = op.Cast<d::LogicalCTERef>();
        if (ref.is_recurring || ref.correlated_columns) return nullptr;
        while (!scope.empty()) {
            auto &owner = *scope.back();
            scope.pop_back();
            if (owner.Cast<d::LogicalMaterializedCTE>().table_index == ref.cte_index)
                return owner.children[0].get();
        }
        return nullptr;
    };
    const auto closed_window_concentrates = [&](const p::PhysicalNode &node, bool require_finite) {
        if (node.kind() != P::SingleRegion) return false;
        const auto &spec = static_cast<const p::SingleRegionNode &>(node).parameters();
        if (require_finite && spec.reason != p::SingleRegionReason::ClosedEvaluation) return false;
        const auto &region = state().get(spec.computation);
        std::set<uint32_t> ports;
        std::set<const d::LogicalOperator *> visited;
        const auto collect_ports = [&](const auto &self, d::LogicalOperator &op, CteScope scope) -> bool {
            // A shared native producer can be reached by multiple bound reads.
            if (!visited.insert(&op).second) return true;
            if (op.type == K::LOGICAL_MATERIALIZED_CTE || op.type == K::LOGICAL_CTE_REF) {
                auto *input = cte_input(op, scope);
                return input && self(self, *input, std::move(scope));
            }
            if (op.type == K::LOGICAL_GET && op.children.empty()) {
                const auto sources = native_fragment_sources(op);
                if (sources.size() != 1) return false;
                const auto mapped = std::find_if(region.info.inputs.begin(), region.info.inputs.end(),
                    [&](const NativeRegionInput &input) { return input.proxy.port == sources.front().port; });
                if (mapped == region.info.inputs.end()) return false;
                ports.insert(mapped->port);
                return true;
            }
            if (op.type == K::LOGICAL_DUMMY_SCAN || op.type == K::LOGICAL_EMPTY_RESULT)
                return op.children.empty();
            if (op.type == K::LOGICAL_UNION && op.Cast<d::LogicalSetOperation>().setop_all)
                return std::all_of(op.children.begin(), op.children.end(), [&](const auto &child) {
                    return self(self, *child, scope);
                });
            return (op.type == K::LOGICAL_PROJECTION || op.type == K::LOGICAL_FILTER ||
                    op.type == K::LOGICAL_ORDER_BY || op.type == K::LOGICAL_WINDOW ||
                    op.type == K::LOGICAL_EXPRESSION_GET) &&
                op.children.size() == 1 && self(self, *op.children.front(), std::move(scope));
        };
        CteScope scope;
        bool finite = false;
        auto *op = region.plan.root.get();
        while (op) {
            if (op->type == K::LOGICAL_MATERIALIZED_CTE || op->type == K::LOGICAL_CTE_REF) {
                op = cte_input(*op, scope);
                continue;
            }
            if (op->children.size() != 1) break;
            switch (op->type) {
            case K::LOGICAL_WINDOW:
                return (!require_finite || finite) &&
                    std::all_of(op->expressions.begin(), op->expressions.end(), [](const auto &expression) {
                        return expression->template Cast<d::BoundWindowExpression>().Partitions().empty();
                    }) && collect_ports(collect_ports, *op->children.front(), std::move(scope)) &&
                    concentrates_source_rows(node, JoinRows::Partitioned, &ports);
            case K::LOGICAL_PROJECTION:
            case K::LOGICAL_FILTER:
            case K::LOGICAL_ORDER_BY:
                break;
            case K::LOGICAL_LIMIT:
            case K::LOGICAL_TOP_N:
                finite = true;
                break;
            default:
                return false;
            }
            op = op->children.front().get();
        }
        return false;
    };
    const auto traces_single_input = [&](P kind) {
        return forwards_source_partitions(kind) || kind == P::TopN || kind == P::Limit || kind == P::Sort;
    };
    const auto first_concentrating_gather = [&](p::OutputRef upstream) -> std::optional<p::OutputRef> {
        // A candidate applied to an already-Single input cannot bound an
        // earlier Gather. Follow it, and any Gather with one producer
        // partition, until the first boundary that actually concentrates rows.
        while (partitioned.output(upstream).partitions.size() == 1) {
            const auto &input = plan.node(upstream.node);
            if (is_gather(input)) {
                const auto producer = input.inputs().front().producer;
                if (partitioned.output(producer).partitions.size() > 1) return upstream;
            } else if (input.inputs().size() != 1 || !traces_single_input(input.kind())) {
                break;
            }
            upstream = input.inputs().front().producer;
        }
        return {};
    };
    const auto gathers_input_rows = [&](p::OutputRef gather, bool require_source_proof, JoinRows join_rows = JoinRows::None) {
        const auto producer = plan.node(gather.node).inputs().front().producer;
        const auto &columns = plan.output(producer).columns;
        return (!require_source_proof || source_partitions(source_partitions, producer, join_rows) > 1) &&
            std::none_of(columns.begin(), columns.end(), is_state);
    };

    const auto validate_closed_finite_filter = [&](const p::SingleRegionNode &node) {
        const auto &spec = node.parameters();
        if (spec.reason != p::SingleRegionReason::ClosedEvaluation ||
            spec.semantic_families != std::vector<std::string>{"evaluation_demand"}) return;
        const auto &region = state().get(spec.computation);
        auto &root = *region.plan.root;
        if (root.type == K::LOGICAL_LIMIT && root.children.size() == 1) {
            const auto &limit = root.Cast<d::LogicalLimit>().limit_val;
            if (limit.Type() != d::LimitNodeType::CONSTANT_VALUE || limit.GetConstantValue() == 0) return;
        } else if (root.type != K::LOGICAL_MATERIALIZED_CTE || root.children.size() != 2) {
            return;
        }

        if (root.type == K::LOGICAL_MATERIALIZED_CTE) {
            // Reuse the same scoped proof on the frozen body. A complete reader
            // dominates finite readers; a finite filter elsewhere in the region
            // does not imply that this producer is finitely consumed.
            const auto demands = native_query_detail::evaluation_demands(root);
            const auto producer_demand = demands.shared.find(root.Cast<d::LogicalMaterializedCTE>().table_index.index);
            if (producer_demand == demands.shared.end() || !native_query_detail::finite_demand(producer_demand->second) ||
                (producer_demand->second.kind == native_query_detail::DemandKind::Prefix &&
                 producer_demand->second.rows == 0)) return;
        }

        const auto validate_branch = [&](const auto &self, d::LogicalOperator &op, bool sensitive_filter) -> void {
            if (op.type == K::LOGICAL_UNION && op.Cast<d::LogicalSetOperation>().setop_all) {
                for (auto &child : op.children) self(self, *child, sensitive_filter);
                return;
            }
            if ((op.type == K::LOGICAL_FILTER || op.type == K::LOGICAL_PROJECTION) && op.children.size() == 1) {
                sensitive_filter |= op.type == K::LOGICAL_FILTER && native_query_detail::evaluation_sensitive(op);
                self(self, *op.children.front(), sensitive_filter);
                return;
            }
            if (!sensitive_filter || op.type != K::LOGICAL_GET || !op.children.empty()) return;
            const auto sources = native_fragment_sources(op);
            if (sources.size() != 1) return;
            const auto region_input = std::find_if(region.info.inputs.begin(), region.info.inputs.end(),
                [&](const NativeRegionInput &input) { return input.proxy.port == sources.front().port; });
            if (region_input == region.info.inputs.end()) return;
            const auto input = std::find_if(node.inputs().begin(), node.inputs().end(),
                [&](const p::InputPort &input) { return input.port == region_input->port; });
            if (input == node.inputs().end()) return;
            const auto gather = first_concentrating_gather(input->producer);
            if (!gather) return;
            auto producer = plan.node(gather->node).inputs().front().producer;
            while (forwards_source_partitions(plan.node(producer.node).kind()))
                producer = plan.node(producer.node).inputs().front().producer;
            if (!is_partitioned_join(plan.node(producer.node).kind()) ||
                !gathers_input_rows(*gather, true, JoinRows::Partitioned)) return;
            unavailable("filter has no safe distributed plan: finite filter would gather input rows into one task");
        };
        validate_branch(validate_branch, *root.children.front(), false);
    };

    const auto validate_closed_global_aggregate = [&](const p::SingleRegionNode &node) {
        const auto &spec = node.parameters();
        if (spec.reason != p::SingleRegionReason::ClosedNativeRegion ||
            spec.semantic_families != std::vector<std::string>{"global_aggregate_finalize"}) return;
        const auto &region = state().get(spec.computation);

        // Check the prepared producer of each proxy reached through an
        // ungrouped aggregate. Preparation may have inserted a Gather.
        const auto validate_proxy = [&](d::LogicalOperator &op) {
            const auto sources = native_fragment_sources(op);
            if (sources.size() != 1) return;
            const auto region_input = std::find_if(region.info.inputs.begin(), region.info.inputs.end(),
                [&](const NativeRegionInput &input) { return input.proxy.port == sources.front().port; });
            if (region_input == region.info.inputs.end()) return;
            const auto prepared_input = std::find_if(node.inputs().begin(), node.inputs().end(),
                [&](const p::InputPort &input) { return input.port == region_input->port; });
            if (prepared_input == node.inputs().end()) return;
            const auto gather = first_concentrating_gather(prepared_input->producer);
            if (gather && gathers_input_rows(*gather, true, JoinRows::Partitioned))
                unavailable("aggregate has no safe distributed plan: closed global aggregate would gather input rows into one task");
        };

        // Scalar CROSS JOIN branches can read the same bound CTE producer.
        // Keep each branch's scope and remember whether its path crossed an
        // aggregate, even when an outer aggregate already consumes reduced rows.
        std::set<const d::LogicalOperator *> visited[2];
        const auto walk = [&](const auto &self, d::LogicalOperator &op, CteScope scope, bool found_aggregate) -> void {
            if (!visited[found_aggregate].insert(&op).second) return;
            if (op.type == K::LOGICAL_MATERIALIZED_CTE || op.type == K::LOGICAL_CTE_REF) {
                if (auto *input = cte_input(op, scope)) self(self, *input, std::move(scope), found_aggregate);
                return;
            }
            if (op.type == K::LOGICAL_CROSS_PRODUCT && op.children.size() == 2) {
                for (const auto &child : op.children) self(self, *child, scope, found_aggregate);
                return;
            }
            if (op.type == K::LOGICAL_GET && op.children.empty()) {
                if (found_aggregate) validate_proxy(op);
                return;
            }
            if (op.children.size() != 1) return;
            if (op.type == K::LOGICAL_AGGREGATE_AND_GROUP_BY) {
                if (!op.Cast<d::LogicalAggregate>().groups.empty()) return;
                found_aggregate = true;
            } else if (op.type != K::LOGICAL_PROJECTION &&
                       (found_aggregate ? op.type != K::LOGICAL_FILTER : op.type != K::LOGICAL_LIMIT)) {
                return;
            }
            self(self, *op.children.front(), std::move(scope), found_aggregate);
        };
        walk(walk, *region.plan.root, {}, false);
    };

    // Keep GroupingSets diagnostics ahead of those on upstream operators.
    for (const auto &entry : plan.nodes()) {
        const auto &node = *entry.second;
        if (node.kind() != P::GroupingSetsAggregate) continue;
        const auto direct_input = node.inputs().front().producer;
        if (const auto gather = first_concentrating_gather(direct_input)) {
            const bool direct = *gather == direct_input;
            if (gathers_input_rows(*gather, !direct)) {
                if (direct)
                    unavailable("GROUPING SETS has no safe distributed plan: native fallback would gather input rows into one task");
                unavailable("GROUPING SETS has no safe distributed plan: upstream operator would gather input rows into one task");
            }
        }
        const auto &input = plan.node(direct_input.node);
        if (closed_window_concentrates(input, false))
            unavailable("GROUPING SETS has no safe distributed plan: upstream window would gather input rows into one task");
    }
    // Keep required complete domains, but reject a fallback that would
    // concentrate source rows instead of using a proven decomposition.
    for (const auto &entry : plan.nodes()) {
        const auto &node = *entry.second;
        if ((state().finite_global_windows.count(node.id()) && concentrates_source_rows(node, JoinRows::None)) ||
            closed_window_concentrates(node, true))
            unavailable("global window has no safe distributed plan: finite consumption would gather input rows into one task");
        const char *gather_error = nullptr;
        auto join_rows = JoinRows::None;
        if (node.kind() == P::Sort &&
            static_cast<const p::SortNode &>(node).parameters().scope == p::OrderScope::Global) {
            gather_error = "ORDER BY has no safe distributed plan: global sort would gather input rows into one task";
        } else if (node.kind() == P::TopN &&
            static_cast<const p::TopNNode &>(node).parameters().slice.role == p::SliceRole::GlobalFinal) {
            gather_error = "TOP N has no safe distributed plan: global TopN would gather input rows into one task";
        } else if (node.kind() == P::Window &&
            static_cast<const p::WindowNode &>(node).parameters().partition_keys.empty()) {
            gather_error = "global window has no safe distributed plan: complete window would gather input rows into one task";
            join_rows = JoinRows::Partitioned;
        } else if (node.kind() == P::CompleteAggregate &&
            static_cast<const p::CompleteAggregateNode &>(node).parameters().groups.empty()) {
            gather_error = "aggregate has no safe distributed plan: complete global aggregate would gather input rows into one task";
            join_rows = JoinRows::Hash;
        }
        if (gather_error) {
            const auto gather = first_concentrating_gather(node.inputs().front().producer);
            if (gather && gathers_input_rows(*gather, true, join_rows)) unavailable(gather_error);
        }
        if (node.kind() == P::SingleRegion) {
            const auto &region = static_cast<const p::SingleRegionNode &>(node);
            validate_closed_global_aggregate(region);
            validate_closed_finite_filter(region);
        }
    }
}

NativePhysicalBuild::NativePhysicalBuild(std::unique_ptr<NativePlanningSession> owner, p::DraftPhysicalPlan draft)
    : session(std::move(owner)), plan(std::move(draft)) {
    require(session && session->id() == plan.plan().session() && session->identity() == plan.plan().identity(),
        "native session and owned physical plan identities differ");
}
p::EncodedPhysicalFragment encode_native_region(NativePlanningSession &owner, const p::FragmentRequest &request) {
    auto &state = owner.state();
    std::lock_guard<std::mutex> guard(state.copy_mutex);
    return state.encode(request);
}
namespace {
// Retain the existing native eligibility and cardinality facts. Policy and
// numerical cost accumulation belong to the independent optimizer.
std::optional<long double> collect_join_order_statistics(d::LogicalOperator &op, d::ClientContext &context,
        p::JoinOrderStatistics &statistics) {
    using K = d::LogicalOperatorType;
    if (op.HasSideEffects() || op.HasVolatileExpressions()) return {};
    std::vector<long double> inputs;
    for (auto &child : op.children) {
        const auto rows = collect_join_order_statistics(*child, context, statistics);
        if (!rows) return {};
        inputs.push_back(*rows);
    }
    if (op.type == K::LOGICAL_DELIM_JOIN) return {};
    const auto comparison = op.type == K::LOGICAL_COMPARISON_JOIN;
    const auto arbitrary = op.type == K::LOGICAL_ANY_JOIN;
    if (!comparison && !arbitrary && op.type != K::LOGICAL_CROSS_PRODUCT)
        return static_cast<long double>(op.EstimateCardinality(context));

    if (inputs.size() != 2 || ((comparison || arbitrary) &&
        op.Cast<d::LogicalJoin>().join_type != d::JoinType::INNER)) return {};
    const auto hash_key = [](const auto &condition) {
        if (!condition.IsComparison()) return false;
        const auto comparison_type = condition.GetComparisonType();
        if (comparison_type != d::ExpressionType::COMPARE_EQUAL &&
            comparison_type != d::ExpressionType::COMPARE_NOT_DISTINCT_FROM) return false;
        const auto &left = condition.GetLHS();
        const auto &right = condition.GetRHS();
        return left.GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF &&
            right.GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF &&
            left.GetReturnType() == right.GetReturnType() &&
            native_join_hash_type(left.GetReturnType(), true);
    };
    const bool keyed = comparison && [&] {
        const auto &conditions = op.Cast<d::LogicalComparisonJoin>().conditions;
        return std::any_of(conditions.begin(), conditions.end(), hash_key);
    }();
    const auto rows = static_cast<long double>(op.EstimateCardinality(context));
    statistics.push_back({keyed, inputs[0], inputs[1], rows,
        op.children[0]->types.size(), op.children[1]->types.size(), op.types.size()});
    return rows;
}
} // namespace

std::optional<p::JoinOrderStatistics> NativePlanningSession::join_order_statistics() const {
    auto &session = state();
    std::lock_guard<std::mutex> guard(session.copy_mutex);
    require(bool(session.logical.root), "missing native logical plan");
    p::JoinOrderStatistics statistics;
    if (!collect_join_order_statistics(*session.logical.root, *session.connection->context, statistics)) return {};
    return statistics;
}

// For a single inner comparison join, track which side owns fallible
// keys. Reordering this join can turn lazy probe evaluation into eager
// build evaluation when fixed-source cardinality is unavailable.
static std::optional<std::pair<bool,bool>> single_inner_fallible_keys(d::LogicalOperator &root) {
    auto *op = &root;
    while (op->children.size() == 1 &&
           (op->type == d::LogicalOperatorType::LOGICAL_PROJECTION ||
            (op->type == d::LogicalOperatorType::LOGICAL_FILTER && !native_query_detail::evaluation_sensitive(*op))))
        op = op->children.front().get();
    if (op->type != d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN) return {};
    const auto &join = op->Cast<d::LogicalComparisonJoin>();
    if (join.join_type != d::JoinType::INNER || join.conditions.empty()) return {};
    const auto source = [](d::LogicalOperator *input) {
        while ((input->type == d::LogicalOperatorType::LOGICAL_PROJECTION ||
                input->type == d::LogicalOperatorType::LOGICAL_FILTER) && input->children.size() == 1)
            input = input->children.front().get();
        return input->type == d::LogicalOperatorType::LOGICAL_GET && input->children.empty() &&
            native_fragment_sources(*input).size() == 1;
    };
    if (!source(op->children[0].get()) || !source(op->children[1].get())) return {};
    std::pair<bool,bool> fallible{};
    for (const auto &condition : join.conditions) {
        if (!condition.IsComparison() || condition.GetComparisonType() != d::ExpressionType::COMPARE_EQUAL)
            return {};
        fallible.first |= condition.GetLHS().CanThrow();
        fallible.second |= condition.GetRHS().CanThrow();
    }
    return fallible;
}

// DuckDB's filter pushdown runs before join ordering can produce RIGHT_SEMI.
// Move a one-key existence test below a pure inner join when its key belongs
// to exactly one input. This keeps the joined side's bindings and the original
// semi-join producer while making the filtered input available to the Join.
static void push_right_semi_below_inner(d::unique_ptr<d::LogicalOperator> &root) {
    for (auto &child : root->children) push_right_semi_below_inner(child);
    if (root->type != d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN || root->children.size() != 2) return;
    auto &semi = root->Cast<d::LogicalComparisonJoin>();
    if (semi.join_type != d::JoinType::RIGHT_SEMI || semi.conditions.size() != 1 ||
        !semi.conditions.front().IsComparison() ||
        semi.conditions.front().GetComparisonType() != d::ExpressionType::COMPARE_EQUAL ||
        root->children[1]->type != d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN) return;
    auto &inner = root->children[1]->Cast<d::LogicalComparisonJoin>();
    if (inner.join_type != d::JoinType::INNER || inner.children.size() != 2 || inner.conditions.empty()) return;
    const auto safe_tree = [&](const auto &self,d::LogicalOperator &node)->bool {
        if (native_query_detail::evaluation_sensitive(node)) return false;
        for (auto &child:node.children) if (!self(self,*child)) return false;
        return true;
    };
    if (native_query_detail::evaluation_sensitive(inner) ||
        !safe_tree(safe_tree,*inner.children[0]) || !safe_tree(safe_tree,*inner.children[1])) return;
    const auto &key = semi.conditions.front().GetRHS();
    const auto &other_key = semi.conditions.front().GetLHS();
    if (key.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF ||
        other_key.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF) return;
    const auto &ref = key.Cast<d::BoundColumnRefExpression>();
    const auto &other_ref = other_key.Cast<d::BoundColumnRefExpression>();
    if (ref.Depth() != 0 || other_ref.Depth() != 0) return;
    const auto contains = [&](d::LogicalOperator &node,d::ColumnBinding binding) {
        const auto bindings = node.GetColumnBindings();
        return std::find(bindings.begin(), bindings.end(), binding) != bindings.end();
    };
    if (!contains(*root->children[0],other_ref.Binding())) return;
    const bool first = contains(*inner.children[0],ref.Binding());
    const bool second = contains(*inner.children[1],ref.Binding());
    if (first == second) return;
    const size_t side = first ? 0 : 1;
    const auto before = root->GetColumnBindings();
    const auto before_types = root->types;
    auto projection = std::move(semi.right_projection_map);
    auto moved_semi = std::move(root);
    auto moved_inner = std::move(moved_semi->children[1]);
    moved_semi->children[1] = std::move(moved_inner->children[side]);
    moved_inner->children[side] = std::move(moved_semi);
    if (projection.empty()) root = std::move(moved_inner);
    else {
        auto filter = d::make_uniq<d::LogicalFilter>();
        filter->projection_map = std::move(projection);
        filter->children.push_back(std::move(moved_inner));
        root = std::move(filter);
    }
    root->ResolveOperatorTypes();
    require(root->GetColumnBindings() == before && root->types == before_types,
        "semi pushdown changed output bindings or types");
}

std::optional<NativeLogicalPlan> NativePlanningSession::Impl::build_logical_plan(
        const NativeQuery &query, const TableCatalog &fixed, const PhysicalBuildOptions &options) {
    const auto sources = [&] { StartupTrace timing("master","native.bind_sources");
        return native_query_detail::bind_sources(*connection, query, fixed, binding_options(options)); }();
    for (const auto &source : sources) import_source(source, fixed.at(source.identity));

    auto statement = d::make_uniq<d::SelectStatement>();
    statement->node = [&] { StartupTrace timing("master","native.build_ast");
        return native_query_detail::build_query(*connection, query); }();

    // Preserve finite payload evaluation before optional optimizer passes can
    // insert compressed-key projection layers between Order and its payload.
    const auto disabled = disabled_native_optimizer_rules(options.optimizer);
    const bool can_reorder = !disabled.count(NativeOptimizerRule::JoinOrder) ||
        !disabled.count(NativeOptimizerRule::BuildSideProbeSide);
    const bool uncertain_rows = std::any_of(sources.begin(), sources.end(), [&](const auto &source) {
        const auto &table = fixed.at(source.identity);
        return !table.empty_source && (!table.statistics || !table.statistics->rows_known);
    });
    std::optional<std::pair<bool,bool>> original_keys;
    auto optimized_plan = [&] { StartupTrace timing("master","native.logical_plan");
        return plan_native_query(*connection, std::move(statement),
        [&](d::unique_ptr<d::LogicalOperator> &root, d::Binder &binder) {
            if (can_reorder && uncertain_rows) original_keys = single_inner_fallible_keys(*root);
            defer_topn_payload(root, binder);
        }); }();
    push_right_semi_below_inner(optimized_plan.root);
    if (original_keys && original_keys->first && !original_keys->second) {
        const auto optimized = single_inner_fallible_keys(*optimized_plan.root);
        // Rebind in an isolated session before physical lowering if a fallible
        // key moved from the probe side to the eagerly evaluated build side.
        if (optimized && optimized->second && !optimized->first) return std::nullopt;
    }
    if (independent_grouping_sets) {
        StartupTrace timing("master","native.grouping_rewrite");
        connection->context->RunFunctionInTransaction([&] {
            auto binder = d::Binder::CreateBinder(*connection->context);
            d::LogicalPlanStatement rebound(std::move(optimized_plan.root));
            auto bound = binder->Bind(static_cast<d::SQLStatement &>(rebound));
            optimized_plan.root = std::move(bound.plan);
            d::Optimizer optimizer(*binder, *connection->context);
            independent_grouping::IndependentGroupingSets rewrite(optimizer);
            rewrite.VisitOperator(optimized_plan.root);
            optimized_plan.root->ResolveOperatorTypes();
            d::Planner::VerifyPlan(*connection->context, optimized_plan.root);
        });
    }
    return optimized_plan;
}

p::DraftPhysicalPlan NativePlanningSession::Impl::build_physical_plan(
        NativeLogicalPlan optimized_plan, const Schema &public_schema, std::optional<NativeQueryBlock> grouping_spec) {
    logical = std::move(optimized_plan);
    bool native_grouping_sets=false;
    std::function<void(d::LogicalOperator &)> grouping=[&](d::LogicalOperator &op) {
        if(op.type==d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY)
            native_grouping_sets |= op.Cast<d::LogicalAggregate>().grouping_sets.size()>1;
        for(auto &child:op.children)grouping(*child);
    };
    grouping(*logical.root);
    // A rewritten cascade is already an ordinary CTE/aggregate/Union graph.
    if (grouping_spec && native_grouping_sets) closed_grouping = std::move(grouping_spec);
    StartupTrace timing("master","native.physical_graph");
    return finish(&public_schema);
}

NativeLogicalBuild bind_native_logical_query(const NativeQuery &query, const TableCatalog &fixed,
    const PhysicalBuildOptions &options, const NativeJoinConstruction &joins) {
    if (query.native_analysis_only) unavailable("analysis template cannot execute");
    validate_native_query(query);
    if (query.native_query_version < 9)
        unavailable("owned scoped native Query is required; no historical adapter");
    auto result = std::make_unique<NativeLogicalBuild::Impl>();
    result->session.reset(new NativePlanningSession(options, joins));
    auto logical_plan = result->session->state().build_logical_plan(query, fixed, options);
    if (!logical_plan) {
        auto retained = options;
        retained.runtime.reset();
        retained.optimizer.rules[NativeOptimizerRule::JoinOrder] = false;
        retained.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide] = false;
        return bind_native_logical_query(query, fixed, retained, joins);
    }
    result->plan = std::move(*logical_plan);
    const auto &root_block = query.native_blocks.at(query.native_root - 1);
    result->public_schema = root_block.output_schema;
    if (!root_block.grouping_sets.empty()) result->grouping = root_block;
    result->options = options;
    return NativeLogicalBuild(std::move(result));
}

NativePhysicalBuild build_native_physical_plan(NativeLogicalBuild logical) {
    auto input = std::move(logical.impl_);
    require(input && input->session && input->plan.root, "native logical build has been consumed");
    auto draft = input->session->state().build_physical_plan(std::move(input->plan), input->public_schema,
        std::move(input->grouping));
    return {std::move(input->session), std::move(draft)};
}

} // namespace lemo
