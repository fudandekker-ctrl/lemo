#include "physical_session_internal.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/connection.hpp>
#include "lemo/native_planning/task.hpp"
#include "lemo/native_planning/distribution.hpp"
#include "lemo/native_planning/detail/row_domains.hpp"
#include "cte_scopes.hpp"
#include "evaluation_demand.hpp"
#include <duckdb/storage/statistics/numeric_stats.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/parser/result_modifier.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_distinct.hpp>
#include <duckdb/planner/operator/logical_set_operation.hpp>
#include <duckdb/function/window_function.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_limit.hpp>
#include <duckdb/planner/operator/logical_top_n.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/function/cast/cast_function_set.hpp>
#include <algorithm>
#include <atomic>
#include <limits>
#include <mutex>
#include <set>

namespace lemo {
using namespace native_physical;
using namespace native_session_detail;

void NativePlanningSession::Impl::select_window_limits(d::LogicalOperator &op) {
    window_limits = native_physical::select_window_limits(op, window_group_limit_selector, &Impl::same_window_spec);
}

p::OutputRef NativePlanningSession::Impl::window_candidates(d::LogicalOperator &op, p::OutputRef parent, p::DraftPhysicalPlan &draft,
                              const std::vector<uint32_t> &path, const native_physical::WindowLimitCandidate &candidate) {
    native_physical::WindowBuildContext context{*connection,
        [this] { return allocate_id<p::ValueId>(next_value); },
        [this](d::LogicalOperator &op, const std::vector<p::OutputRef> &parents, p::Columns columns, p::DraftPhysicalPlan &draft) {
            return describe(op, parents, std::move(columns), draft);
        },
        [this](d::LogicalOperator &op, const p::NodeDescription &description, const std::vector<uint32_t> &path) {
            cut_region(op, description, path);
        },
        [this](p::RegionRef ref, const std::function<void(NativeRegionInfo &, NativeLogicalPlan &)> &edit) {
            auto &region = regions.at(ref.region);
            require(ref.session == session && !region.frozen_node, "cannot edit a foreign or frozen native Region");
            edit(region.info, region.plan);
        },
        [this](const p::PhysicalNode &node) { freeze_computation(node); },
        [this](const d::Expression &expression, d::LogicalOperator &child, p::OutputRef parent, const p::DraftPhysicalPlan &draft) {
            return value_ref(expression, child, parent, draft);
        }};
    return native_physical::build_window_candidates(context, op, parent, draft, path, candidate);
}

native_physical::SharedRegionBuilder &NativePlanningSession::Impl::shared_builder() {
    if (!shared_regions_) shared_regions_ = std::make_unique<native_physical::SharedRegionBuilder>(
        native_physical::SharedBuildContext{region_build_services(),
            [this](p::ValueId value, const d::LogicalType &type) {
                const auto inserted = computational_types.emplace(value, type);
                require(inserted.second || inserted.first->second.EqualsIncludingCollation(type),
                    "CTE occurrence changes computational type");
            }});
    return *shared_regions_;
}

std::optional<p::OutputRef> NativePlanningSession::Impl::build_shared(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                                       const std::vector<uint32_t> &path) {
    return shared_builder().build(op, draft, path);
}

native_physical::ClosedRegionBuilder &NativePlanningSession::Impl::closed_builder() {
    if (!closed_regions_) closed_regions_ = std::make_unique<native_physical::ClosedRegionBuilder>(
        native_physical::ClosedBuildContext{*connection, buckets, closed_input_pushdown,
        evaluation, closed_grouping_outputs, count_finalizer, region_build_services(),
        [this](uint64_t index) { return shared_builder().contains(index); },
        [this](d::LogicalOperator &op, p::DraftPhysicalPlan &draft, const std::vector<uint32_t> &path) {
            return source(op, draft, path);
        },
        [this](d::LogicalOperator &op, p::DraftPhysicalPlan &draft, const std::vector<uint32_t> &path) {
            return build_shared(op, draft, path);
        },
        [this](d::LogicalOperator &op) {
            require(next_proxy && next_proxy < std::numeric_limits<uint32_t>::max(), "closed subquery proxy identity exhausted");
            NativeFragmentSource proxy;
            proxy.port = next_proxy++;
            proxy.identity = "physical-closed-input-" + std::to_string(session.value) + "-" + std::to_string(proxy.port);
            for (size_t i = 0; i < op.types.size(); ++i) {
                proxy.names.push_back("__physical_input_" + std::to_string(i));
                proxy.types.push_back(op.types[i]);
            }
            register_native_fragment_source(*connection, proxy);
            return proxy;
        },
        [this](p::RegionRef ref, p::GroupingSetsSpec spec) { regions.at(ref.region).info.grouping_sets = std::move(spec); },
        [this](d::LogicalOperator &op) -> std::optional<uint64_t> {
            const auto sources = native_fragment_sources(op);
            if (sources.size() != 1) return {};
            const auto fixed = fixed_sources.find(sources.front().port);
            if (fixed == fixed_sources.end() || !fixed->second.statistics ||
                !fixed->second.statistics->rows_known) return {};
            return fixed->second.statistics->rows;
        }});
    return *closed_regions_;
}

bool NativePlanningSession::Impl::owns_subquery_expression(d::LogicalOperator &op) {
    return closed_builder().owns_subquery_expression(op);
}

bool NativePlanningSession::Impl::closed_input(d::LogicalOperator &root, bool full_input, bool private_intermediates,
              bool preserve_scalar_guards, bool retain_evaluation) {
    return closed_builder().closed_input(root, full_input, private_intermediates, preserve_scalar_guards, retain_evaluation);
}

bool NativePlanningSession::Impl::evaluation_closure(d::LogicalOperator &op) {
    return closed_builder().evaluation_closure(op);
}

bool NativePlanningSession::Impl::independent_ordered(d::LogicalOperator &root) {
    return closed_builder().independent_ordered(root);
}

bool NativePlanningSession::Impl::private_aggregate_family(d::LogicalOperator &op) {
    return closed_builder().private_aggregate_family(op);
}

bool NativePlanningSession::Impl::compressed_aggregate_family(d::LogicalOperator &op) {
    return closed_builder().compressed_aggregate_family(op);
}

bool NativePlanningSession::Impl::global_aggregate_finalize_family(d::LogicalOperator &op) {
    return closed_builder().global_aggregate_finalize_family(op);
}

bool NativePlanningSession::Impl::grouped_aggregate_finalize_family(d::LogicalOperator &op) {
    return closed_builder().grouped_aggregate_finalize_family(op);
}

bool NativePlanningSession::Impl::needs_aggregate_demand_closure(d::LogicalOperator &op) {
    return closed_builder().needs_aggregate_demand_closure(op);
}

bool NativePlanningSession::Impl::normalize_aggregate_demand_scope(d::unique_ptr<d::LogicalOperator> &root) {
    return closed_builder().normalize_aggregate_demand_scope(root);
}

bool NativePlanningSession::Impl::aggregate_demand_closure(d::LogicalOperator &op) {
    return closed_builder().aggregate_demand_closure(op);
}

p::OutputRef NativePlanningSession::Impl::closed_subquery(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                         const std::vector<uint32_t> &path,
                         const NativeQueryBlock *grouping,
                         native_physical::ClosedRegionKind kind) {
    return closed_builder().closed_subquery(op, draft, path, grouping, kind,
        kind == native_physical::ClosedRegionKind::Subquery && complete_scalar_guards.count(&op));
}

p::OutputRef NativePlanningSession::Impl::build_closed_grouping(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                                const std::vector<uint32_t> &path, const NativeQueryBlock &block) {
    return closed_builder().build_closed_grouping(op, draft, path, block);
}

bool NativePlanningSession::Impl::private_grouping_state_family(d::LogicalOperator &root) {
    return closed_builder().private_grouping_state_family(root);
}

NativeRegionInput NativePlanningSession::Impl::register_region_input(uint32_t port, p::OutputRef parent, const p::DraftPhysicalPlan &draft,
        const char *identity_prefix, const char *exhausted_message) {
    // Encoding normalizes query-wide proxy identities to bounded Task-local ports.
    require(next_proxy && next_proxy < std::numeric_limits<uint32_t>::max(), exhausted_message);
    NativeTaskSource source{next_proxy++, identity_prefix + std::to_string(session.value) + "-" +
        std::to_string(next_region), p::physical_wire_schema(draft.plan().output(parent).columns)};
    auto proxy = native_source_definition(source);
    const auto &columns = draft.plan().output(parent).columns;
    for (size_t i = 0; i < columns.size(); ++i) proxy.types[i] = computational_type(columns[i]);
    register_native_fragment_source(*connection, proxy);
    return {port, parent, std::move(proxy)};
}

NativeRegionInput NativePlanningSession::Impl::state_input(p::OutputRef parent, const p::DraftPhysicalPlan &draft) {
    return register_region_input(0, parent, draft, "physical-state-input-", "state region proxy identity exhausted");
}

NativeRegionInput NativePlanningSession::Impl::range_input(uint32_t port, p::OutputRef parent, const p::DraftPhysicalPlan &draft) {
    return register_region_input(port, parent, draft, "physical-range-input-", "Range proxy identity exhausted");
}

bool NativePlanningSession::Impl::proven_window_parameter(const d::Expression &expression) const {
    if (expression.IsVolatile() || !expression.IsConsistent()) return false;
    if (!expression.CanThrow()) return true;
    if (expression.GetExpressionClass() != d::ExpressionClass::BOUND_FUNCTION) return false;
    const auto &call = expression.Cast<d::BoundFunctionExpression>();
    const auto &function = call.Function();
    if (function.HasBindLambdaCallback()) return false;
    for (const auto &child : call.GetChildren()) if (!proven_window_parameter(*child)) return false;
    if (function.GetErrorMode() == d::FunctionErrors::CANNOT_ERROR) return true;
    // The pinned integral modulo wrapper can fail only for zero or
    // signed-minimum / -1. A fixed divisor excluding both is total;
    // retain the original native call and every finite-demand guard.
    const auto name = function.GetName().GetIdentifierName();
    if ((name != "%" && name != "mod") ||
        function.GetCatalogName() != d::Identifier("system") ||
        function.GetSchemaName() != d::Identifier("main") || call.GetChildren().size() != 2 || call.BindInfo()) return false;
    const auto &left = *call.GetChildren()[0], &right = *call.GetChildren()[1];
    const auto type = left.GetReturnType();
    if (type != right.GetReturnType() || type.HasAlias() ||
        (type != d::LogicalType::TINYINT && type != d::LogicalType::SMALLINT &&
         type != d::LogicalType::INTEGER && type != d::LogicalType::BIGINT) ||
        right.GetExpressionClass() != d::ExpressionClass::BOUND_CONSTANT) return false;
    const auto &divisor = right.Cast<d::BoundConstantExpression>().GetValue();
    if (divisor.IsNull()) return false;
    const auto number = divisor.GetValue<int64_t>();
    if (!number || number == -1) return false;
    bool builtin = false;
    connection->context->RunFunctionInTransaction([&] {
        auto &entry = d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(*connection->context,
            d::QualifiedName("system", "main", function.GetName()));
        builtin = function.GetDefinition() == entry.functions.GetFunctionByArguments(*connection->context, {type, type});
    });
    return builtin;
}

native_physical::RegionBuildServices NativePlanningSession::Impl::region_build_services() {
    return {
        [this] { return allocate_id<p::NodeId>(next_node); },
        [this] { return allocate_id<p::ValueId>(next_value); },
        [this] { return region_id(); },
        [this](p::Columns columns) { return output(std::move(columns)); },
        [this](NativeRegionInfo info, NativeLogicalPlan plan, const d::vector<d::ColumnBinding> &bindings) {
            remember(std::move(info), std::move(plan), bindings);
        },
        [this](const p::PhysicalNode &node) { freeze_computation(node); },
        [this](d::LogicalOperator &op, p::DraftPhysicalPlan &draft, std::vector<uint32_t> path) {
            return build(op, draft, std::move(path));
        },
        [this](const d::Expression &expression, d::LogicalOperator &child, p::OutputRef parent,
               const p::DraftPhysicalPlan &draft) { return value_ref(expression, child, parent, draft); },
        [this](d::LogicalOperator &op, const std::vector<p::OutputRef> &parents, p::DraftPhysicalPlan &draft, const std::vector<uint32_t> &path) { return relational(op, parents, draft, path); }
    };
}

std::optional<p::OutputRef> NativePlanningSession::Impl::build_range_sort(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                                           const std::vector<uint32_t> &path, std::optional<p::OutputRef> existing_data) {
    native_physical::RangeBuildContext context{*connection, buckets, region_build_services(),
        [this](uint32_t port, p::OutputRef parent, const p::DraftPhysicalPlan &draft) {
            return range_input(port, parent, draft);
        },
        [this](d::LogicalOperator &op, const std::vector<p::OutputRef> &parents, const p::DraftPhysicalPlan &draft) {
            return inherited_columns(op, parents, draft);
        },
        [this](p::OutputRef output, p::SortKeys keys, const p::Columns &columns) {
            semantic_order[output] = remap_order(std::move(keys), output, columns);
        },
        [this](NativeRegionInfo info, NativeLogicalPlan plan) {
            require(info.ref.session == session, "foreign Range route region");
            const auto id = info.ref.region;
            require(regions.emplace(id, Region{std::move(info), std::move(plan)}).second,
                "duplicate Range route region");
        }};
    return native_physical::build_range_sort(context, op, draft, path, existing_data);
}

void NativePlanningSession::Impl::record_group_size(d::LogicalAggregate &aggregate, p::DraftPhysicalPlan &draft, p::OutputRef output) {
    if (aggregate.grouping_sets.size() > 1 || !aggregate.grouping_functions.empty() ||
        (!aggregate.grouping_sets.empty() && aggregate.grouping_sets.front().size() != aggregate.groups.size()) ||
        aggregate.group_stats.size() != aggregate.groups.size()) return;
    uint64_t groups = 1;
    for (const auto &stats : aggregate.group_stats) {
        if (!stats) return;
        using T = d::LogicalTypeId;
        switch (stats->GetType().id()) {
        case T::TINYINT: case T::SMALLINT: case T::INTEGER: case T::BIGINT:
        case T::UTINYINT: case T::USMALLINT: case T::UINTEGER: break;
        default: return;
        }
        if (!d::NumericStats::HasMinMax(*stats)) return;
        const auto low = d::NumericStats::Min(*stats).GetValue<int64_t>();
        const auto high = d::NumericStats::Max(*stats).GetValue<int64_t>();
        if (high < low) return;
        const auto span = static_cast<uint64_t>(high) - static_cast<uint64_t>(low);
        // Reserve a NULL group even when the input range is non-NULL.
        if (span > UINT64_MAX - 2 || groups > UINT64_MAX / (span + 2)) return;
        groups *= span + 2;
    }
    draft.set_estimate(output, p::with_physical_cardinality({}, groups,
        draft.plan().output(output).columns, "duckdb-2.0.0/group-key-range"));
}

native_physical::AggregateBuildContext NativePlanningSession::Impl::aggregate_build_context() {
    return {*connection, buckets, region_build_services(),
        [this](p::OutputRef parent, const p::DraftPhysicalPlan &draft) { return state_input(parent, draft); }};
}

std::optional<p::OutputRef> NativePlanningSession::Impl::build_state_aggregate(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                                                const std::vector<uint32_t> &path, std::optional<p::OutputRef> existing_data, bool preserve_state) {
    auto context = aggregate_build_context();
    return native_physical::build_state_aggregate(context, op, draft, path, existing_data, preserve_state);
}

p::OutputRef NativePlanningSession::Impl::local_set_candidates(d::LogicalOperator &child, p::OutputRef parent,
        p::DraftPhysicalPlan &draft, const std::vector<uint32_t> &path) {
    if (!state_aggregates || buckets <= 1 || child.types.empty() ||
        !std::all_of(child.types.begin(), child.types.end(), [](const auto &type) {
            return native_join_hash_type(type, true);
        })) return parent;
    d::unique_ptr<d::LogicalAggregate> groups;
    connection->context->RunFunctionInTransaction([&] {
        const auto group_index = rewrite_table_index(child);
        d::vector<d::unique_ptr<d::Expression>> aggregates;
        groups = d::make_uniq<d::LogicalAggregate>(group_index,
            d::TableIndex(group_index.index + 1), std::move(aggregates));
        const auto bindings = child.GetColumnBindings();
        for (size_t i = 0; i < child.types.size(); ++i)
            groups->groups.push_back(d::make_uniq<d::BoundColumnRefExpression>(child.types[i], bindings[i]));
        groups->children.push_back(child.Copy(*connection->context));
        groups->ResolveOperatorTypes();
    });
    if (!native_physical::local_groups_eligible(*groups)) return parent;
    auto context = aggregate_build_context();
    return native_physical::build_local_group_candidates(context, *groups, parent, draft, path);
}

void NativePlanningSession::Impl::validate_slice_bound(uint64_t limit, uint64_t offset) {
    constexpr auto max_bound = uint64_t(INT64_MAX);
    if (offset > max_bound || limit > max_bound - offset)
        unavailable("LIMIT + OFFSET exceeds INT64_MAX");
}

p::OutputRef NativePlanningSession::Impl::build_distributed_topn(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
        const std::vector<uint32_t> &path) {
    const auto &top=op.Cast<d::LogicalTopN>();
    auto child_path=path;child_path.push_back(0);
    const auto parent=build(*op.children.front(),draft,std::move(child_path));
    d::unique_ptr<d::LogicalOperator> local;
    connection->context->RunFunctionInTransaction([&] {
        local=op.Copy(*connection->context);
        auto &candidate=local->Cast<d::LogicalTopN>();candidate.limit=top.limit+top.offset;candidate.offset=0;
        local->ResolveOperatorTypes();
    });
    auto description=describe(*local,{parent},inherited_columns(*local,{parent},draft),draft);
    description.inputs.front().domain=p::ConsumptionDomain::PerPartition;
    p::TopNSpec spec;spec.order.scope=p::OrderScope::PartitionLocal;
    spec.slice.limit=top.limit+top.offset;spec.slice.role=p::SliceRole::LocalCandidate;
    for(const auto &key:local->Cast<d::LogicalTopN>().orders) {
        const auto value=value_ref(*key.expression,*local->children.front(),parent,draft);
        spec.order.keys.push_back({value,key.type==d::OrderType::DESCENDING,
            key.null_order==d::OrderByNullType::NULLS_FIRST,comparison(key.expression->GetReturnType())});
    }
    spec.slice.required_order=spec.order.keys;
    const p::OutputRef candidate{description.id,0};
    cut_region(*local,description,path);
    auto node=std::make_unique<p::TopNNode>(description,std::move(spec));
    freeze_computation(*node);draft.add_node(std::move(node));
    // Local candidates have one explicit, complete global consumer even
    // when the current input happens to have only one physical partition.
    auto gather=range_description({candidate},draft.plan().output(candidate).columns,draft,false);
    p::ExchangeSpec exchange;exchange.mode=p::ExchangeMode::Gather;exchange.buckets=1;
    const p::OutputRef gathered{gather.id,0};
    draft.add_node(std::make_unique<p::ExchangeNode>(std::move(gather),std::move(exchange)));
    // The final original TopN owns OFFSET and the full requested ordering.
    return relational(op,{gathered},draft,path);
}

p::OutputRef NativePlanningSession::Impl::build_distributed_limit(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
        const std::vector<uint32_t> &path) {
    const auto &limit = op.Cast<d::LogicalLimit>();
    const auto count = limit.limit_val.GetConstantValue();
    const auto offset = limit.offset_val.Type() == d::LimitNodeType::CONSTANT_VALUE ?
        limit.offset_val.GetConstantValue() : 0;
    auto child_path = path; child_path.push_back(0);
    const auto parent = build(*op.children.front(), draft, std::move(child_path));
    d::unique_ptr<d::LogicalOperator> local;
    connection->context->RunFunctionInTransaction([&] {
        local = op.Copy(*connection->context);
        auto &candidate = local->Cast<d::LogicalLimit>();
        candidate.limit_val = d::BoundLimitNode::ConstantValue(count + offset);
        candidate.offset_val = d::BoundLimitNode::ConstantValue(0);
        local->ResolveOperatorTypes();
    });
    auto description = describe(*local, {parent}, inherited_columns(*local,{parent},draft), draft);
    description.inputs.front().domain = p::ConsumptionDomain::PerPartition;
    p::SliceSpec spec; spec.limit = count + offset; spec.role = p::SliceRole::LocalCandidate;
    spec.required_order = semantic_order[parent];
    const p::OutputRef candidate{description.id,0};
    semantic_order[candidate] = remap_order(spec.required_order,candidate,description.outputs.front().columns);
    cut_region(*local,description,path);
    auto node = std::make_unique<p::LimitNode>(description,std::move(spec));
    freeze_computation(*node); draft.add_node(std::move(node));
    // Global OFFSET is applied exactly once, after gathering bounded candidates.
    return relational(op,{candidate},draft,path);
}

p::OutputRef NativePlanningSession::Impl::build(d::LogicalOperator &op, p::DraftPhysicalPlan &draft, std::vector<uint32_t> path) {
    const auto output = build_node(op,draft,std::move(path));
    built_outputs[&op] = output;
    if (native_scalar_input(op)) scalar_outputs.insert(output);
    return output;
}

p::OutputRef NativePlanningSession::Impl::build_node(d::LogicalOperator &op, p::DraftPhysicalPlan &draft, std::vector<uint32_t> path) {
    if (path.size() > 256) unavailable("native region depth limit");
    if(op.type==d::LogicalOperatorType::LOGICAL_GET && op.children.empty()) {
        const auto sources=native_fragment_sources(op);
        if(sources.size()==1){const auto found=rewrite_inputs.find(sources[0].port);
            if(found!=rewrite_inputs.end())return rewritten_source(op,found->second,draft);}
    }
    // A self-contained subquery root owns its local CTE producers and
    // consumers. Do not materialize their dummy/VALUES seeds as external
    // shared inputs before selecting the independent evaluation domain.
    if (path.empty() && native_subquery_graph(op) && native_fragment_sources(op).empty() &&
        closed_input(op, true, true, true))
        return closed_subquery(op, draft, path);
    if (path.empty() && independent_ordered(op))
        return closed_subquery(op, draft, path, nullptr, native_physical::ClosedRegionKind::IndependentOrdered);
    if (range_sort && op.type == d::LogicalOperatorType::LOGICAL_ORDER_BY) {
        auto ranged = build_range_sort(op, draft, path);
        if (ranged) return *ranged;
    }
    if (closed_grouping && !building_closed_grouping && op.type != d::LogicalOperatorType::LOGICAL_ORDER_BY &&
        op.type != d::LogicalOperatorType::LOGICAL_TOP_N && op.type != d::LogicalOperatorType::LOGICAL_LIMIT) {
        building_closed_grouping = true;
        auto result = build_closed_grouping(op, draft, path, *closed_grouping);
        building_closed_grouping = false;
        return result;
    }
    // Optimizer-generated state cascades use ordinary typed PP boundaries.
    if (private_aggregate_family(op))
        return closed_subquery(op, draft, path, nullptr, native_physical::ClosedRegionKind::PrivateAggregate);
    const auto demand = evaluation.outputs.find(&op);
    if (demand != evaluation.outputs.end() &&
        demand->second.kind == native_query_detail::DemandKind::Complete &&
        needs_aggregate_demand_closure(op) && aggregate_demand_closure(op))
        return closed_subquery(op, draft, path, nullptr, native_physical::ClosedRegionKind::AggregateDemand);
    if (global_aggregate_finalize_family(op) && (!state_aggregates || !state_aggregate_subtree_eligible(op)))
        return closed_subquery(op, draft, path, nullptr, native_physical::ClosedRegionKind::GlobalAggregateFinalize);
    if (grouped_aggregate_finalize_family(op) && (!state_aggregates || !state_aggregate_subtree_eligible(op)))
        return closed_subquery(op, draft, path, nullptr, native_physical::ClosedRegionKind::GroupedAggregateFinalize);
    if (evaluation.closures.count(&op)) {
        if (!evaluation_closure(op))
            unavailable("evaluation demand cannot be closed at this materialization boundary");
        return closed_subquery(op, draft, path, nullptr, native_physical::ClosedRegionKind::Evaluation);
    }
    if (auto shared = build_shared(op, draft, path)) return *shared;
    // A downstream relational consumer does not own the child's Delim/
    // MARK/SINGLE evaluation domain. Cut the closed child at its output,
    // then give the consumer its ordinary distribution/state requirements.
    const auto ordinary_comparison_join=[&] {
        if(op.type!=d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN)return false;
        switch(op.Cast<d::LogicalComparisonJoin>().join_type) {
        case d::JoinType::INNER: case d::JoinType::LEFT: case d::JoinType::RIGHT:
        case d::JoinType::OUTER: case d::JoinType::SEMI: case d::JoinType::ANTI:
        case d::JoinType::RIGHT_SEMI: case d::JoinType::RIGHT_ANTI:return true;
        default:return false;
        }
    };
    const bool subquery_consumer=!op.children.empty() &&
        (ordinary_comparison_join() ||
         (op.type==d::LogicalOperatorType::LOGICAL_CROSS_PRODUCT &&
          !op.HasSideEffects() && !op.HasVolatileExpressions()) ||
         op.type==d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY ||
         op.type==d::LogicalOperatorType::LOGICAL_WINDOW || op.type==d::LogicalOperatorType::LOGICAL_DISTINCT ||
         op.type==d::LogicalOperatorType::LOGICAL_UNION || op.type==d::LogicalOperatorType::LOGICAL_INTERSECT ||
         op.type==d::LogicalOperatorType::LOGICAL_EXCEPT) &&
        !owns_subquery_expression(op);
    if (!subquery_consumer && !separable_scalar_ancestors.count(&op) && native_subquery_graph(op) && op.type != d::LogicalOperatorType::LOGICAL_ORDER_BY &&
        op.type != d::LogicalOperatorType::LOGICAL_TOP_N && op.type != d::LogicalOperatorType::LOGICAL_LIMIT &&
        ((op.type != d::LogicalOperatorType::LOGICAL_PROJECTION && op.type != d::LogicalOperatorType::LOGICAL_FILTER) ||
            owns_subquery_expression(op)))
        return closed_subquery(op, draft, path);
    if (global_windows && op.type == d::LogicalOperatorType::LOGICAL_WINDOW) {
        if (auto aggregate = select_global_aggregate_window(op))
            return build_global_aggregate_window(op, *aggregate, draft, path);
        if (const auto rank = select_global_rank_window(op))
            return build_global_rank_window(op, *rank, draft, path);
        if (const auto *ntile = select_global_dynamic_ntile(op))
            return build_global_dynamic_ntile(op, *ntile, draft, path);
        if (const auto *navigation = select_global_navigation_window(op))
            return build_global_navigation_window(op, *navigation, draft, path);
        if (const auto bounded = select_global_bounded_window(op))
            return build_global_bounded_window(op, *bounded, draft, path);
        if (const auto state_frame = select_global_state_frame_window(op))
            return build_global_state_frame_window(op, *state_frame, draft, path);
        if (const auto framed_value = select_global_framed_value_window(op))
            return build_global_framed_value_window(op, *framed_value, draft, path);
        if (const auto cumulative = select_global_cumulative_window(op))
            return build_global_cumulative_window(op, *cumulative, draft, path);
    }
    if (state_aggregates && op.type == d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
        auto &aggregate = op.Cast<d::LogicalAggregate>();
        if (aggregate.expressions.empty()) {
            if (native_physical::local_groups_eligible(aggregate)) {
                auto context = aggregate_build_context();
                const auto result = native_physical::build_local_group_phases(context, aggregate, draft, path);
                record_group_size(aggregate, draft, result);
                return result;
            }
        } else if (std::none_of(aggregate.expressions.begin(), aggregate.expressions.end(),
                [](const auto &expression) { return expression->GetReturnType().IsAggregateState(); })) {
            // An ineligible state path falls through to the ordinary relational constructor.
            if (native_physical::state_aggregate_eligible(aggregate)) {
                auto context = aggregate_build_context();
                const auto result = native_physical::build_aggregate_state_phases(context, aggregate, draft, path);
                record_group_size(aggregate, draft, result);
                return result;
            }
        } else if (const auto phased = build_state_aggregate(op, draft, path)) {
            record_group_size(aggregate, draft, *phased);
            return *phased;
        }
    }
    if (op.type == d::LogicalOperatorType::LOGICAL_TOP_N) {
        const auto &top = op.Cast<d::LogicalTopN>();
        validate_slice_bound(top.limit, top.offset);
        if (distributed_topn && top.limit > 0) return build_distributed_topn(op, draft, path);
    }
    if (op.type == d::LogicalOperatorType::LOGICAL_LIMIT) {
        const auto &limit = op.Cast<d::LogicalLimit>();
        if (!limit.unpruned_offset.IsValid() && limit.limit_val.Type()==d::LimitNodeType::UNSET &&
            (limit.offset_val.Type()==d::LimitNodeType::UNSET || limit.offset_val.Type()==d::LimitNodeType::CONSTANT_VALUE))
            return build_distributed_offset(op,draft,path);
        if (!limit.unpruned_offset.IsValid() && limit.limit_val.Type() == d::LimitNodeType::CONSTANT_VALUE &&
            (limit.offset_val.Type() == d::LimitNodeType::UNSET || limit.offset_val.Type() == d::LimitNodeType::CONSTANT_VALUE)) {
            const auto count = limit.limit_val.GetConstantValue();
            const auto offset = limit.offset_val.Type() == d::LimitNodeType::CONSTANT_VALUE ? limit.offset_val.GetConstantValue() : 0;
            validate_slice_bound(count, offset);
            if (count > 0) return build_distributed_limit(op, draft, path);
        }
    }
    const bool generator = op.type == d::LogicalOperatorType::LOGICAL_GET && native_generator_graph(op);
    if (generator) {
        if (const auto selection = select_seeded_generator_slices(op))
            return build_seeded_generator_slices(op, *selection, draft, path);
    }
    if (op.type == d::LogicalOperatorType::LOGICAL_GET && !generator) return source(op, draft, path);
    if (op.type == d::LogicalOperatorType::LOGICAL_DUMMY_SCAN || op.type == d::LogicalOperatorType::LOGICAL_EMPTY_RESULT) {
        require(op.children.empty(), "source-free leaf has children");
        p::Columns columns; const auto types = boundary_types(op);
        // An actual EmptyResult emits no values, including NULLs. DummyScan
        // still emits one seed row and must retain its conservative proof.
        const bool nullable = op.type != d::LogicalOperatorType::LOGICAL_EMPTY_RESULT;
        for (size_t i = 0; i < types.size(); ++i) columns.push_back({allocate_id<p::ValueId>(next_value),
            "__seed_" + std::to_string(i), types[i], nullable, op.type==d::LogicalOperatorType::LOGICAL_DUMMY_SCAN ?
                p::ValueRole::RowWitness : (row_witnesses.count(op.GetColumnBindings()[i]) ?
                    p::ValueRole::RowWitness : boundary_role(op.types[i])), comparison(op.types[i])});
        auto description = describe(op, {}, std::move(columns), draft);
        const p::OutputRef result{description.id, 0};
        cut_region(op, description, path);
        p::PhysicalNodePtr node;
        if (op.type == d::LogicalOperatorType::LOGICAL_EMPTY_RESULT) {
            node = std::make_unique<p::EmptyNode>(description, p::EmptySpec{});
        } else {
            p::SingleRegionSpec spec; spec.computation = description.regions.front();
            node = std::make_unique<p::SingleRegionNode>(description, std::move(spec));
        }
        freeze_computation(*node);
        draft.add_node(std::move(node));
        return result;
    }
    const bool local_op = op.type == d::LogicalOperatorType::LOGICAL_FILTER ||
        op.type == d::LogicalOperatorType::LOGICAL_PROJECTION;
    const bool extended_op = generator || op.type == d::LogicalOperatorType::LOGICAL_EXPRESSION_GET ||
        op.type == d::LogicalOperatorType::LOGICAL_DISTINCT || op.type == d::LogicalOperatorType::LOGICAL_WINDOW ||
        op.type == d::LogicalOperatorType::LOGICAL_UNION || op.type == d::LogicalOperatorType::LOGICAL_INTERSECT ||
        op.type == d::LogicalOperatorType::LOGICAL_EXCEPT || op.type == d::LogicalOperatorType::LOGICAL_CROSS_PRODUCT ||
        op.type == d::LogicalOperatorType::LOGICAL_ANY_JOIN;
    const bool unary = op.type == d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY ||
        op.type == d::LogicalOperatorType::LOGICAL_ORDER_BY || op.type == d::LogicalOperatorType::LOGICAL_TOP_N || op.type == d::LogicalOperatorType::LOGICAL_LIMIT;
    const bool join = op.type == d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN;
    if (!extended_op && ((!local_op && !unary && !join) || op.children.size() != (join ? 2U : 1U)))
        unavailable(op.GetName() + " physical constructor is not connected");
    std::vector<p::OutputRef> parents;
    for (size_t i = 0; i < op.children.size(); ++i) {
        auto child_path = path; child_path.push_back(static_cast<uint32_t>(i));
        parents.push_back(build(*op.children[i], draft, std::move(child_path)));
    }
    // DISTINCT is duplicate-insensitive, but ALL set operations consume
    // multiplicities. Reuse the existing map grouping phase only before
    // complete final DISTINCT/set evaluation, after the producer was built.
    bool set_candidates = false;
    if (op.type == d::LogicalOperatorType::LOGICAL_DISTINCT) {
        const auto &distinct = op.Cast<d::LogicalDistinct>();
        set_candidates = distinct.distinct_type == d::DistinctType::DISTINCT && !distinct.order_by &&
            distinct.distinct_targets.size() == op.children.front()->types.size();
        d::vector<d::ColumnBinding> targets;
        for (const auto &target : distinct.distinct_targets) {
            if (target->GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF ||
                target->Cast<d::BoundColumnRefExpression>().Depth()) { set_candidates = false; break; }
            const auto binding = target->Cast<d::BoundColumnRefExpression>().Binding();
            if (std::find(targets.begin(), targets.end(), binding) == targets.end()) targets.push_back(binding);
        }
        const auto bindings = op.children.front()->GetColumnBindings();
        set_candidates = set_candidates && targets.size() == bindings.size() &&
            std::all_of(bindings.begin(), bindings.end(), [&](const auto &binding) { return std::find(targets.begin(), targets.end(), binding) != targets.end(); });
    } else if (op.type == d::LogicalOperatorType::LOGICAL_INTERSECT || op.type == d::LogicalOperatorType::LOGICAL_EXCEPT)
        set_candidates = !op.Cast<d::LogicalSetOperation>().setop_all;
    if (set_candidates) for (size_t i = 0; i < parents.size(); ++i) {
        auto child_path = path; child_path.push_back(static_cast<uint32_t>(i));
        parents[i] = local_set_candidates(*op.children[i], parents[i], draft, child_path);
    }
    if(op.type==d::LogicalOperatorType::LOGICAL_WINDOW) {
        const auto candidate=window_limits.find(&op);
        if(candidate!=window_limits.end())parents[0]=window_candidates(op,parents[0],draft,path,candidate->second);
    }
    if (extended_op) return extended(op, parents, draft, path);
    if (local_op) return local(op, parents.front(), draft, path);
    const auto result = relational(op, parents, draft, path);
    if (op.type == d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY)
        record_group_size(op.Cast<d::LogicalAggregate>(), draft, result);
    return result;
}

p::DraftPhysicalPlan NativePlanningSession::Impl::finish(const Schema *public_schema) {
    require(bool(logical.root), "missing optimized logical tree");
    if (logical.names.empty()) unavailable("zero-column public result protocol is not connected");
    normalize(logical.root);
    connection->context->RunFunctionInTransaction([&] {
        auto binder=d::Binder::CreateBinder(*connection->context);
        d::LogicalPlanStatement statement(std::move(logical.root));
        auto bound=binder->Bind(static_cast<d::SQLStatement &>(statement));
        logical.root=std::move(bound.plan);
        detail::retain_row_domains(logical.root,*binder,row_witnesses);
        // Shared Window keys must be materialized before strategy grouping.
        // Otherwise a shared key cast can be duplicated across the split and
        // its RANGE endpoint may retain a different binding identity.
        materialize_keys(logical.root,*binder,true);
        d::Planner::VerifyPlan(*connection->context,logical.root);
    });
    evaluation=native_query_detail::evaluation_demands(*logical.root);
    if (needs_window_split(*logical.root)) {
        connection->context->RunFunctionInTransaction([&] {
            auto binder = d::Binder::CreateBinder(*connection->context);
            d::LogicalPlanStatement statement(std::move(logical.root));
            auto bound = binder->Bind(static_cast<d::SQLStatement &>(statement));
            logical.root = std::move(bound.plan);
            evaluation=native_query_detail::evaluation_demands(*logical.root);
            split_windows(logical.root, *binder);
            logical.root->ResolveOperatorTypes();
            d::Planner::VerifyPlan(*connection->context, logical.root);
        });
    }
    connection->context->RunFunctionInTransaction([&] {
        auto binder=d::Binder::CreateBinder(*connection->context);
        d::LogicalPlanStatement statement(std::move(logical.root));
        auto bound=binder->Bind(static_cast<d::SQLStatement &>(statement));
        logical.root=std::move(bound.plan);
        size_t generator_nodes=0;
        const auto count_nodes=[&](const auto &self,const d::LogicalOperator &node)->void {
            ++generator_nodes; for (const auto &child : node.children) self(self,*child);
        };
        count_nodes(count_nodes,*logical.root);
        generator_split_budget=generator_nodes<32?32-generator_nodes:0;
        auto &plus = d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(
            *connection->context, d::QualifiedName("system", "main", d::Identifier("+")));
        bigint_add_definition = plus.functions.GetFunctionByArguments(
            *connection->context, {d::LogicalType::BIGINT, d::LogicalType::BIGINT});
        count_finalizer = count_finalizer_definition(*connection->context);
        split_constant_generators(logical.root,*binder);
        defer_topn_payload(logical.root,*binder);
        materialize_keys(logical.root,*binder);
        normalize(logical.root,true);
        logical.root->ResolveOperatorTypes();
        d::Planner::VerifyPlan(*connection->context,logical.root);
    });
    if (scalar_boundary_separation && closed_builder().simplify_single_row_scalar_reads(*logical.root)) {
        connection->context->RunFunctionInTransaction([&] {
            logical.root->ResolveOperatorTypes();
            d::Planner::VerifyPlan(*connection->context, logical.root);
        });
    }
    if (closed_grouping) {
        connection->context->RunFunctionInTransaction([&] {
            if (native_query_detail::normalize_grouping_cte_scopes(logical.root)) {
                logical.root->ResolveOperatorTypes();
                d::Planner::VerifyPlan(*connection->context,logical.root);
            }
        });
    }
    if (!closed_grouping) {
        evaluation = native_query_detail::evaluation_demands(*logical.root);
        connection->context->RunFunctionInTransaction([&] {
            if (normalize_aggregate_demand_scope(logical.root)) {
                logical.root->ResolveOperatorTypes();
                d::Planner::VerifyPlan(*connection->context,logical.root);
            }
        });
    }
    auto public_bindings = logical.root->GetColumnBindings();
    if (has_order(*logical.root)) {
        connection->context->RunFunctionInTransaction([&] {
            auto binder = d::Binder::CreateBinder(*connection->context);
            d::LogicalPlanStatement statement(std::move(logical.root));
            auto bound = binder->Bind(static_cast<d::SQLStatement &>(statement));
            logical.root = std::move(bound.plan);
            const auto demand = retain_order_fields(logical.root,*binder);
            for (auto &binding : public_bindings) binding = demand.replacements.Resolve(binding);
            if (range_sort) normalize_terminal_order(logical.root);
            logical.root->ResolveOperatorTypes();
            d::Planner::VerifyPlan(*connection->context,logical.root);
        });
    }
    select_window_limits(*logical.root);
    closed_grouping_outputs=public_bindings;
    evaluation = native_query_detail::evaluation_demands(*logical.root);
    if (scalar_boundary_separation) {
        auto selection = closed_builder().separable_scalar_ancestors(*logical.root);
        separable_scalar_ancestors = std::move(selection.ordinary);
        complete_scalar_guards = std::move(selection.complete_input_guards);
        native_inline_dependencies = std::move(selection.inline_dependencies);
    }
    p::DraftPhysicalPlan result(identity, session);
    const auto root = build(*logical.root, result);
    std::vector<p::NativeEvaluationDependency> dependencies;
    std::set<std::pair<p::NodeId,p::NodeId>> unique_dependencies;
    for (const auto &edge : native_inline_dependencies) {
        const auto producer = built_outputs.find(edge.first), consumer = built_outputs.find(edge.second);
        if (producer == built_outputs.end() || consumer == built_outputs.end())
            throw p::EvaluationBoundaryUnavailable("native evaluation path was absorbed by another computation");
        const auto a = producer->second.node, b = consumer->second.node;
        if (a != b && unique_dependencies.emplace(a,b).second) dependencies.push_back({a,b});
    }
    result.set_native_evaluation_dependencies(std::move(dependencies));
    p::ResultContract contract;
    contract.root = root;
    contract.ordering = semantic_order[root];
    const auto root_bindings = logical.root->GetColumnBindings();
    const auto &root_columns = result.plan().output(root).columns;
    for (const auto &binding : public_bindings) {
        const auto found = std::find(root_bindings.begin(),root_bindings.end(),binding);
        require(found != root_bindings.end(), "public output binding lost during order demand construction");
        contract.columns.push_back(root_columns.at(found-root_bindings.begin()));
        contract.bindings.push_back({static_cast<uint32_t>(found-root_bindings.begin()),
            static_cast<uint32_t>(contract.bindings.size()),contract.columns.back().value});
    }
    require(contract.columns.size() == logical.names.size(), "public output name width mismatch");
    if (public_schema) require(public_schema->size() == contract.columns.size(), "public output Schema width mismatch");
    for (size_t i = 0; i < contract.columns.size(); ++i) {
        auto &column = contract.columns[i];
        column.name = logical.names[i].GetIdentifierName();
        if (public_schema) {
            // The PG result description is an actual encoding boundary.
            // Reject an unrepresentable native result before comparing its
            // public signature; never coerce HUGEINT into a nominal Decimal.
            // Check the native result before an internal codec can hide
            // its type behind a storage carrier in the physical columns.
            require(encode_duckdb_type(logical.types.at(i)) == public_schema->at(i).type &&
                encode_duckdb_type(column.type) == public_schema->at(i).type,
                "public output type differs from native region: " + column.name + " actual=" + column.type.ToString() +
                " expected=" + type_sql(public_schema->at(i).type));
            if (!public_schema->at(i).nullable && column.nullable)
                unavailable("public NOT NULL output requires an unconnected expression proof: " + column.name);
            column.name = public_schema->at(i).name;
            column.nullable = public_schema->at(i).nullable;
        }
    }
    result.set_result(std::move(contract));
    // Estimates are still populated during construction and invalidate older diagnostics.
    for (auto &entry : join_choices)
        result.set_broadcast_candidate(entry.first, std::move(entry.second));
    join_choices.clear();
    result.plan().validate();
    return result;
}

} // namespace lemo
